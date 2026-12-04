"""State-driven retry convergence engine.

The planner inspects the *actual* ledger state for every shard of a logical publish batch and
chooses one of five verdicts:

``already_converged``
    The live pointer already serves a generation whose semantic content fingerprint equals the
    retry's desired content. No generation is created and the pointer version is not advanced
    (the idempotent same-content retry guarantee).

``reuse_original``
    The original batch generation G0 is registered for the shard with identical content but is not
    (yet) the live pointer. The immutable G0 artifact is reused and the pointer joins it with a
    fresh optimistic version check — this is how a retry "immediately catches up" with shards
    that already committed in an earlier partial attempt.

``create_original``
    G0 has never been persisted for this shard; the retry creates the original generation artifact
    under the stable batch id.

``reuse_registered``
    A content-addressed retry successor ``G0__r<fingerprint>`` from an earlier convergence round
    already exists with identical content; it is reused without rewriting.

``mint_retry_generation``
    G0 is registered (and possibly already live) but its content differs from the retry's desired
    content — e.g. a late delist/tombstone arrived after G0 became effective. G0 is never rewritten;
    a new content-addressed successor generation is minted and linked after G0 in the batch chain.

Every pointer switch is submitted through M4's optimistic-lock commit; a stale-version rejection
re-drives the whole planning loop against the new actual state (bounded rounds).
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Protocol

from car_listing_shard.attr_shard_builder.contracts import (
    ShardDocument,
    ShardGenerationManifest,
)
from car_listing_shard.core.shard_ledger_db import (
    ShardLedgerDB,
    StalePointerVersionError,
    canonical_digest,
)
from car_listing_shard.attr_shard_builder.shard_idf_indexer import (
    partition_records_without_future_leakage,
)
from car_listing_shard.generation_pointer.contracts import PointerCommitRequest
from . import chain_registry
from .contracts import (
    ATTEMPT_OUTCOME_CONFLICT,
    ATTEMPT_OUTCOME_CONVERGED,
    BATCH_STATUS_CONVERGED,
    DECISION_ALREADY_CONVERGED,
    DECISION_CREATE_ORIGINAL,
    DECISION_MINT_RETRY,
    DECISION_REUSE_ORIGINAL,
    DECISION_REUSE_REGISTERED,
    ROLE_CONVERGED,
    ROLE_ORIGINAL,
    ROLE_RETRY,
    ConvergenceDecision,
    PublishConvergenceRequest,
    PublishConvergenceResult,
)


class ConvergenceDeps(Protocol):
    """Public service boundaries the engine orchestrates (M1/M2/M3/M4 + core ledger)."""

    ledger_db: ShardLedgerDB
    parser: Any
    builder: Any
    pointers: Any
    sweeper: Any


# ---------------------------------------------------------------------------
# Content fingerprints — identity of *content*, independent of generation id.
# ---------------------------------------------------------------------------

_CONTENT_BODY_KEYS = ("shard_key", "batch_seq", "documents", "term_idf", "tombstoned_vins")


def content_fingerprint_payload(payload: dict[str, Any]) -> str:
    """Hash the semantic content of a manifest payload excluding its bound generation_id."""
    body = {
        "shard_key": str(payload["shard_key"]),
        "batch_seq": int(payload["batch_seq"]),
        "documents": payload.get("documents", {}),
        "term_idf": payload.get("term_idf", {}),
        "tombstoned_vins": list(payload.get("tombstoned_vins", [])),
    }
    return canonical_digest(body)


def content_fingerprint_manifest(manifest: ShardGenerationManifest) -> str:
    """Content fingerprint of an in-memory manifest (generation-id neutral)."""
    return content_fingerprint_payload(manifest.to_dict())


def batch_content_fingerprint(
    request: PublishConvergenceRequest,
    records: list[Any],
    feed_delist_vins: set[str],
) -> str:
    """Stable fingerprint of the logical batch payload (feed records + batch ceiling + feed delists)."""
    body = {
        "generation_id": request.generation_id,
        "target_batch_seq": int(request.target_batch_seq),
        "records": sorted(
            (r.to_dict() for r in records),
            key=lambda doc: str(doc.get("vin", "")),
        ),
        "feed_delist_vins": sorted(feed_delist_vins),
    }
    return canonical_digest(body)


# ---------------------------------------------------------------------------
# Planning data structures
# ---------------------------------------------------------------------------


@dataclass
class ShardPlan:
    shard_key: str
    desired_manifest: ShardGenerationManifest
    desired_fp: str
    decision: str
    target_generation_id: str
    target_checksum: str
    doc_count: int
    need_pointer_switch: bool
    expected_version: int
    current_generation_id: str | None
    version_before: int
    version_after_planned: int
    reused_artifact: bool
    created_artifact: bool
    link_role: str
    tombstoned_vins: tuple[str, ...]
    detail: str
    chain_position_hint: int = 0


@dataclass
class RoundPlan:
    plans: list[ShardPlan] = field(default_factory=list)
    grouped: dict[str, list[ShardDocument]] = field(default_factory=dict)
    future_skipped: list[str] = field(default_factory=list)
    batch_fp: str = ""
    records: list[Any] = field(default_factory=list)
    feed_delist_vins: set[str] = field(default_factory=set)


# ---------------------------------------------------------------------------
# Round planning
# ---------------------------------------------------------------------------


def _prepare_records(
    request: PublishConvergenceRequest,
    deps: ConvergenceDeps,
) -> tuple[list[Any], set[str], list[str]]:
    """Resolve accepted ListingRecords and the union of feed-level delist VINs."""
    feed_delist = {v.strip().upper() for v in request.feed_delist_vins if v.strip()}
    if request.records is not None:
        records = list(request.records)
        skipped: list[str] = []
        return records, feed_delist, skipped
    if request.raw_rows is not None:
        report = deps.parser.parse_rows(
            request.raw_rows, evaluation_ts_ms=request.evaluation_ts_ms
        )
        feed_delist.update(v.strip().upper() for v in report.delist_vins if v.strip())
        # Future-batch isolation is computed per round by partition_records_without_future_leakage.
        return list(report.accepted_records), feed_delist, []
    raise ValueError(
        "PublishConvergenceRequest requires either 'records' (List[ListingRecord]) or 'raw_rows'"
    )


def _load_active_content_fp(deps: ConvergenceDeps, shard_key: str, active: Any) -> tuple[str | None, dict[str, Any] | None]:
    if active is None:
        return None, None
    manifest = deps.builder.load_manifest(active.manifest_path)
    return content_fingerprint_manifest(manifest), manifest.to_dict()


def plan_round(
    request: PublishConvergenceRequest,
    root_generation_id: str,
    deps: ConvergenceDeps,
    *,
    ts: int,
) -> RoundPlan:
    """Compute the state-driven per-shard verdict without touching pointer state."""
    records, feed_delist, _ = _prepare_records(request, deps)
    grouped, future_skipped = partition_records_without_future_leakage(
        records, request.target_batch_seq
    )
    batch_fp = batch_content_fingerprint(request, records, feed_delist)
    round_plan = RoundPlan(
        grouped=grouped,
        future_skipped=sorted(set(future_skipped)),
        batch_fp=batch_fp,
        records=records,
        feed_delist_vins=feed_delist,
    )

    for shard_key in sorted(grouped):
        incoming_docs = grouped[shard_key]
        region_bucket, price_band = shard_key.split("__", 1)

        active = deps.pointers.get_pointer(shard_key)
        active_fp, _ = _load_active_content_fp(deps, shard_key, active)

        root_row, root_manifest = deps.builder.get_registered_generation(
            shard_key, root_generation_id
        )
        root_fp = content_fingerprint_manifest(root_manifest) if root_manifest is not None else None

        ledger_tombstones: set[str] = set()
        if request.apply_ledger_tombstones:
            ledger_tombstones = {
                v.upper() for v in deps.sweeper.get_active_tombstone_vins(shard_key)
            }
        exclude_vins = feed_delist | ledger_tombstones

        # Merge base: prefer the batch's own root artifact (stable retry content), then the live
        # pointer's manifest (first build of a brand-new batch), then empty.
        base_docs: dict[str, ShardDocument] = {}
        if root_manifest is not None:
            base_docs = dict(root_manifest.documents)
        elif active is not None and request.carry_forward_active:
            active_manifest = deps.builder.load_manifest(active.manifest_path)
            base_docs = dict(active_manifest.documents)

        merged: dict[str, ShardDocument] = {}
        for vin, doc in base_docs.items():
            if doc.batch_seq <= request.target_batch_seq and vin not in exclude_vins:
                merged[vin] = doc
        for doc in incoming_docs:
            if doc.vin not in exclude_vins:
                merged[doc.vin] = doc

        universe_vins = set(base_docs.keys()) | {doc.vin for doc in incoming_docs}
        removed_vins = tuple(sorted(exclude_vins & universe_vins))

        # Content-neutral assembly (generation id placeholder excluded from the fingerprint).
        desired = deps.builder.assemble_manifest(
            shard_key=shard_key,
            generation_id="__convergence_content__",
            target_batch_seq=request.target_batch_seq,
            region_bucket=region_bucket,
            price_band=price_band,
            documents=merged,
            tombstoned_vins=removed_vins,
        )
        desired_fp = content_fingerprint_manifest(desired)

        plan = _decide_shard(
            request=request,
            shard_key=shard_key,
            root_generation_id=root_generation_id,
            desired=desired,
            desired_fp=desired_fp,
            active=active,
            active_fp=active_fp,
            root_row=root_row,
            root_manifest=root_manifest,
            root_fp=root_fp,
            removed_vins=removed_vins,
            ts=ts,
            deps=deps,
        )
        round_plan.plans.append(plan)

    return round_plan


def _find_content_matching_generation(
    deps: ConvergenceDeps,
    shard_key: str,
    desired_fp: str,
) -> tuple[dict[str, Any] | None, ShardGenerationManifest | None]:
    """Find any registered shard generation whose semantic content fingerprint matches.

    This makes same-content retries converge even when the caller supplies a fresh generation id
    or when an earlier convergence round already minted a content-addressed successor: identical
    content always maps to one immutable generation instead of proliferating rollback versions.
    """
    conn = deps.ledger_db.connect()
    try:
        rows = conn.execute(
            """
            SELECT generation_id, manifest_path, manifest_checksum
            FROM shard_generations
            WHERE shard_key = ?
            ORDER BY created_at_ms DESC, rowid DESC
            """,
            (shard_key,),
        ).fetchall()
    finally:
        conn.close()
    for row in rows:
        manifest_path = Path(str(row["manifest_path"]))
        if not manifest_path.is_file():
            continue
        try:
            manifest = deps.builder.load_manifest(manifest_path)
        except Exception:
            continue
        if content_fingerprint_manifest(manifest) == desired_fp:
            return (
                {
                    "generation_id": str(row["generation_id"]),
                    "manifest_checksum": str(row["manifest_checksum"]),
                    "manifest_path": str(row["manifest_path"]),
                },
                manifest,
            )
    return None, None


def _decide_shard(
    *,
    request: PublishConvergenceRequest,
    shard_key: str,
    root_generation_id: str,
    desired: ShardGenerationManifest,
    desired_fp: str,
    active: Any,
    active_fp: str | None,
    root_row: dict[str, Any] | None,
    root_manifest: ShardGenerationManifest | None,
    root_fp: str | None,
    removed_vins: tuple[str, ...],
    ts: int,
    deps: ConvergenceDeps,
) -> ShardPlan:
    active_gid = str(active.generation_id) if active is not None else None
    active_version = int(active.pointer_version) if active is not None else 0

    # 1) Live pointer already serves identical content -> pure idempotent convergence.
    if active is not None and active_fp == desired_fp:
        return ShardPlan(
            shard_key=shard_key,
            desired_manifest=desired,
            desired_fp=desired_fp,
            decision=DECISION_ALREADY_CONVERGED,
            target_generation_id=active_gid or root_generation_id,
            target_checksum=str(active.manifest_checksum),
            doc_count=int(active.doc_count),
            need_pointer_switch=False,
            expected_version=active_version,
            current_generation_id=active_gid,
            version_before=active_version,
            version_after_planned=active_version,
            reused_artifact=True,
            created_artifact=False,
            link_role=ROLE_ORIGINAL if active_gid == root_generation_id else ROLE_CONVERGED,
            tombstoned_vins=removed_vins,
            detail="live pointer already serves identical batch content; no generation or version change",
        )

    # 2) Root G0 artifact exists with identical content -> reuse it, never rewrite.
    if root_manifest is not None and root_fp == desired_fp and root_row is not None:
        if active is not None and active_gid == root_generation_id:
            # Defensive: active content should have matched branch 1.
            return ShardPlan(
                shard_key=shard_key,
                desired_manifest=desired,
                desired_fp=desired_fp,
                decision=DECISION_ALREADY_CONVERGED,
                target_generation_id=root_generation_id,
                target_checksum=str(root_row["manifest_checksum"]),
                doc_count=len(root_manifest.documents),
                need_pointer_switch=False,
                expected_version=active_version,
                current_generation_id=active_gid,
                version_before=active_version,
                version_after_planned=active_version,
                reused_artifact=True,
                created_artifact=False,
                link_role=ROLE_ORIGINAL,
                tombstoned_vins=removed_vins,
                detail="root generation is live with identical content",
            )
        return ShardPlan(
            shard_key=shard_key,
            desired_manifest=desired,
            desired_fp=desired_fp,
            decision=DECISION_REUSE_ORIGINAL,
            target_generation_id=root_generation_id,
            target_checksum=str(root_row["manifest_checksum"]),
            doc_count=len(root_manifest.documents),
            need_pointer_switch=True,
            expected_version=active_version,
            current_generation_id=active_gid,
            version_before=active_version,
            version_after_planned=active_version + 1,
            reused_artifact=True,
            created_artifact=False,
            link_role=ROLE_ORIGINAL,
            tombstoned_vins=removed_vins,
            detail="reusing immutable original generation G0 to join remaining shard",
        )

    # 3) No live/root content match. First look for ANY registered generation with identical
    #    semantic content (a prior convergence round, or a retry carrying a fresh generation id):
    #    same content must map to one immutable generation instead of proliferating versions.
    content_row, content_manifest = _find_content_matching_generation(deps, shard_key, desired_fp)
    if content_manifest is not None and content_row is not None:
        target_manifest = content_manifest
        target_gid = str(content_row["generation_id"])
        created = False
        reused = True
        if target_gid == root_generation_id:
            decision = DECISION_REUSE_ORIGINAL
            link_role = ROLE_ORIGINAL
        else:
            decision = DECISION_REUSE_REGISTERED
            link_role = ROLE_RETRY
    elif root_manifest is None:
        # G0 has never been persisted for this batch/shard: create the original artifact.
        target_manifest = deps.builder.assemble_manifest(
            shard_key=shard_key,
            generation_id=root_generation_id,
            target_batch_seq=request.target_batch_seq,
            region_bucket=desired.region_bucket,
            price_band=desired.price_band,
            documents=desired.documents,
            tombstoned_vins=removed_vins,
        )
        deps.builder.persist_generation_artifact(target_manifest, now_ms=ts)
        target_gid = root_generation_id
        decision = DECISION_CREATE_ORIGINAL
        link_role = ROLE_ORIGINAL
        created = True
        reused = False
    else:
        # Root G0 exists but its content differs (late delist / changed inputs) and no
        # content-identical generation exists: mint a content-addressed immutable successor
        # and never rewrite G0.
        successor_gid = f"{root_generation_id}__r{desired_fp[:12]}"
        target_manifest = deps.builder.assemble_manifest(
            shard_key=shard_key,
            generation_id=successor_gid,
            target_batch_seq=request.target_batch_seq,
            region_bucket=desired.region_bucket,
            price_band=desired.price_band,
            documents=desired.documents,
            tombstoned_vins=removed_vins,
        )
        deps.builder.persist_generation_artifact(target_manifest, now_ms=ts)
        target_gid = successor_gid
        decision = DECISION_MINT_RETRY
        link_role = ROLE_RETRY
        created = True
        reused = False

    if active is not None and active_gid == target_gid:
        need_switch = False
        version_before = active_version
        version_after = active_version
        detail = f"target generation {target_gid} is already live; no pointer advance"
    else:
        need_switch = True
        version_before = active_version
        version_after = active_version + 1
        if decision == DECISION_MINT_RETRY:
            detail = (
                f"root {root_generation_id} content is already registered/effective but differs "
                f"from retry content (late delist or changed inputs); minting immutable successor "
                f"{target_gid} without rewriting root"
            )
        elif decision == DECISION_REUSE_REGISTERED:
            detail = f"reusing previously minted content-addressed successor {target_gid}"
        else:
            detail = f"creating original batch generation {target_gid}"

    return ShardPlan(
        shard_key=shard_key,
        desired_manifest=desired,
        desired_fp=desired_fp,
        decision=decision,
        target_generation_id=target_gid,
        target_checksum=target_manifest.manifest_checksum,
        doc_count=len(target_manifest.documents),
        need_pointer_switch=need_switch,
        expected_version=version_before,
        current_generation_id=active_gid,
        version_before=version_before,
        version_after_planned=version_after,
        reused_artifact=reused,
        created_artifact=created,
        link_role=link_role,
        tombstoned_vins=removed_vins,
        detail=detail,
    )


# ---------------------------------------------------------------------------
# Orchestration with conflict re-drive
# ---------------------------------------------------------------------------


def _build_decisions(
    request: PublishConvergenceRequest,
    batch_id: str,
    root_generation_id: str,
    round_plan: RoundPlan,
    committed_by_shard: dict[str, Any],
    conn: Any,
) -> list[ConvergenceDecision]:
    decisions: list[ConvergenceDecision] = []
    for plan in round_plan.plans:
        committed = committed_by_shard.get(plan.shard_key)
        if committed is not None:
            version_after = int(committed.pointer_version)
            checksum = str(committed.manifest_checksum)
            target_gid = str(committed.generation_id)
            advanced = version_after != plan.version_before
        else:
            version_after = plan.version_after_planned
            checksum = plan.target_checksum
            target_gid = plan.target_generation_id
            advanced = plan.need_pointer_switch and version_after != plan.version_before

        existing_link = conn.execute(
            """
            SELECT position FROM publish_chain_links
            WHERE batch_id = ? AND shard_key = ? AND generation_id = ?
            """,
            (batch_id, plan.shard_key, target_gid),
        ).fetchone()
        if existing_link is not None:
            position = int(existing_link["position"])
        else:
            position = chain_registry.next_chain_position(conn, batch_id, plan.shard_key)

        decisions.append(
            ConvergenceDecision(
                shard_key=plan.shard_key,
                batch_id=batch_id,
                decision=plan.decision,
                original_generation_id=root_generation_id,
                generation_id=target_gid,
                content_fingerprint=plan.desired_fp,
                manifest_checksum=checksum,
                doc_count=plan.doc_count,
                pointer_version_before=plan.version_before,
                pointer_version_after=version_after,
                current_generation_id=plan.current_generation_id,
                reused_artifact=plan.reused_artifact,
                created_artifact=plan.created_artifact,
                pointer_advanced=bool(advanced),
                chain_position=position,
                link_role=plan.link_role,
                tombstoned_vins=plan.tombstoned_vins,
                detail=plan.detail,
            )
        )
    return decisions


def _chain_view(ledger: ShardLedgerDB, batch_id: str, root_generation_id: str) -> dict[str, Any]:
    conn = ledger.connect()
    try:
        links = chain_registry.get_chain_links(conn, batch_id)
        shards: dict[str, list[dict[str, Any]]] = {}
        for link in links:
            shards.setdefault(str(link["shard_key"]), []).append(
                {
                    "position": int(link["position"]),
                    "generation_id": str(link["generation_id"]),
                    "content_fingerprint": str(link["content_fingerprint"]),
                    "link_role": str(link["link_role"]),
                    "decision": str(link["decision"]),
                    "from_generation_id": link["from_generation_id"],
                    "pointer_version_before": int(link["pointer_version_before"]),
                    "pointer_version_after": int(link["pointer_version_after"]),
                    "manifest_checksum": str(link["manifest_checksum"]),
                }
            )
        return {
            "batch_id": batch_id,
            "original_generation_id": root_generation_id,
            "shard_count": len(shards),
            "chain_shard_count": len(shards),
            "shards": dict(sorted(shards.items())),
        }
    finally:
        conn.close()


def _persist_chain_links(
    conn: Any,
    *,
    deps: ConvergenceDeps,
    decision: ConvergenceDecision,
    root_generation_id: str,
    ts: int,
) -> int:
    """Ensure the root G0 anchor and the decision target link exist; return target position."""
    if decision.generation_id != root_generation_id:
        root_row, root_manifest = deps.builder.get_registered_generation(
            decision.shard_key, root_generation_id
        )
        if root_row is not None and root_manifest is not None:
            root_fp = content_fingerprint_manifest(root_manifest)
            transition = conn.execute(
                """
                SELECT from_version, to_version
                FROM pointer_transitions
                WHERE shard_key = ? AND to_generation_id = ?
                ORDER BY transition_id DESC
                LIMIT 1
                """,
                (decision.shard_key, root_generation_id),
            ).fetchone()
            root_v_before = int(transition["from_version"]) if transition is not None else 0
            root_v_after = int(transition["to_version"]) if transition is not None else 0
            chain_registry.insert_chain_link(
                conn,
                batch_id=decision.batch_id,
                shard_key=decision.shard_key,
                generation_id=root_generation_id,
                content_fingerprint=root_fp,
                link_role=ROLE_ORIGINAL,
                decision="root_anchor",
                from_generation_id=None,
                pointer_version_before=root_v_before,
                pointer_version_after=root_v_after,
                manifest_checksum=str(root_row["manifest_checksum"]),
                ts=ts,
            )
    return chain_registry.insert_chain_link(
        conn,
        batch_id=decision.batch_id,
        shard_key=decision.shard_key,
        generation_id=decision.generation_id,
        content_fingerprint=decision.content_fingerprint,
        link_role=decision.link_role,
        decision=decision.decision,
        from_generation_id=decision.current_generation_id,
        pointer_version_before=decision.pointer_version_before,
        pointer_version_after=decision.pointer_version_after,
        manifest_checksum=decision.manifest_checksum,
        ts=ts,
    )


def run_convergence(
    request: PublishConvergenceRequest,
    deps: ConvergenceDeps,
) -> PublishConvergenceResult:
    """Execute the state-driven converge loop until the batch reaches one linear chain."""
    ledger = deps.ledger_db
    batch_id = request.resolved_batch_id()
    ts = chain_registry.now_ms()

    # Resolve records once for the batch fingerprint / attempt bookkeeping.
    records, feed_delist, _ = _prepare_records(request, deps)
    request_digest = request.request_digest or canonical_digest(
        {
            "generation_id": request.generation_id,
            "batch_id": batch_id,
            "target_batch_seq": request.target_batch_seq,
            "records": [r.to_dict() for r in records],
            "feed_delist_vins": sorted(feed_delist),
            "actor": request.actor,
            "reason": request.reason,
        }
    )
    batch_fp = batch_content_fingerprint(request, records, feed_delist)

    # Batch registration / attempt accounting (the stable root G0 is fixed at first sight).
    with ledger.transaction(immediate=True) as conn:
        batch, created = chain_registry.ensure_batch(
            conn,
            batch_id=batch_id,
            original_generation_id=request.generation_id,
            content_fingerprint=batch_fp,
            target_batch_seq=request.target_batch_seq,
            actor=request.actor,
            reason=request.reason,
            request_digest=request_digest,
            ts=ts,
        )
        root_generation_id = str(batch["original_generation_id"]) if batch is not None else request.generation_id
        if created:
            attempt_no = 1
        else:
            attempt_no = chain_registry.bump_batch_attempt(conn, batch_id, ts=ts)

    max_rounds = max(1, int(request.max_rounds))
    last_conflict: StalePointerVersionError | None = None
    cache_epoch_after = int(ledger.read_cache_state()["cache_epoch"])
    commit_digest = ""
    rounds_used = 1

    for round_no in range(1, max_rounds + 1):
        rounds_used = round_no
        round_ts = chain_registry.now_ms()
        round_plan = plan_round(
            request, root_generation_id, deps, ts=round_ts
        )

        pending = [p for p in round_plan.plans if p.need_pointer_switch]
        committed_by_shard: dict[str, Any] = {}
        try:
            if pending:
                commit_requests = [
                    PointerCommitRequest(
                        shard_key=plan.shard_key,
                        generation_id=plan.target_generation_id,
                        expected_version=plan.expected_version,
                        manifest_checksum=plan.target_checksum,
                        actor=request.actor,
                        policy_tag="retry_convergence",
                        reason=f"retry_converge:{batch_id}:{request.reason}",
                    )
                    for plan in pending
                ]
                commit_result = deps.pointers.commit_pointers(commit_requests)
                committed_by_shard = {
                    state.shard_key: state for state in commit_result.committed_pointers
                }
                cache_epoch_after = int(commit_result.cache_epoch_after)
                commit_digest = commit_result.commit_digest
        except StalePointerVersionError as exc:
            last_conflict = exc
            with ledger.transaction(immediate=True) as conn:
                chain_registry.record_attempt(
                    conn,
                    batch_id=batch_id,
                    attempt_no=attempt_no,
                    round_no=round_no,
                    outcome=ATTEMPT_OUTCOME_CONFLICT,
                    conflict_detail=str(exc),
                    ts=chain_registry.now_ms(),
                )
            continue

        # Success: persist per-shard convergence state + append chain links + round audit row.
        finalized_decisions: list[ConvergenceDecision] = []
        with ledger.transaction(immediate=True) as conn:
            decisions = _build_decisions(
                request, batch_id, root_generation_id, round_plan, committed_by_shard, conn
            )
            chain_registry.mark_batch_converged(
                conn, batch_id, content_fingerprint=batch_fp, ts=chain_registry.now_ms()
            )
            for decision in decisions:
                chain_registry.upsert_batch_shard(conn, decision, ts=chain_registry.now_ms())
                target_position = _persist_chain_links(
                    conn,
                    deps=deps,
                    decision=decision,
                    root_generation_id=root_generation_id,
                    ts=chain_registry.now_ms(),
                )
                finalized_decisions.append(
                    replace(decision, chain_position=target_position)
                )
            chain_registry.record_attempt(
                conn,
                batch_id=batch_id,
                attempt_no=attempt_no,
                round_no=round_no,
                outcome=ATTEMPT_OUTCOME_CONVERGED,
                decisions=finalized_decisions,
                ts=chain_registry.now_ms(),
            )

        idempotent = all(not d.pointer_advanced for d in finalized_decisions)
        chain_view = _chain_view(ledger, batch_id, root_generation_id)
        return PublishConvergenceResult(
            batch_id=batch_id,
            original_generation_id=root_generation_id,
            content_fingerprint=batch_fp,
            status=BATCH_STATUS_CONVERGED,
            rounds=rounds_used,
            attempt_count=attempt_no,
            idempotent=idempotent,
            cache_epoch_after=cache_epoch_after,
            commit_digest=commit_digest,
            future_batch_skipped_vins=list(round_plan.future_skipped),
            decisions=finalized_decisions,
            chain=chain_view,
            conflict_rounds=round_no - 1,
        )

    # Bounded re-drive exhausted: surface the latest optimistic-lock conflict.
    assert last_conflict is not None
    raise last_conflict

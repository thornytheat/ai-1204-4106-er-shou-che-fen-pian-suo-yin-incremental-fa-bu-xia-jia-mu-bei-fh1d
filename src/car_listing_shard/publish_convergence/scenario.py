"""Deterministic end-to-end scenario for the retry-convergence guarantee.

The scenario reproduces the exact conflict described in the task brief:

1. gen1 baseline is live across all shards;
2. batch G0 (gen2 content) is built once (attempt 1 artifacts);
3. concurrent partial shard switching commits G0 on two shards while a stale-version
   commit on another shard is rejected (the batch switch aborts);
4. late delist tombstones arrive (one VIN already live inside G0 on ``east__midrange``);
5. the state-driven convergence retry is run twice — the first converges every shard to one
   linear chain (reuse G0 where content is identical, mint content-addressed successors only
   where late delists changed content), the second is a pure idempotent no-op;
6. the late-delisted VINs stay hidden in national search through convergence and through a
   batch-chain rollback to G0; a post-rollback sweep restores a zero-zombie audit.

The returned dict carries every evidence flag; ``tests/test_publish_convergence.py`` asserts it.
"""

from __future__ import annotations

import hashlib
import tempfile
from pathlib import Path
from typing import Any

from car_listing_shard.core.shard_ledger_db import (
    ShardLedgerDB,
    StalePointerVersionError,
    load_topology_config,
)
from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.contracts import PointerCommitRequest
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.publish_convergence.contracts import PublishConvergenceRequest
from car_listing_shard.publish_convergence.service import PublishRetryCoordinatorService
from car_listing_shard.shard_audit_trail.service import ShardAuditTrailService
from car_listing_shard.tombstone_sweeper.contracts import TombstoneMarkRequest
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService

SAMPLE_DIR = Path(__file__).resolve().parents[3] / "sample_data"

BATCH_ID = "batch_retry_convergence_demo"
ROOT_GENERATION_ID = "rc_batch_g0"
BASELINE_GENERATION_ID = "rc_gen1_baseline"

# Late-arriving delist records (all three live inside batch G0 shards).
LATE_DELISTS: tuple[dict[str, str | int], ...] = (
    {"vin": "LBV5S3108M5100002", "shard_key": "north__premium", "reason": "late_sold_contract",
     "sold_at_ms": 1765000200000},
    {"vin": "LRW3E7FA7NC100005", "shard_key": "east__midrange", "reason": "late_online_deposit",
     "sold_at_ms": 1765000300000},
    {"vin": "LVGBE40K3N8100009", "shard_key": "south__midrange", "reason": "late_transfer_out",
     "sold_at_ms": 1765000400000},
)
LATE_DELIST_VINS = tuple(str(item["vin"]) for item in LATE_DELISTS)

PARTIAL_COMMITTED_SHARDS = ("north__midrange", "east__midrange")
STALE_CONFLICT_SHARD = "north__premium"
BATCH_SHARDS = (
    "east__midrange",
    "east__premium",
    "north__midrange",
    "north__premium",
    "south__midrange",
    "west__premium",
)
MINTED_SHARDS = ("east__midrange", "north__premium", "south__midrange")


def _file_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def run_retry_convergence_scenario(data_dir: Path | str | None = None) -> dict[str, Any]:
    """Execute the scenario in ``data_dir`` (or a fresh temporary directory) and return evidence."""
    temp_ctx = tempfile.TemporaryDirectory(prefix="car_retry_convergence_") if data_dir is None else None
    work_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(data_dir)
    try:
        topology = load_topology_config()
        eval_ts = 1765000000000

        ledger = ShardLedgerDB(work_dir)
        parser = VehicleFeedParserService(topology)
        builder = AttrShardBuilderService(ledger)
        pointers = GenerationPointerService(ledger)
        sweeper = TombstoneSweeperService(ledger)
        coordinator = PublishRetryCoordinatorService(
            ledger, topology, parser=parser, builder=builder, pointers=pointers, sweeper=sweeper
        )
        retriever = FacetRetrieverService(ledger, topology)
        auditor = ShardAuditTrailService(ledger)

        gen1_parse = parser.parse_feed_file(SAMPLE_DIR / "national_listings_gen1.jsonl", evaluation_ts_ms=eval_ts)
        gen2_parse = parser.parse_feed_file(SAMPLE_DIR / "national_listings_gen2.jsonl", evaluation_ts_ms=eval_ts)

        # Step 1: baseline generation live across the national shard topology.
        baseline_build = builder.build_generation(
            generation_id=BASELINE_GENERATION_ID,
            target_batch_seq=1,
            records=gen1_parse.accepted_records,
            carry_forward_active=False,
        )
        baseline_commit = pointers.commit_build_result(
            baseline_build, actor="scenario_baseline", reason="gen1_baseline"
        )
        baseline_versions = pointers.snapshot_expected_versions(BATCH_SHARDS)

        # Step 2: attempt-1 build of the retry batch under the stable original generation G0.
        g0_build = builder.build_generation(
            generation_id=ROOT_GENERATION_ID,
            target_batch_seq=2,
            records=gen2_parse.accepted_records,
            delist_vins=gen2_parse.delist_vins,
            carry_forward_active=True,
        )
        g0_checksums = {
            shard: g0_build.built_shards[shard].manifest_checksum for shard in BATCH_SHARDS
        }
        g0_paths = {
            shard: Path(g0_build.manifest_paths[shard]) for shard in BATCH_SHARDS
        }
        g0_file_hashes_before = {shard: _file_sha256(path) for shard, path in g0_paths.items()}
        g0_registered_before = {
            shard: builder.get_registered_generation(shard, ROOT_GENERATION_ID)[0]["manifest_checksum"]
            for shard in BATCH_SHARDS
        }

        # Step 3: concurrent partial switch — two shards successfully join G0.
        partial_requests = [
            PointerCommitRequest(
                shard_key=shard,
                generation_id=ROOT_GENERATION_ID,
                expected_version=int(baseline_versions[shard]),
                manifest_checksum=g0_checksums[shard],
                actor="concurrent_worker_a",
                reason="attempt1_partial_shard_switch",
            )
            for shard in PARTIAL_COMMITTED_SHARDS
        ]
        partial_commit = pointers.commit_pointers(partial_requests)
        partial_versions = {
            state.shard_key: state.pointer_version for state in partial_commit.committed_pointers
        }

        # Step 4: a stale expected_version on another shard aborts the remaining switch (TRAP-26).
        conflict: dict[str, Any] = {"raised": False}
        stale_req = PointerCommitRequest(
            shard_key=STALE_CONFLICT_SHARD,
            generation_id=ROOT_GENERATION_ID,
            expected_version=0,  # worker snapshot predates the live baseline version (1)
            manifest_checksum=g0_checksums[STALE_CONFLICT_SHARD],
            actor="concurrent_worker_b",
            reason="attempt1_stale_conflict",
        )
        try:
            pointers.commit_pointers([stale_req])
        except StalePointerVersionError as exc:
            conflict = {
                "raised": True,
                "shard_key": exc.shard_key,
                "expected_version": exc.expected_version,
                "actual_version": exc.actual_version,
                "detail": str(exc),
            }

        versions_at_conflict = {
            shard: (pointers.get_pointer(shard).pointer_version if pointers.get_pointer(shard) else 0)
            for shard in BATCH_SHARDS
        }
        gens_at_conflict = {
            shard: (pointers.get_pointer(shard).generation_id if pointers.get_pointer(shard) else None)
            for shard in BATCH_SHARDS
        }

        # Step 5: late delist records arrive while the retry is in flight.
        tomb_reqs = [
            TombstoneMarkRequest(
                vin=str(item["vin"]),
                reason=str(item["reason"]),
                sold_at_ms=int(item["sold_at_ms"]),
                shard_key=str(item["shard_key"]),
            )
            for item in LATE_DELISTS
        ]
        marked = sweeper.mark_tombstones(tomb_reqs)
        cache_epoch_after_delists = retriever._sync_cache_epoch()[0]

        def national_visible_vins() -> set[str]:
            resp = retriever.search(FacetSearchQuery(text_query="", top_k=10000), use_cache=False)
            return {hit.vin.upper() for hit in resp.hits}

        visible_after_delist = national_visible_vins()
        delists_hidden_after_mark = sorted(set(LATE_DELIST_VINS) - visible_after_delist)

        # Step 6: first state-driven convergence retry.
        request = PublishConvergenceRequest(
            generation_id=ROOT_GENERATION_ID,
            batch_id=BATCH_ID,
            target_batch_seq=2,
            records=gen2_parse.accepted_records,
            feed_delist_vins=tuple(gen2_parse.delist_vins),
            actor="retry_worker",
            reason="conflict_retry_converge",
            apply_ledger_tombstones=True,
            max_rounds=4,
        )
        r1 = coordinator.converge_publish(request)
        versions_after_r1 = {
            d.shard_key: d.pointer_version_after for d in r1.decisions
        }
        gens_after_r1 = {
            d.shard_key: d.generation_id for d in r1.decisions
        }
        g0_file_hashes_after_r1 = {shard: _file_sha256(path) for shard, path in g0_paths.items()}
        g0_registered_after_r1 = {
            shard: builder.get_registered_generation(shard, ROOT_GENERATION_ID)[0]["manifest_checksum"]
            for shard in BATCH_SHARDS
        }

        visible_after_r1 = national_visible_vins()
        delists_hidden_after_r1 = sorted(set(LATE_DELIST_VINS) - visible_after_r1)

        # Step 7: second identical retry must be a pure idempotent no-op.
        r2 = coordinator.converge_publish(
            PublishConvergenceRequest(
                generation_id=ROOT_GENERATION_ID,
                batch_id=BATCH_ID,
                target_batch_seq=2,
                records=gen2_parse.accepted_records,
                feed_delist_vins=tuple(gen2_parse.delist_vins),
                actor="retry_worker",
                reason="conflict_retry_converge",
                apply_ledger_tombstones=True,
            )
        )
        versions_after_r2 = {
            d.shard_key: d.pointer_version_after for d in r2.decisions
        }
        g0_file_hashes_after_r2 = {shard: _file_sha256(path) for shard, path in g0_paths.items()}

        chain_view = coordinator.get_generation_chain(BATCH_ID)
        chain_summary = {
            shard: [
                {"position": link["position"], "generation_id": link["generation_id"],
                 "decision": link["decision"], "link_role": link["link_role"]}
                for link in links
            ]
            for shard, links in chain_view["shards"].items()
        }

        # Step 8: batch-chain rollback of the tombstone-minted successors back to root G0.
        rollback_ticket = coordinator.rollback_batch_chain(
            BATCH_ID,
            shard_keys=MINTED_SHARDS,
            actor="scenario_rollback",
            reason="verify_single_chain_rollback",
        )
        visible_after_rollback = national_visible_vins()
        delists_hidden_after_rollback = sorted(set(LATE_DELIST_VINS) - visible_after_rollback)
        versions_after_rollback = {
            detail.shard_key: detail.to_version for detail in rollback_ticket.reverted_shards
        }
        gens_after_rollback = {
            detail.shard_key: detail.to_generation_id for detail in rollback_ticket.reverted_shards
        }

        # Step 9: vacuum the rollback-re-exposed physical zombies and re-audit.
        sweep_report = sweeper.sweep_active_shards(
            shard_keys=list(MINTED_SHARDS), actor="scenario_post_rollback_sweep"
        )
        final_audit = auditor.run_audit(persist=True)
        visible_after_sweep = national_visible_vins()
        delists_hidden_after_sweep = sorted(set(LATE_DELIST_VINS) - visible_after_sweep)

        g0_never_rewritten = (
            g0_file_hashes_before == g0_file_hashes_after_r1 == g0_file_hashes_after_r2
            and g0_registered_before == g0_registered_after_r1
        )
        r2_all_idempotent = r2.idempotent and all(
            d.decision == "already_converged" and not d.pointer_advanced for d in r2.decisions
        )
        versions_unchanged_by_r2 = versions_after_r1 == versions_after_r2
        chain_is_linear = all(
            [link["position"] for link in links] == list(range(1, len(links) + 1))
            for links in chain_view["shards"].values()
        )
        all_late_delists_hidden = (
            set(delists_hidden_after_r1) == set(LATE_DELIST_VINS)
            and set(delists_hidden_after_rollback) == set(LATE_DELIST_VINS)
            and set(delists_hidden_after_sweep) == set(LATE_DELIST_VINS)
        )

        status_ok = (
            conflict["raised"]
            and r1.status == "converged"
            and r2.status == "converged"
            and g0_never_rewritten
            and r2_all_idempotent
            and versions_unchanged_by_r2
            and chain_is_linear
            and all_late_delists_hidden
            and final_audit.passed
            and final_audit.total_physical_zombies == 0
        )

        return {
            "mode": "retry_convergence",
            "status": "ok" if status_ok else "invariant_violation",
            "data_dir": str(work_dir),
            "batch_id": BATCH_ID,
            "root_generation_id": ROOT_GENERATION_ID,
            "baseline_generation_id": BASELINE_GENERATION_ID,
            "setup": {
                "baseline_commit_count": len(baseline_commit.committed_pointers),
                "baseline_versions": baseline_versions,
                "g0_checksums": g0_checksums,
                "partial_committed_shards": PARTIAL_COMMITTED_SHARDS,
                "partial_versions": partial_versions,
                "conflict": conflict,
                "versions_at_conflict": versions_at_conflict,
                "gens_at_conflict": gens_at_conflict,
                "late_delist_marked": len(marked),
                "cache_epoch_after_delists": cache_epoch_after_delists,
            },
            "convergence_first": r1.to_dict(),
            "convergence_second": {
                "idempotent": r2.idempotent,
                "attempt_count": r2.attempt_count,
                "decision_counts": r2.decision_counts(),
                "versions": versions_after_r2,
                "decisions": [d.to_dict() for d in r2.decisions],
            },
            "versions_after_first": versions_after_r1,
            "generations_after_first": gens_after_r1,
            "g0_immutability": {
                "file_hashes_before": g0_file_hashes_before,
                "file_hashes_after_first": g0_file_hashes_after_r1,
                "file_hashes_after_second": g0_file_hashes_after_r2,
                "registered_checksums_before": g0_registered_before,
                "registered_checksums_after_first": g0_registered_after_r1,
                "never_rewritten": g0_never_rewritten,
            },
            "chain_summary": chain_summary,
            "chain_is_linear": chain_is_linear,
            "search_visibility": {
                "late_delists": list(LATE_DELIST_VINS),
                "hidden_after_delist_mark": delists_hidden_after_mark,
                "hidden_after_first_convergence": delists_hidden_after_r1,
                "hidden_after_batch_rollback": delists_hidden_after_rollback,
                "hidden_after_post_rollback_sweep": delists_hidden_after_sweep,
                "visible_after_delist_mark": sorted(visible_after_delist & set(LATE_DELIST_VINS)),
            },
            "batch_rollback": {
                "ticket_id": rollback_ticket.ticket_id,
                "reverted_shard_count": len(rollback_ticket.reverted_shards),
                "versions_after_rollback": versions_after_rollback,
                "generations_after_rollback": gens_after_rollback,
                "cache_epoch_after": rollback_ticket.cache_epoch_after,
            },
            "post_rollback_sweep": sweep_report.to_dict(),
            "final_audit": {
                "passed": final_audit.passed,
                "active_shard_count": final_audit.active_shard_count,
                "total_live_docs": final_audit.total_live_docs,
                "total_physical_zombies": final_audit.total_physical_zombies,
                "mismatch_count": final_audit.mismatch_count,
                "findings": [f.code for f in final_audit.findings],
            },
            "invariants": {
                "conflict_observed": conflict["raised"],
                "g0_never_rewritten": g0_never_rewritten,
                "second_retry_idempotent": r2_all_idempotent,
                "versions_unchanged_by_second_retry": versions_unchanged_by_r2,
                "chain_is_linear": chain_is_linear,
                "late_delists_never_reappear": all_late_delists_hidden,
                "final_audit_clean": bool(final_audit.passed and final_audit.total_physical_zombies == 0),
            },
        }
    finally:
        if temp_ctx is not None:
            temp_ctx.cleanup()

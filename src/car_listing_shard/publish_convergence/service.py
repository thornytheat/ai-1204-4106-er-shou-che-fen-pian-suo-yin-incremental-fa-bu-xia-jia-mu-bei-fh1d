"""Service facade for state-driven publish retry convergence and batch generation chains."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Iterable

from car_listing_shard.core.shard_ledger_db import ShardLedgerDB
from car_listing_shard.attr_shard_builder.service import AttrShardBuilderService
from car_listing_shard.facet_retriever.contracts import FacetSearchQuery
from car_listing_shard.facet_retriever.service import FacetRetrieverService
from car_listing_shard.generation_pointer.service import GenerationPointerService
from car_listing_shard.publish_convergence import chain_registry
from car_listing_shard.publish_convergence.convergence_engine import run_convergence
from car_listing_shard.publish_convergence.contracts import (
    PublishConvergenceRequest,
    PublishConvergenceResult,
)
from car_listing_shard.rollback_coordinator.service import RollbackCoordinatorService
from car_listing_shard.tombstone_sweeper.service import TombstoneSweeperService
from car_listing_shard.vehicle_feed_parser.service import VehicleFeedParserService
from car_listing_shard.core.shard_ledger_db import load_topology_config


class PublishRetryCoordinatorService:
    """Orchestrates conflict-safe retries of one incremental publish batch.

    The coordinator is the system-of-record decision point for the reuse-vs-new-generation
    question: it reads actual pointer/generation/tombstone state per shard and converges all
    retry attempts into a single append-only, rollbackable batch generation chain.
    """

    def __init__(
        self,
        ledger_db: ShardLedgerDB,
        topology: dict[str, Any] | None = None,
        parser: VehicleFeedParserService | None = None,
        builder: AttrShardBuilderService | None = None,
        pointers: GenerationPointerService | None = None,
        sweeper: TombstoneSweeperService | None = None,
    ) -> None:
        self.ledger_db = ledger_db
        self.topology = topology if topology is not None else load_topology_config()
        self.parser = parser or VehicleFeedParserService(self.topology)
        self.builder = builder or AttrShardBuilderService(ledger_db)
        self.pointers = pointers or GenerationPointerService(ledger_db)
        self.sweeper = sweeper or TombstoneSweeperService(ledger_db)
        self.rollback = RollbackCoordinatorService(ledger_db)

    # -- core entrypoint -----------------------------------------------------

    def converge_publish(
        self, request: PublishConvergenceRequest
    ) -> PublishConvergenceResult:
        """Run one state-driven convergence call for the requested batch."""
        return run_convergence(request, self)

    # -- ergonomic entrypoints ----------------------------------------------

    def retry_publish(
        self,
        *,
        generation_id: str,
        target_batch_seq: int,
        feed_path: Path | str | None = None,
        raw_rows: list[dict[str, Any]] | None = None,
        records: list[Any] | None = None,
        batch_id: str | None = None,
        evaluation_ts_ms: int | None = None,
        feed_delist_vins: Iterable[str] = (),
        actor: str = "retry_coordinator",
        reason: str = "publish_retry_convergence",
        apply_ledger_tombstones: bool = True,
        max_rounds: int = 4,
    ) -> PublishConvergenceResult:
        """Parse a feed file/rows (or accept parsed records) and converge the retry."""
        if feed_path is not None:
            report = self.parser.parse_feed_file(feed_path, evaluation_ts_ms=evaluation_ts_ms)
            records = list(report.accepted_records)
            delist = {v.upper() for v in report.delist_vins}
            delist.update(v.strip().upper() for v in feed_delist_vins if v.strip())
            feed_delist_tuple = tuple(sorted(delist))
            eval_ts = report.evaluation_ts_ms if evaluation_ts_ms is None else evaluation_ts_ms
        else:
            feed_delist_tuple = tuple(
                sorted({v.strip().upper() for v in feed_delist_vins if v.strip()})
            )
            eval_ts = evaluation_ts_ms
        request = PublishConvergenceRequest(
            generation_id=generation_id,
            target_batch_seq=target_batch_seq,
            batch_id=batch_id,
            records=records,
            raw_rows=raw_rows if records is None and raw_rows is not None else None,
            evaluation_ts_ms=eval_ts,
            feed_delist_vins=feed_delist_tuple,
            actor=actor,
            reason=reason,
            apply_ledger_tombstones=apply_ledger_tombstones,
            max_rounds=max_rounds,
        )
        return self.converge_publish(request)

    def converge_rows(
        self,
        *,
        generation_id: str,
        target_batch_seq: int,
        records: list[dict[str, Any]],
        batch_id: str | None = None,
        evaluation_ts_ms: int | None = None,
        actor: str = "api_retry_coordinator",
        reason: str = "api_publish_retry",
        apply_ledger_tombstones: bool = True,
        max_rounds: int = 4,
    ) -> PublishConvergenceResult:
        """Converge raw JSON rows exactly like ``POST /api/publish/retry``."""
        request = PublishConvergenceRequest(
            generation_id=generation_id,
            target_batch_seq=target_batch_seq,
            batch_id=batch_id,
            raw_rows=records,
            evaluation_ts_ms=evaluation_ts_ms,
            actor=actor,
            reason=reason,
            apply_ledger_tombstones=apply_ledger_tombstones,
            max_rounds=max_rounds,
        )
        return self.converge_publish(request)

    # -- chain inspection ----------------------------------------------------

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        conn = self.ledger_db.connect()
        try:
            return chain_registry.get_batch(conn, batch_id)
        finally:
            conn.close()

    def get_generation_chain(self, batch_id: str) -> dict[str, Any]:
        """Return the converged linear generation chain for a batch, per shard."""
        batch = self.get_batch(batch_id)
        if batch is None:
            raise KeyError(f"Unknown publish batch: {batch_id}")
        conn = self.ledger_db.connect()
        try:
            links = chain_registry.get_chain_links(conn, batch_id)
            shard_states = chain_registry.get_batch_shards(conn, batch_id)
            attempts = chain_registry.list_retry_attempts(conn, batch_id)
        finally:
            conn.close()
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
                    "created_at_ms": int(link["created_at_ms"]),
                }
            )
        return {
            "batch_id": batch_id,
            "original_generation_id": str(batch["original_generation_id"]),
            "status": str(batch["status"]),
            "attempt_count": int(batch["attempt_count"]),
            "content_fingerprint": str(batch["content_fingerprint"]),
            "target_batch_seq": int(batch["target_batch_seq"]),
            "converged_at_ms": batch["converged_at_ms"],
            "shard_count": len(shards),
            "shard_states": [dict(s) for s in shard_states],
            "shards": dict(sorted(shards.items())),
            "retry_attempts": attempts,
        }

    # -- batch-scoped rollback ----------------------------------------------

    def rollback_batch_chain(
        self,
        batch_id: str,
        *,
        shard_keys: Iterable[str] | None = None,
        actor: str = "retry_coordinator",
        reason: str = "batch_chain_rollback",
    ) -> Any:
        """Roll shards of a converged batch back to the batch's root original generation G0.

        Delegates to M5's verified atomic rollback (checksum pre-validation + swept-tombstone
        resurrection guard + cache epoch invalidation). Active tombstones keep late-delisted
        vehicles hidden even when an older root manifest physically contains them.
        """
        chain = self.get_generation_chain(batch_id)
        root_generation_id = chain["original_generation_id"]
        all_shards = [state["shard_key"] for state in chain["shard_states"]]
        keys = tuple(sorted({k.strip() for k in (shard_keys or all_shards) if k.strip()}))
        unknown = sorted(set(keys) - set(all_shards))
        if unknown:
            raise KeyError(f"Shard keys not part of batch {batch_id}: {unknown}")
        return self.rollback.rollback(
            target_generation_id=root_generation_id,
            shard_keys=keys,
            actor=actor,
            reason=f"{reason}:{batch_id}",
        )

    def national_search_hidden_vins(
        self,
        *,
        vins: Iterable[str],
        top_k: int = 10000,
    ) -> dict[str, Any]:
        """Diagnostic helper: run a national (no region/band filter) search and report VIN visibility."""
        retriever = FacetRetrieverService(self.ledger_db, self.topology)
        response = retriever.search(FacetSearchQuery(text_query="", top_k=top_k))
        visible = {hit.vin.upper() for hit in response.hits}
        wanted = {v.strip().upper() for v in vins if v.strip()}
        return {
            "cache_epoch": response.cache_epoch,
            "queried_shards": response.queried_shards,
            "visible_vins": sorted(visible & wanted),
            "hidden_vins": sorted(wanted - visible),
            "total_hits": len(response.hits),
        }


# Aliases for callers that prefer the "convergence service" naming.
PublishConvergenceService = PublishRetryCoordinatorService


# Method aliases for the common retry vocabulary.
def _alias_converge(self: PublishRetryCoordinatorService, request: PublishConvergenceRequest):
    return self.converge_publish(request)


PublishRetryCoordinatorService.converge = _alias_converge  # type: ignore[attr-defined]
PublishRetryCoordinatorService.publish_retry = PublishRetryCoordinatorService.converge_publish  # type: ignore[attr-defined]

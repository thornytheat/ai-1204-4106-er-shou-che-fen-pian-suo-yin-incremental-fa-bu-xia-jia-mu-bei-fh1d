"""Contracts for state-driven publish retry convergence and the rollbackable generation chain.

The retry problem this module solves:

* Reusing the original generation id (``generation_id`` / G0) on retry can rejoin shards that
  already committed G0, but a naive rebuild overwrites the manifest of a generation that is
  already externally effective.
* Minting a brand-new generation id on every retry keeps old content immutable but leaves one
  logical batch with many competing rollback versions.

``PublishRetryCoordinatorService`` decides reuse-vs-mint per shard from the *actual* ledger
state and converges every retry into one linear, rollbackable batch generation chain.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any

from car_listing_shard.vehicle_feed_parser.contracts import ListingRecord

# Decision codes emitted per shard by the convergence state machine.
DECISION_ALREADY_CONVERGED = "already_converged"
DECISION_CREATE_ORIGINAL = "create_original"
DECISION_REUSE_ORIGINAL = "reuse_original"
DECISION_REUSE_REGISTERED = "reuse_registered"
DECISION_MINT_RETRY = "mint_retry_generation"

# Chain link roles.
ROLE_ORIGINAL = "original"
ROLE_RETRY = "retry"
ROLE_CONVERGED = "converged"

BATCH_STATUS_CONVERGED = "converged"
BATCH_STATUS_IN_PROGRESS = "in_progress"
ATTEMPT_OUTCOME_CONVERGED = "converged"
ATTEMPT_OUTCOME_CONFLICT = "conflict"


@dataclass(frozen=True)
class PublishConvergenceRequest:
    """Idempotent retry/convergence intent for one logical publish batch.

    ``generation_id`` is the stable *original* generation anchor G0 of the batch and must be
    reused across retries of the same batch. ``batch_id`` defaults to ``batch:<generation_id>``
    so callers that already track a batch id can supply it explicitly.
    """

    generation_id: str
    target_batch_seq: int
    batch_id: str | None = None
    records: list[ListingRecord] | None = None
    raw_rows: list[dict[str, Any]] | None = None
    evaluation_ts_ms: int | None = None
    feed_delist_vins: tuple[str, ...] = ()
    expected_versions: dict[str, int] | None = None
    actor: str = "retry_coordinator"
    reason: str = "publish_retry_convergence"
    apply_ledger_tombstones: bool = True
    carry_forward_active: bool = True
    max_rounds: int = 4
    request_digest: str | None = None

    def resolved_batch_id(self) -> str:
        return self.batch_id or f"batch_{self.generation_id}"

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        if self.records is not None:
            payload["records"] = [r.to_dict() for r in self.records]
        if self.raw_rows is not None:
            payload["raw_rows"] = list(self.raw_rows)
        payload["feed_delist_vins"] = list(self.feed_delist_vins)
        return payload


@dataclass(frozen=True)
class ConvergenceDecision:
    """Per-shard verdict produced by the state-driven convergence planner."""

    shard_key: str
    batch_id: str
    decision: str
    original_generation_id: str
    generation_id: str
    content_fingerprint: str
    manifest_checksum: str
    doc_count: int
    pointer_version_before: int
    pointer_version_after: int
    current_generation_id: str | None
    reused_artifact: bool
    created_artifact: bool
    pointer_advanced: bool
    chain_position: int
    link_role: str
    tombstoned_vins: tuple[str, ...] = ()
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["tombstoned_vins"] = list(self.tombstoned_vins)
        return payload


@dataclass
class PublishConvergenceResult:
    """Aggregate outcome of one convergence call (all shards converge atomically per round)."""

    batch_id: str
    original_generation_id: str
    content_fingerprint: str
    status: str = BATCH_STATUS_CONVERGED
    rounds: int = 1
    attempt_count: int = 1
    idempotent: bool = False
    cache_epoch_after: int = 0
    commit_digest: str = ""
    future_batch_skipped_vins: list[str] = field(default_factory=list)
    decisions: list[ConvergenceDecision] = field(default_factory=list)
    chain: dict[str, Any] = field(default_factory=dict)
    conflict_rounds: int = 0

    @property
    def converged_shard_count(self) -> int:
        return len(self.decisions)

    @property
    def advanced_shard_count(self) -> int:
        return sum(1 for d in self.decisions if d.pointer_advanced)

    @property
    def new_generation_count(self) -> int:
        return sum(1 for d in self.decisions if d.created_artifact)

    def decision_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for decision in self.decisions:
            counts[decision.decision] = counts.get(decision.decision, 0) + 1
        return dict(sorted(counts.items()))

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "original_generation_id": self.original_generation_id,
            "content_fingerprint": self.content_fingerprint,
            "status": self.status,
            "rounds": self.rounds,
            "attempt_count": self.attempt_count,
            "idempotent": self.idempotent,
            "cache_epoch_after": self.cache_epoch_after,
            "commit_digest": self.commit_digest,
            "future_batch_skipped_vins": list(self.future_batch_skipped_vins),
            "converged_shard_count": self.converged_shard_count,
            "advanced_shard_count": self.advanced_shard_count,
            "new_generation_count": self.new_generation_count,
            "decision_counts": self.decision_counts(),
            "decisions": [d.to_dict() for d in self.decisions],
            "chain": self.chain,
        }

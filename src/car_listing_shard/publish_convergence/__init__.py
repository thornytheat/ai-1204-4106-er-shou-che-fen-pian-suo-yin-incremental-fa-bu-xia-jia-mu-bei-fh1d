"""M8: State-driven publish retry convergence and rollbackable generation chains.

Resolves the reuse-or-mint dilemma for incremental publish retries under concurrent shard-switch
version conflicts by deciding per shard from actual ledger state, never rewriting an effective
generation, making identical-content retries idempotent, and folding late delist tombstones into
the converged chain so sold/delisted VINs never reappear in national search.
"""

from car_listing_shard.publish_convergence.contracts import (
    DECISION_ALREADY_CONVERGED,
    DECISION_CREATE_ORIGINAL,
    DECISION_MINT_RETRY,
    DECISION_REUSE_ORIGINAL,
    DECISION_REUSE_REGISTERED,
    ConvergenceDecision,
    PublishConvergenceRequest,
    PublishConvergenceResult,
)
from car_listing_shard.publish_convergence.service import (
    PublishConvergenceService,
    PublishRetryCoordinatorService,
)

__all__ = [
    "ConvergenceDecision",
    "DECISION_ALREADY_CONVERGED",
    "DECISION_CREATE_ORIGINAL",
    "DECISION_MINT_RETRY",
    "DECISION_REUSE_ORIGINAL",
    "DECISION_REUSE_REGISTERED",
    "PublishConvergenceRequest",
    "PublishConvergenceResult",
    "PublishConvergenceService",
    "PublishRetryCoordinatorService",
]

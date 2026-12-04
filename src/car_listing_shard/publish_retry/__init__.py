"""Compatibility alias package for :mod:`car_listing_shard.publish_convergence`.

The canonical implementation lives in ``publish_convergence`` (M8); this package re-exports the
same public surface under the retry-oriented name used by the operational vocabulary.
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

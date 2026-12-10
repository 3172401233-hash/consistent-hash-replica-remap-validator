"""Deterministic consistent-hash ring generation and replica remap validator.

The package is an offline, standard-library-only reference model for safe
hash-ring reconfiguration, token fencing, catch-up migration, idempotent
writes and monotonic route publication.
"""

from .model import (
    CONVERGENCE_LIMIT_MS,
    P99_LIMIT_RATIO,
    RING_SPACE,
    THROUGHPUT_FLOOR_RATIO,
    CapacityExceeded,
    FenceRejectedError,
    IdempotencyConflict,
    InvariantViolation,
    InvalidReconfigurationError,
    NodeState,
    PlanState,
    RangeNotReadyError,
    RangeNotServedError,
    ReadStatus,
    RingStatus,
    StaleRingError,
    TransferState,
    ValidatorConfig,
)
from .ring import RingSnapshot, TokenSpec, hash_key, overlay_transfers
from .storage import StorageNode
from .routing import CacheClient, RouteLayer, RouteView
from .coordinator import RingCoordinator

__version__ = "1.0.0"

__all__ = [
    "CONVERGENCE_LIMIT_MS",
    "P99_LIMIT_RATIO",
    "RING_SPACE",
    "THROUGHPUT_FLOOR_RATIO",
    "CapacityExceeded",
    "FenceRejectedError",
    "IdempotencyConflict",
    "InvariantViolation",
    "InvalidReconfigurationError",
    "NodeState",
    "PlanState",
    "RangeNotReadyError",
    "RangeNotServedError",
    "ReadStatus",
    "RingStatus",
    "StaleRingError",
    "TransferState",
    "ValidatorConfig",
    "RingSnapshot",
    "TokenSpec",
    "hash_key",
    "overlay_transfers",
    "StorageNode",
    "CacheClient",
    "RouteLayer",
    "RouteView",
    "RingCoordinator",
    "__version__",
]

"""Domain types, fixed resource bounds and protocol error hierarchy."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


RING_SPACE = 1 << 64
CONVERGENCE_LIMIT_MS = 5_000
THROUGHPUT_FLOOR_RATIO = 0.80
P99_LIMIT_RATIO = 1.15


class RingValidatorError(RuntimeError):
    """Base class for all validator protocol failures."""


class CapacityExceeded(RingValidatorError):
    """Raised when a count or tracked-byte hard limit is reached."""


class StaleRingError(RingValidatorError):
    """A request or publication references an expired ring generation."""


class FenceRejectedError(StaleRingError):
    """A storage node rejects a write because its fencing epoch is old."""


class RangeNotServedError(RingValidatorError):
    """The addressed node is not the current owner of the key hash range."""


class RangeNotReadyError(RingValidatorError):
    """The addressed replica has not caught up or activated the range."""


class InvalidReconfigurationError(RingValidatorError):
    """A reconfiguration transition or ring publication is illegal."""


class IdempotencyConflict(RingValidatorError):
    """The same write id is reused with a different payload."""


class InvariantViolation(RingValidatorError):
    """The observed safe-history invariants do not hold."""


class NodeState(str, Enum):
    JOINING = "joining"
    ACTIVE = "active"
    SUSPECT = "suspect"
    LEAVING = "leaving"
    REMOVED = "removed"
    REJOINING = "rejoining"


class RingStatus(str, Enum):
    DRAFT = "draft"
    MIGRATING = "migrating"
    READY = "ready"
    COMMITTED = "committed"
    SUPERSEDED = "superseded"
    ABORTED = "aborted"


class PlanState(str, Enum):
    MIGRATING = "migrating"
    READY = "ready"
    COMMITTED = "committed"
    ABORTED = "aborted"


class TransferState(str, Enum):
    PENDING = "pending"
    CATCHING_UP = "catching_up"
    READY = "ready"
    CUT_OVER = "cut_over"
    COMPLETED = "completed"
    ABORTED = "aborted"


class ReadStatus(str, Enum):
    OK = "ok"
    MISS = "miss"
    STALE_ROUTE = "stale_route"
    NOT_READY = "not_ready"
    FENCED = "fenced"


@dataclass(frozen=True)
class ValidatorConfig:
    """Hard caps and SLO thresholds for the deterministic validator.

    Every map that can grow with cluster activity receives one of these limits.
    The byte budget is enforced against recursively tracked control-plane
    objects, not merely against entry counts.
    """

    max_nodes: int = 32
    max_ring_snapshots: int = 16
    max_tokens_per_ring: int = 512
    max_plans: int = 32
    max_transfers: int = 512
    max_migration_records: int = 1024
    max_catchup_states: int = 1024
    max_route_views: int = 64
    max_keys_per_node: int = 8_192
    max_write_dedup_per_node: int = 16_384
    max_wal_records_per_node: int = 16_384
    max_known_keys: int = 16_384
    max_control_bytes: int = 32 * 1024 * 1024
    migration_batch_size: int = 128
    convergence_limit_ms: int = CONVERGENCE_LIMIT_MS
    throughput_floor_ratio: float = THROUGHPUT_FLOOR_RATIO
    p99_limit_ratio: float = P99_LIMIT_RATIO
    base_operation_us: float = 5_000.0
    benchmark_operations: int = 1_200
    benchmark_rounds: int = 3

    def __post_init__(self) -> None:
        positive_ints = {
            "max_nodes": self.max_nodes,
            "max_ring_snapshots": self.max_ring_snapshots,
            "max_tokens_per_ring": self.max_tokens_per_ring,
            "max_plans": self.max_plans,
            "max_transfers": self.max_transfers,
            "max_migration_records": self.max_migration_records,
            "max_catchup_states": self.max_catchup_states,
            "max_route_views": self.max_route_views,
            "max_keys_per_node": self.max_keys_per_node,
            "max_write_dedup_per_node": self.max_write_dedup_per_node,
            "max_wal_records_per_node": self.max_wal_records_per_node,
            "max_known_keys": self.max_known_keys,
            "max_control_bytes": self.max_control_bytes,
            "migration_batch_size": self.migration_batch_size,
            "convergence_limit_ms": self.convergence_limit_ms,
            "benchmark_operations": self.benchmark_operations,
            "benchmark_rounds": self.benchmark_rounds,
        }
        for name, value in positive_ints.items():
            if not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        if self.throughput_floor_ratio <= 0 or self.throughput_floor_ratio > 1:
            raise ValueError("throughput_floor_ratio must be in (0, 1]")
        if self.p99_limit_ratio < 1.0:
            raise ValueError("p99_limit_ratio must be >= 1")
        if self.base_operation_us <= 0:
            raise ValueError("base_operation_us must be positive")

    @classmethod
    def validator(cls) -> "ValidatorConfig":
        """Campaign profile with small but non-trivial fixed ceilings."""
        return cls(
            max_nodes=16,
            max_ring_snapshots=8,
            max_tokens_per_ring=128,
            max_plans=8,
            max_transfers=128,
            max_migration_records=256,
            max_catchup_states=256,
            max_route_views=16,
            max_keys_per_node=4_096,
            max_write_dedup_per_node=4_096,
            max_wal_records_per_node=4_096,
            max_known_keys=4_096,
            max_control_bytes=8 * 1024 * 1024,
            migration_batch_size=32,
            benchmark_operations=600,
            benchmark_rounds=2,
        )

    @classmethod
    def performance(cls) -> "ValidatorConfig":
        """Benchmark profile with enough headroom for repeated workloads."""
        return cls(
            max_nodes=16,
            max_ring_snapshots=4,
            max_tokens_per_ring=128,
            max_plans=4,
            max_transfers=128,
            max_migration_records=512,
            max_catchup_states=512,
            max_route_views=16,
            max_keys_per_node=1_024,
            max_write_dedup_per_node=8_192,
            max_wal_records_per_node=8_192,
            max_known_keys=2_048,
            max_control_bytes=32 * 1024 * 1024,
            migration_batch_size=128,
            base_operation_us=5_000.0,
            benchmark_operations=1_200,
            benchmark_rounds=3,
        )

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass(frozen=True)
class TokenSpec:
    token_id: str
    position: int
    owner: str

    def __post_init__(self) -> None:
        if not self.token_id or not self.owner:
            raise ValueError("token id and owner are required")
        if not isinstance(self.position, int) or not 0 <= self.position < RING_SPACE:
            raise ValueError("token position must be in [0, RING_SPACE)")


@dataclass(frozen=True)
class Arc:
    """A half-open integer hash interval owned by one token."""

    start: int
    end: int
    owner: str
    token_id: str

    def __post_init__(self) -> None:
        if not (0 <= self.start < self.end <= RING_SPACE):
            raise ValueError("arc must satisfy 0 <= start < end <= RING_SPACE")

    def contains(self, key_hash: int) -> bool:
        return self.start <= key_hash < self.end


@dataclass(frozen=True)
class RouteDecision:
    key: str
    key_hash: int
    token: TokenSpec
    arc: Arc
    generation: int
    fence_epoch: int

    @property
    def owner(self) -> str:
        return self.token.owner

    @property
    def range_start(self) -> int:
        return self.arc.start

    @property
    def range_end(self) -> int:
        return self.arc.end


@dataclass(frozen=True)
class WriteRequest:
    write_id: str
    key: str
    value: Any
    client_id: str
    ring_generation: int
    fence_epoch: int
    target_node: str
    key_hash: int
    range_start: int
    range_end: int
    created_at_ms: int
    attempt: int = 1


@dataclass(frozen=True)
class ReadRequest:
    read_id: str
    key: str
    key_hash: int
    ring_generation: int
    fence_epoch: int
    target_node: str
    created_at_ms: int
    min_version: Optional[int] = None


@dataclass(frozen=True)
class WriteRecord:
    write_id: str
    key: str
    value: Any
    key_version: int
    node_id: str
    ring_generation: int
    fence_epoch: int
    key_hash: int
    range_start: int
    range_end: int
    log_seq: int
    client_id: str
    created_at_ms: int
    committed_at_ms: int


@dataclass(frozen=True)
class WriteReceipt:
    write_id: str
    key: str
    version: int
    primary_id: str
    ring_generation: int
    fence_epoch: int
    log_seq: int
    committed_at_ms: int
    idempotent_replay: bool = False


@dataclass(frozen=True)
class StoredValue:
    value: Any
    version: int
    write_id: str
    ring_generation: int
    fence_epoch: int
    updated_at_ms: int


@dataclass(frozen=True)
class ReadResult:
    key: str
    found: bool
    value: Any = None
    version: int = 0
    owner: str = ""
    ring_generation: int = 0
    fence_epoch: int = 0
    status: ReadStatus = ReadStatus.OK
    message: str = ""


@dataclass
class MigrationRecord:
    migration_id: str
    plan_id: str
    transfer_index: int
    range_start: int
    range_end: int
    old_token_id: str
    new_token_id: str
    source_node: str
    target_node: str
    state: TransferState = TransferState.PENDING
    source_offset: int = 0
    barrier_offset: Optional[int] = None
    records_transferred: int = 0
    bytes_transferred: int = 0
    created_at_ms: int = 0
    updated_at_ms: int = 0
    completed_at_ms: Optional[int] = None
    last_error: str = ""


@dataclass
class CatchupState:
    transfer_id: str
    source_node: str
    target_node: str
    source_matching_seq: int = 0
    applied_source_seq: int = 0
    pending_records: int = 0
    last_sync_ms: int = 0
    state: TransferState = TransferState.PENDING


@dataclass
class Reconfiguration:
    plan_id: str
    from_generation: int
    to_generation: int
    from_fence_epoch: int
    to_fence_epoch: int
    reason: str
    event_at_ms: int
    created_at_ms: int
    state: PlanState = PlanState.MIGRATING
    transfer_ids: tuple[str, ...] = field(default_factory=tuple)
    barrier_ready_at_ms: Optional[int] = None
    committed_at_ms: Optional[int] = None
    converged_at_ms: Optional[int] = None

    @property
    def convergence_elapsed_ms(self) -> Optional[int]:
        if self.converged_at_ms is None:
            return None
        return max(0, self.converged_at_ms - self.event_at_ms)


@dataclass(frozen=True)
class CutoverReceipt:
    plan_id: str
    generation: int
    fence_epoch: int
    committed_at_ms: int
    transfer_count: int
    convergence_limit_ms: int

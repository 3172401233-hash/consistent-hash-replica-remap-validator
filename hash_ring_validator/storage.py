"""Storage replica with fencing, idempotent commit log and replay gate."""

from __future__ import annotations

from typing import Any, Optional

from .bounded import BoundedMap, MemoryLedger, deep_size
from .model import (
    CapacityExceeded,
    NodeState,
    ReadRequest,
    ReadResult,
    ReadStatus,
    StoredValue,
    ValidatorConfig,
    WriteRecord,
    WriteReceipt,
    WriteRequest,
    IdempotencyConflict,
    RangeNotReadyError,
    RangeNotServedError,
    StaleRingError,
)
from .ring import RingSnapshot, hash_key


class StorageNode:
    """A modeled cache storage replica.

    The node keeps a bounded key-value state, an idempotency table and a
    sequence-addressed WAL.  It never accepts a generation/fence older than
    its observed committed ring and never serves a range it does not own.
    """

    def __init__(
        self,
        node_id: str,
        config: ValidatorConfig,
        ledger: Optional[MemoryLedger] = None,
        state: NodeState = NodeState.ACTIVE,
    ) -> None:
        self.node_id = node_id
        self.config = config
        self.ledger = ledger
        self.state = state
        self.incarnation = 1
        self.last_heartbeat_ms = 0
        self.observed_ring: Optional[RingSnapshot] = None
        self.fence_epoch = 0
        self.log_seq = 0
        self.values = BoundedMap(config.max_keys_per_node, ledger, f"values:{node_id}")
        self.dedup = BoundedMap(
            config.max_write_dedup_per_node, ledger, f"dedup:{node_id}"
        )
        self.wal = BoundedMap(
            config.max_wal_records_per_node, ledger, f"wal:{node_id}"
        )
        self.counters: dict[str, int] = {
            "writes_committed": 0,
            "idempotent_replays": 0,
            "replicated_applied": 0,
            "replicated_duplicates": 0,
            "stale_requests_rejected": 0,
            "owner_mismatches_rejected": 0,
            "stale_ring_updates_rejected": 0,
            "reads_served": 0,
            "reads_rejected": 0,
        }

    @property
    def memory_bytes(self) -> int:
        return self.values.tracked_bytes + self.dedup.tracked_bytes + self.wal.tracked_bytes

    def heartbeat(self, now_ms: int) -> None:
        self.last_heartbeat_ms = now_ms
        if self.state in (NodeState.JOINING, NodeState.REJOINING, NodeState.SUSPECT):
            self.state = NodeState.ACTIVE

    def rejoin(self, now_ms: int) -> None:
        self.incarnation += 1
        self.state = NodeState.REJOINING
        self.last_heartbeat_ms = now_ms

    def mark_removed(self) -> None:
        self.state = NodeState.REMOVED

    def observe_ring(self, ring: RingSnapshot, now_ms: int = 0) -> bool:
        """Install a committed ring; older generations are never accepted."""
        if self.observed_ring is not None and ring.generation < self.observed_ring.generation:
            self.counters["stale_ring_updates_rejected"] += 1
            raise StaleRingError(
                f"node {self.node_id} refuses ring generation {ring.generation} "
                f"after {self.observed_ring.generation}"
            )
        changed = self.observed_ring is None or ring.generation != self.observed_ring.generation
        self.observed_ring = ring
        self.fence_epoch = max(self.fence_epoch, ring.fence_epoch)
        self.last_heartbeat_ms = max(self.last_heartbeat_ms, now_ms)
        return changed

    def _validate_request_route(
        self,
        key: str,
        key_hash: int,
        ring_generation: int,
        fence_epoch: int,
        kind: str,
    ) -> RingSnapshot:
        if self.state != NodeState.ACTIVE:
            self.counters["reads_rejected" if kind == "read" else "stale_requests_rejected"] += 1
            raise RangeNotReadyError(
                f"node {self.node_id} state is {self.state.value}; not serving {kind}"
            )
        ring = self.observed_ring
        if ring is None:
            self.counters["reads_rejected" if kind == "read" else "stale_requests_rejected"] += 1
            raise RangeNotReadyError(f"node {self.node_id} has no committed ring")
        if hash_key(key) != key_hash:
            raise ValueError(f"key hash mismatch for {key!r}")
        if ring_generation != ring.generation or fence_epoch != ring.fence_epoch:
            self.counters["reads_rejected" if kind == "read" else "stale_requests_rejected"] += 1
            raise StaleRingError(
                f"node {self.node_id} rejects {kind} with ring "
                f"gen={ring_generation}/fence={fence_epoch}; current is "
                f"gen={ring.generation}/fence={ring.fence_epoch}"
            )
        decision = ring.route_hash(key_hash, key=key)
        if decision.owner != self.node_id:
            self.counters["reads_rejected" if kind == "read" else "owner_mismatches_rejected"] += 1
            raise RangeNotServedError(
                f"key {key!r} hash {key_hash} belongs to {decision.owner} in ring "
                f"generation {ring.generation}, not {self.node_id}"
            )
        return ring

    def commit_write(self, request: WriteRequest, now_ms: int) -> WriteReceipt:
        self._validate_request_route(
            request.key,
            request.key_hash,
            request.ring_generation,
            request.fence_epoch,
            "write",
        )

        existing_dedup = self.dedup.get(request.write_id)
        if existing_dedup is not None:
            assert isinstance(existing_dedup, WriteRecord)
            if existing_dedup.key != request.key or existing_dedup.value != request.value:
                raise IdempotencyConflict(
                    f"write_id {request.write_id!r} was already used for a different payload"
                )
            self.counters["idempotent_replays"] += 1
            return WriteReceipt(
                write_id=existing_dedup.write_id,
                key=existing_dedup.key,
                version=existing_dedup.key_version,
                primary_id=self.node_id,
                ring_generation=existing_dedup.ring_generation,
                fence_epoch=existing_dedup.fence_epoch,
                log_seq=existing_dedup.log_seq,
                committed_at_ms=existing_dedup.committed_at_ms,
                idempotent_replay=True,
            )

        current = self.values.get(request.key)
        key_version = (current.version + 1) if current is not None else 1
        record = WriteRecord(
            write_id=request.write_id,
            key=request.key,
            value=request.value,
            key_version=key_version,
            node_id=self.node_id,
            ring_generation=request.ring_generation,
            fence_epoch=request.fence_epoch,
            key_hash=request.key_hash,
            range_start=request.range_start,
            range_end=request.range_end,
            log_seq=self.log_seq + 1,
            client_id=request.client_id,
            created_at_ms=request.created_at_ms,
            committed_at_ms=now_ms,
        )
        stored = StoredValue(
            value=record.value,
            version=record.key_version,
            write_id=record.write_id,
            ring_generation=record.ring_generation,
            fence_epoch=record.fence_epoch,
            updated_at_ms=now_ms,
        )
        record_size = deep_size(record)
        stored_size = deep_size(stored)
        wal_cost = deep_size(record.log_seq) + record_size
        dedup_cost = deep_size(record.write_id) + record_size
        values_cost = deep_size(request.key) + stored_size
        if len(self.wal) >= self.config.max_wal_records_per_node:
            raise CapacityExceeded(
                f"WAL limit reached for {self.node_id}: {self.config.max_wal_records_per_node}"
            )
        if len(self.dedup) >= self.config.max_write_dedup_per_node:
            raise CapacityExceeded(
                f"dedup limit reached for {self.node_id}: "
                f"{self.config.max_write_dedup_per_node}"
            )
        if request.key not in self.values and len(self.values) >= self.config.max_keys_per_node:
            raise CapacityExceeded(
                f"key limit reached for {self.node_id}: {self.config.max_keys_per_node}"
            )
        old_value_cost = self.values._costs.get(request.key, 0) if request.key in self.values else 0
        ledger_delta = wal_cost + dedup_cost + (values_cost - old_value_cost)
        if self.ledger is not None and self.ledger.used_bytes + ledger_delta > self.ledger.limit_bytes:
            raise CapacityExceeded(
                f"memory budget would be exceeded for {self.node_id}: "
                f"{self.ledger.used_bytes + ledger_delta} > {self.ledger.limit_bytes}"
            )

        self.log_seq += 1
        self.wal.put(record.log_seq, record, cost=wal_cost)
        self.dedup.put(record.write_id, record, cost=dedup_cost)
        self.values.put(request.key, stored, cost=values_cost)
        self.counters["writes_committed"] += 1
        return WriteReceipt(
            write_id=record.write_id,
            key=record.key,
            version=record.key_version,
            primary_id=self.node_id,
            ring_generation=record.ring_generation,
            fence_epoch=record.fence_epoch,
            log_seq=record.log_seq,
            committed_at_ms=now_ms,
        )

    def apply_replicated(self, record: WriteRecord) -> bool:
        """Apply a source WAL record during catch-up. Idempotent by write id."""
        if self.dedup.get(record.write_id) is not None:
            self.counters["replicated_duplicates"] += 1
            return False

        current = self.values.get(record.key)
        if current is not None and record.key_version <= current.version:
            self.dedup.put(record.write_id, record)
            self.counters["replicated_duplicates"] += 1
            return False

        self.dedup.put(record.write_id, record)
        self.values.put(
            record.key,
            StoredValue(
                value=record.value,
                version=record.key_version,
                write_id=record.write_id,
                ring_generation=record.ring_generation,
                fence_epoch=record.fence_epoch,
                updated_at_ms=record.committed_at_ms,
            ),
        )
        self.wal.put(record.log_seq, record)
        self.log_seq = max(self.log_seq, record.log_seq)
        self.counters["replicated_applied"] += 1
        return True

    def serve_read(self, request: ReadRequest) -> ReadResult:
        self._validate_request_route(
            request.key,
            request.key_hash,
            request.ring_generation,
            request.fence_epoch,
            "read",
        )
        stored = self.values.get(request.key)
        if stored is None:
            self.counters["reads_served"] += 1
            return ReadResult(
                key=request.key,
                found=False,
                value=None,
                version=0,
                owner=self.node_id,
                ring_generation=request.ring_generation,
                fence_epoch=request.fence_epoch,
                status=ReadStatus.MISS,
            )
        if request.min_version is not None and stored.version < request.min_version:
            self.counters["reads_rejected"] += 1
            raise RangeNotReadyError(
                f"node {self.node_id} has version {stored.version} < required {request.min_version}"
            )
        self.counters["reads_served"] += 1
        return ReadResult(
            key=request.key,
            found=True,
            value=stored.value,
            version=stored.version,
            owner=self.node_id,
            ring_generation=self.observed_ring.generation if self.observed_ring else request.ring_generation,
            fence_epoch=stored.fence_epoch,
            status=ReadStatus.OK,
        )

    def read_local(self, key: str) -> Optional[StoredValue]:
        return self.values.get(key)

    def has_write(self, write_id: str) -> bool:
        return write_id in self.dedup

    def wal_records_for_range(self, range_start: int, range_end: int) -> list[WriteRecord]:
        records = [
            record
            for record in self.wal.values()
            if isinstance(record, WriteRecord)
            and range_start <= record.key_hash < range_end
        ]
        return sorted(records, key=lambda record: record.log_seq)

    def tracked_size(self) -> int:
        return deep_size(self)

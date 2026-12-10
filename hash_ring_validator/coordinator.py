"""Monotonic ring authority and staged replica-remap coordinator."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .bounded import BoundedMap, MemoryLedger, deep_size
from .model import (
    CutoverReceipt,
    CatchupState,
    InvariantViolation,
    InvalidReconfigurationError,
    MigrationRecord,
    NodeState,
    PlanState,
    RangeNotServedError,
    ReadRequest,
    ReadResult,
    Reconfiguration,
    RingStatus,
    StaleRingError,
    TransferState,
    ValidatorConfig,
    WriteRequest,
)
from .ring import RingSnapshot, TokenSpec, overlay_transfers
from .storage import StorageNode


@dataclass
class InvariantReport:
    ok: bool
    violations: list[str] = field(default_factory=list)
    checked_rings: int = 0
    checked_plans: int = 0
    checked_transfers: int = 0
    memory_bytes: int = 0
    memory_limit_bytes: int = 0
    current_generation: int = 0
    current_fence_epoch: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "violations": self.violations,
            "checked_rings": self.checked_rings,
            "checked_plans": self.checked_plans,
            "checked_transfers": self.checked_transfers,
            "memory_bytes": self.memory_bytes,
            "memory_limit_bytes": self.memory_limit_bytes,
            "current_generation": self.current_generation,
            "current_fence_epoch": self.current_fence_epoch,
        }


class RingHistory:
    """Bounded generation history; eviction never removes the current ring."""

    def __init__(self, config: ValidatorConfig, ledger: MemoryLedger) -> None:
        self.config = config
        self.ledger = ledger
        self._rings = BoundedMap(config.max_ring_snapshots, ledger, "ring-snapshots")

    def add(self, ring: RingSnapshot) -> None:
        if ring.generation in self._rings:
            raise InvalidReconfigurationError(
                f"ring generation {ring.generation} already exists"
            )
        if len(self._rings) >= self.config.max_ring_snapshots:
            oldest_generation = min(int(key) for key in self._rings.keys())
            self._rings.pop(str(oldest_generation))
        self._rings.put(str(ring.generation), ring)

    def get(self, generation: int) -> Optional[RingSnapshot]:
        return self._rings.get(str(generation))

    def __contains__(self, generation: int) -> bool:
        return str(generation) in self._rings

    def __len__(self) -> int:
        return len(self._rings)

    def generations(self) -> list[int]:
        return sorted(int(key) for key in self._rings.keys())

    def values(self) -> list[RingSnapshot]:
        return [self._rings[key] for key in self._rings.keys()]

    @property
    def tracked_bytes(self) -> int:
        return self._rings.tracked_bytes


class RingCoordinator:
    """Authority for one monotonic committable routing generation per key."""

    def __init__(
        self,
        config: Optional[ValidatorConfig] = None,
        ledger: Optional[MemoryLedger] = None,
    ) -> None:
        self.config = config or ValidatorConfig.validator()
        self.ledger = ledger or MemoryLedger(self.config.max_control_bytes)
        self.rings = RingHistory(self.config, self.ledger)
        self.nodes = BoundedMap(self.config.max_nodes, self.ledger, "storage-nodes")
        self.plans = BoundedMap(self.config.max_plans, self.ledger, "reconfigurations")
        self.transfers = BoundedMap(
            self.config.max_migration_records, self.ledger, "migration-records"
        )
        self.catchups = BoundedMap(
            self.config.max_catchup_states, self.ledger, "catch-up-states"
        )
        self.current: Optional[RingSnapshot] = None
        self.active_plan_id: Optional[str] = None
        self.plan_counter = 0
        self.metrics: dict[str, int] = {
            "plans_proposed": 0,
            "cutovers_committed": 0,
            "expired_ring_publications_rejected": 0,
            "route_views_updated": 0,
            "migration_records_transferred": 0,
        }

    @property
    def memory_usage_bytes(self) -> int:
        return self.ledger.used_bytes

    def add_node(
        self,
        node_id: str,
        now_ms: int = 0,
        state: NodeState = NodeState.ACTIVE,
    ) -> StorageNode:
        if node_id in self.nodes:
            node = self.nodes[node_id]
            node.last_heartbeat_ms = now_ms
            return node
        if len(self.nodes) >= self.config.max_nodes:
            from .model import CapacityExceeded

            raise CapacityExceeded(f"node limit reached: {self.config.max_nodes}")
        node = StorageNode(node_id, self.config, self.ledger, state=state)
        node.last_heartbeat_ms = now_ms
        self.nodes.put(node_id, node)
        return node

    def initialize_cluster(
        self,
        member_ids: list[str] | tuple[str, ...],
        now_ms: int = 0,
        virtual_nodes: int = 24,
        reason: str = "initial-membership",
    ) -> RingSnapshot:
        if self.current is not None:
            raise InvalidReconfigurationError("cluster is already initialized")
        for node_id in member_ids:
            self.add_node(node_id, now_ms)
        ring = RingSnapshot.from_members(
            generation=1,
            fence_epoch=1,
            created_at_ms=now_ms,
            reason=reason,
            members=member_ids,
            virtual_nodes=virtual_nodes,
            status=RingStatus.COMMITTED,
            published_at_ms=now_ms,
        )
        self.rings.add(ring)
        self.current = ring
        for node in self.nodes.values():
            node.observe_ring(ring, now_ms)
        return ring

    def initialize_with_tokens(
        self,
        tokens: tuple[TokenSpec, ...] | list[TokenSpec],
        now_ms: int = 0,
        reason: str = "explicit-initial-ring",
    ) -> RingSnapshot:
        if self.current is not None:
            raise InvalidReconfigurationError("cluster is already initialized")
        for token in tokens:
            self.add_node(token.owner, now_ms)
        ring = RingSnapshot(
            generation=1,
            fence_epoch=1,
            created_at_ms=now_ms,
            reason=reason,
            tokens=tuple(tokens),
            status=RingStatus.COMMITTED,
            published_at_ms=now_ms,
        )
        self.rings.add(ring)
        self.current = ring
        for node in self.nodes.values():
            node.observe_ring(ring, now_ms)
        return ring

    def _ensure_no_active_plan(self) -> None:
        if self.active_plan_id is not None:
            plan = self.plans.get(self.active_plan_id)
            if plan is not None and plan.state in (PlanState.MIGRATING, PlanState.READY):
                raise InvalidReconfigurationError(
                    f"plan {self.active_plan_id} is still {plan.state.value}"
                )
            self.active_plan_id = None

    def _create_plan(
        self,
        candidate: RingSnapshot,
        reason: str,
        event_at_ms: int,
    ) -> tuple[Any, list[Any]]:
        if self.current is None:
            raise InvalidReconfigurationError("cluster has no current ring")
        self._ensure_no_active_plan()
        if candidate.generation != self.current.generation + 1:
            raise InvalidReconfigurationError(
                f"candidate generation {candidate.generation} must be current+1 "
                f"({self.current.generation + 1})"
            )
        if candidate.fence_epoch != self.current.fence_epoch + 1:
            raise InvalidReconfigurationError("candidate fence epoch must be current+1")
        if len(candidate.tokens) > self.config.max_tokens_per_ring:
            from .model import CapacityExceeded

            raise CapacityExceeded(
                f"token count {len(candidate.tokens)} exceeds "
                f"{self.config.max_tokens_per_ring}"
            )

        self.plan_counter += 1
        plan_id = f"plan-gen{candidate.generation}-{self.plan_counter:04d}"
        plan = Reconfiguration(
            plan_id=plan_id,
            from_generation=self.current.generation,
            to_generation=candidate.generation,
            from_fence_epoch=self.current.fence_epoch,
            to_fence_epoch=candidate.fence_epoch,
            reason=reason,
            event_at_ms=event_at_ms,
            created_at_ms=event_at_ms,
        )
        self.plans.put(plan_id, plan)
        self.rings.add(candidate)

        specs = overlay_transfers(self.current, candidate)
        transfer_ids: list[str] = []
        for index, spec in enumerate(specs):
            migration_id = f"{plan_id}:transfer-{index:03d}"
            if spec.source_node not in self.nodes:
                self.add_node(spec.source_node, event_at_ms)
            if spec.target_node not in self.nodes:
                self.add_node(spec.target_node, event_at_ms)
            migration = MigrationRecord(
                migration_id=migration_id,
                plan_id=plan_id,
                transfer_index=index,
                range_start=spec.range_start,
                range_end=spec.range_end,
                old_token_id=spec.old_token_id,
                new_token_id=spec.new_token_id,
                source_node=spec.source_node,
                target_node=spec.target_node,
                created_at_ms=event_at_ms,
                updated_at_ms=event_at_ms,
            )
            catchup = CatchupState(
                transfer_id=migration_id,
                source_node=spec.source_node,
                target_node=spec.target_node,
                last_sync_ms=event_at_ms,
            )
            self.transfers.put(migration_id, migration)
            self.catchups.put(migration_id, catchup)
            transfer_ids.append(migration_id)

        plan.transfer_ids = tuple(transfer_ids)
        self.active_plan_id = plan_id
        self.metrics["plans_proposed"] += 1
        return plan, specs

    def propose_membership(
        self,
        member_ids: list[str] | tuple[str, ...],
        now_ms: int,
        reason: str = "membership-change",
        virtual_nodes: int = 24,
    ) -> tuple[Any, RingSnapshot, list[Any]]:
        members = tuple(sorted(set(member_ids)))
        if not members:
            raise InvalidReconfigurationError("membership must contain at least one node")
        for node_id in members:
            node = self.add_node(node_id, now_ms)
            if node.state in (NodeState.REMOVED, NodeState.LEAVING, NodeState.SUSPECT, NodeState.JOINING):
                node.rejoin(now_ms)
                node.heartbeat(now_ms)
        candidate = RingSnapshot.from_members(
            generation=(self.current.generation + 1 if self.current else 1),
            fence_epoch=(self.current.fence_epoch + 1 if self.current else 1),
            created_at_ms=now_ms,
            reason=reason,
            members=members,
            virtual_nodes=virtual_nodes,
            status=RingStatus.DRAFT,
        )
        plan, specs = self._create_plan(candidate, reason, now_ms)
        return plan, candidate, specs

    def propose_rollback(
        self,
        old_generation: int,
        now_ms: int,
        reason: Optional[str] = None,
    ) -> tuple[Any, RingSnapshot, list[Any]]:
        old_ring = self.rings.get(old_generation)
        if old_ring is None:
            raise InvalidReconfigurationError(
                f"old ring generation {old_generation} is not retained in bounded history"
            )
        if self.current is not None and old_generation == self.current.generation:
            raise InvalidReconfigurationError("cannot roll back to the current generation")
        for token in old_ring.tokens:
            node = self.add_node(token.owner, now_ms)
            if node.state in (NodeState.REMOVED, NodeState.LEAVING, NodeState.SUSPECT):
                node.rejoin(now_ms)
                node.heartbeat(now_ms)
        candidate = RingSnapshot(
            generation=self.current.generation + 1,
            fence_epoch=self.current.fence_epoch + 1,
            created_at_ms=now_ms,
            reason=reason or f"safe-rollback-to-generation-{old_generation}",
            tokens=old_ring.tokens,
            status=RingStatus.DRAFT,
            based_on=old_generation,
        )
        plan, specs = self._create_plan(
            candidate, reason or f"rollback-to-{old_generation}", now_ms
        )
        return plan, candidate, specs

    def publish_external_ring(self, ring: RingSnapshot, now_ms: int) -> None:
        """Attempt to publish an externally supplied ring as latest.

        This is the guard used by route layers.  Expired generations are
        rejected; a newer topology still has to pass staged migration/cutover.
        """
        if self.current is not None and ring.generation <= self.current.generation:
            self.metrics["expired_ring_publications_rejected"] += 1
            raise StaleRingError(
                f"refuse to publish expired ring generation {ring.generation} "
                f"as latest; current committable generation is {self.current.generation}"
            )
        raise InvalidReconfigurationError(
            "external ring cannot become committable without a staged reconfiguration"
        )

    def publish_to_view(self, view: Any, now_ms: int) -> bool:
        if self.current is None:
            raise InvalidReconfigurationError("no current ring to publish")
        changed = view.update(self.current, now_ms)
        if changed:
            self.metrics["route_views_updated"] += 1
        return changed

    def converge_views(self, views: list[Any] | tuple[Any, ...], now_ms: int,
                       plan_id: Optional[str] = None) -> int:
        updated = 0
        for view in views:
            if self.publish_to_view(view, now_ms):
                updated += 1
        if plan_id is not None:
            plan = self.plans.get(plan_id)
            if plan is not None:
                plan.converged_at_ms = now_ms
        return updated

    def _get_plan(self, plan_id: str) -> Any:
        plan = self.plans.get(plan_id)
        if plan is None:
            raise InvalidReconfigurationError(f"unknown plan {plan_id}")
        return plan

    def _transfer(self, transfer_id: str) -> Any:
        transfer = self.transfers.get(transfer_id)
        if transfer is None:
            raise InvalidReconfigurationError(f"unknown migration {transfer_id}")
        return transfer

    def catch_up(self, plan_id: str, now_ms: int, batch_size: Optional[int] = None) -> dict[str, Any]:
        plan = self._get_plan(plan_id)
        if plan.state == PlanState.COMMITTED:
            return {"plan_id": plan_id, "transferred": 0, "pending": 0, "committed": True}
        if plan.state != PlanState.MIGRATING:
            raise InvalidReconfigurationError(
                f"plan {plan_id} is in state {plan.state.value}; catch-up is closed"
            )
        size = batch_size or self.config.migration_batch_size
        total_transferred = 0
        total_pending = 0
        for transfer_id in plan.transfer_ids:
            transfer = self._transfer(transfer_id)
            catchup = self.catchups[transfer_id]
            source = self.nodes[transfer.source_node]
            target = self.nodes[transfer.target_node]
            matching = source.wal_records_for_range(transfer.range_start, transfer.range_end)
            pending_records = [
                record for record in matching if record.log_seq > transfer.source_offset
            ]
            batch = pending_records[:size]
            for record in batch:
                target.apply_replicated(record)
                transfer.source_offset = record.log_seq
                catchup.applied_source_seq = record.log_seq
                transfer.records_transferred += 1
                transfer.bytes_transferred += deep_size(record)
                total_transferred += 1
                self.metrics["migration_records_transferred"] += 1
            remaining = [
                record for record in matching if record.log_seq > transfer.source_offset
            ]
            catchup.source_matching_seq = matching[-1].log_seq if matching else transfer.source_offset
            catchup.pending_records = len(remaining)
            catchup.last_sync_ms = now_ms
            catchup.state = transfer.state
            transfer.updated_at_ms = now_ms
            if batch and transfer.state == TransferState.PENDING:
                transfer.state = TransferState.CATCHING_UP
            if not remaining and transfer.state == TransferState.CATCHING_UP:
                catchup.state = TransferState.READY
            total_pending += len(remaining)
        return {
            "plan_id": plan_id,
            "transferred": total_transferred,
            "pending": total_pending,
            "committed": False,
        }

    def _sync_transfer_to_barrier(self, transfer: Any, barrier_offset: int, now_ms: int) -> None:
        source = self.nodes[transfer.source_node]
        target = self.nodes[transfer.target_node]
        matching = source.wal_records_for_range(transfer.range_start, transfer.range_end)
        for record in matching:
            if record.log_seq <= transfer.source_offset:
                continue
            if record.log_seq > barrier_offset:
                break
            target.apply_replicated(record)
            transfer.source_offset = record.log_seq
            transfer.records_transferred += 1
            transfer.bytes_transferred += deep_size(record)
            self.metrics["migration_records_transferred"] += 1
        catchup = self.catchups[transfer.migration_id]
        catchup.applied_source_seq = transfer.source_offset
        catchup.pending_records = 0
        catchup.last_sync_ms = now_ms

    def prepare_cutover(self, plan_id: str, now_ms: int) -> Any:
        plan = self._get_plan(plan_id)
        if plan.state != PlanState.MIGRATING:
            raise InvalidReconfigurationError(
                f"plan {plan_id} cannot prepare from state {plan.state.value}"
            )
        for transfer_id in plan.transfer_ids:
            transfer = self._transfer(transfer_id)
            source = self.nodes[transfer.source_node]
            target = self.nodes[transfer.target_node]
            matching = source.wal_records_for_range(transfer.range_start, transfer.range_end)
            barrier = matching[-1].log_seq if matching else transfer.source_offset
            transfer.barrier_offset = barrier
            self._sync_transfer_to_barrier(transfer, barrier, now_ms)
            for record in matching:
                if record.log_seq <= barrier and not target.has_write(record.write_id):
                    raise InvariantViolation(
                        f"target {target.node_id} missing migrated write {record.write_id}"
                    )
            transfer.state = TransferState.READY
            transfer.updated_at_ms = now_ms
            catchup = self.catchups[transfer_id]
            catchup.state = TransferState.READY
            catchup.pending_records = 0
        plan.state = PlanState.READY
        plan.barrier_ready_at_ms = now_ms
        return plan

    def commit_cutover(self, plan_id: str, now_ms: int) -> CutoverReceipt:
        plan = self._get_plan(plan_id)
        if plan.state != PlanState.READY:
            raise InvalidReconfigurationError(
                f"plan {plan_id} cannot commit from state {plan.state.value}"
            )
        candidate = self.rings.get(plan.to_generation)
        if candidate is None:
            raise InvalidReconfigurationError(f"candidate ring {plan.to_generation} missing")
        if self.current is None or self.current.generation != plan.from_generation:
            raise InvalidReconfigurationError(
                "current ring changed before cutover; abort and recreate plan"
            )

        candidate.status = RingStatus.COMMITTED
        candidate.published_at_ms = now_ms
        for ring in self.rings.values():
            if ring.generation < candidate.generation and ring.status == RingStatus.DRAFT:
                ring.status = RingStatus.SUPERSEDED

        # Synchronous configuration/fence installation is the linearization
        # point in the offline model.  Every storage replica now validates
        # against the same committed generation and fencing epoch.
        for node in self.nodes.values():
            node.observe_ring(candidate, now_ms)

        self.current = candidate
        self.active_plan_id = None
        plan.state = PlanState.COMMITTED
        plan.committed_at_ms = now_ms

        candidate_owners = set(candidate.owners)
        for transfer_id in plan.transfer_ids:
            transfer = self._transfer(transfer_id)
            transfer.state = TransferState.COMPLETED
            transfer.completed_at_ms = now_ms
            transfer.updated_at_ms = now_ms
            self.catchups[transfer_id].state = TransferState.COMPLETED

        for node in self.nodes.values():
            if node.node_id not in candidate_owners and node.state == NodeState.ACTIVE:
                node.mark_removed()

        self.metrics["cutovers_committed"] += 1
        report = self.check_invariants()
        if not report.ok:
            raise InvariantViolation("; ".join(report.violations))
        return CutoverReceipt(
            plan_id=plan_id,
            generation=candidate.generation,
            fence_epoch=candidate.fence_epoch,
            committed_at_ms=now_ms,
            transfer_count=len(plan.transfer_ids),
            convergence_limit_ms=self.config.convergence_limit_ms,
        )

    def submit_write(self, request: WriteRequest, now_ms: int) -> Any:
        node = self.nodes.get(request.target_node)
        if node is None:
            raise RangeNotServedError(f"unknown target node {request.target_node}")
        return node.commit_write(request, now_ms)

    def read(self, request: ReadRequest, now_ms: int) -> ReadResult:
        node = self.nodes.get(request.target_node)
        if node is None:
            raise RangeNotServedError(f"unknown target node {request.target_node}")
        return node.serve_read(request)

    def check_invariants(self) -> InvariantReport:
        violations: list[str] = []
        if self.current is None:
            violations.append("no current ring")
            return InvariantReport(False, violations, memory_bytes=self.memory_usage_bytes)
        if self.current.status != RingStatus.COMMITTED:
            violations.append(f"current ring {self.current.generation} is not committed")
        generations = self.rings.generations()
        if generations != sorted(generations):
            violations.append("ring generations are not ordered")
        if self.current.generation != max(generations):
            violations.append("current ring is not the highest retained generation")

        for ring in self.rings.values():
            try:
                arcs = ring.arcs()
                covered = sum(arc.end - arc.start for arc in arcs)
                if covered != 1 << 64:
                    violations.append(f"ring {ring.generation} arcs cover {covered} hash values")
                for token in ring.tokens:
                    if token.owner not in self.nodes:
                        violations.append(
                            f"ring {ring.generation} token {token.token_id} owner missing"
                        )
            except Exception as exc:  # defensive invariant collection
                violations.append(f"ring {ring.generation} invalid: {exc}")

        checked_transfers = 0
        for plan in self.plans.values():
            if plan.state == PlanState.COMMITTED:
                if plan.converged_at_ms is not None and plan.convergence_elapsed_ms is not None:
                    if plan.convergence_elapsed_ms > self.config.convergence_limit_ms:
                        violations.append(
                            f"plan {plan.plan_id} convergence "
                            f"{plan.convergence_elapsed_ms}ms > {self.config.convergence_limit_ms}ms"
                        )
            for transfer_id in plan.transfer_ids:
                checked_transfers += 1
                transfer = self.transfers.get(transfer_id)
                if transfer is None:
                    violations.append(f"plan {plan.plan_id} missing transfer {transfer_id}")
                    continue
                if plan.state == PlanState.COMMITTED:
                    if transfer.state != TransferState.COMPLETED:
                        violations.append(f"committed plan has incomplete transfer {transfer_id}")
                    if transfer.barrier_offset is None:
                        violations.append(f"transfer {transfer_id} has no cutover barrier")
                    target = self.nodes.get(transfer.target_node)
                    source = self.nodes.get(transfer.source_node)
                    if target is None or source is None:
                        violations.append(f"transfer {transfer_id} references missing node")
                        continue
                    for record in source.wal_records_for_range(
                        transfer.range_start, transfer.range_end
                    ):
                        if transfer.barrier_offset is not None and record.log_seq <= transfer.barrier_offset:
                            if not target.has_write(record.write_id):
                                violations.append(
                                    f"barrier write {record.write_id} missing on {transfer.target_node}"
                                )

        if self.ledger.used_bytes > self.config.max_control_bytes:
            violations.append(
                f"tracked memory {self.ledger.used_bytes} > "
                f"limit {self.config.max_control_bytes}"
            )

        return InvariantReport(
            ok=not violations,
            violations=violations,
            checked_rings=len(self.rings),
            checked_plans=len(self.plans),
            checked_transfers=checked_transfers,
            memory_bytes=self.ledger.used_bytes,
            memory_limit_bytes=self.config.max_control_bytes,
            current_generation=self.current.generation,
            current_fence_epoch=self.current.fence_epoch,
        )

    def assert_invariants(self) -> InvariantReport:
        report = self.check_invariants()
        if not report.ok:
            raise InvariantViolation("; ".join(report.violations))
        return report

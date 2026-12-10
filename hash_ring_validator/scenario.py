"""Deterministic fault campaigns and interleaving matrix."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Optional

from .coordinator import RingCoordinator
from .model import (
    ReadRequest,
    StaleRingError,
    ValidatorConfig,
)
from .routing import CacheClient, RouteLayer, RouteView
from .ring import RingSnapshot, hash_key


@dataclass
class CampaignResult:
    seed: int
    passed: bool
    violations: list[str] = field(default_factory=list)
    convergence_ms: dict[str, int] = field(default_factory=dict)
    max_convergence_ms: int = 0
    stale_writes_rejected: int = 0
    stale_reads_blocked: int = 0
    expired_publications_rejected: int = 0
    idempotent_replays: int = 0
    retry_attempts: int = 0
    memory_high_water_bytes: int = 0
    memory_limit_bytes: int = 0
    plan_count: int = 0
    transfer_count: int = 0
    final_checks: list[dict[str, Any]] = field(default_factory=list)
    timeline: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self, include_timeline: bool = False) -> dict[str, Any]:
        data = dict(self.__dict__)
        if not include_timeline:
            data.pop("timeline", None)
        return data


def find_key_in_spec_range(old_ring: RingSnapshot, spec: Any, prefix: str) -> Optional[str]:
    for index in range(20_000):
        key = f"{prefix}-{index}"
        key_hash = hash_key(key)
        if spec.range_start <= key_hash < spec.range_end:
            decision = old_ring.route_hash(key_hash, key=key)
            if decision.owner == spec.source_node:
                return key
    return None


def _expect_routing_rejection(callback) -> Optional[str]:
    try:
        callback()
    except (StaleRingError,) as exc:
        return f"stale_ring:{type(exc).__name__}"
    except Exception as exc:  # routing/fence rejection family
        if type(exc).__name__ in {
            "RangeNotServedError",
            "RangeNotReadyError",
            "FenceRejectedError",
        }:
            return f"{type(exc).__name__}"
        raise
    return None


def run_safe_campaign(seed: int = 7) -> CampaignResult:
    """Run the complete remap/rejoin/rollback safety campaign."""
    rng = random.Random(seed)
    config = ValidatorConfig.validator()
    coordinator = RingCoordinator(config)
    result = CampaignResult(
        seed=seed,
        passed=False,
        memory_limit_bytes=config.max_control_bytes,
    )
    timeline = result.timeline

    def log(now_ms: int, event: str, **details: Any) -> None:
        timeline.append({"t_ms": now_ms, "event": event, **details})

    def sample_memory(now_ms: int, phase: str) -> None:
        result.memory_high_water_bytes = max(
            result.memory_high_water_bytes,
            coordinator.memory_usage_bytes,
            coordinator.ledger.high_water_bytes,
        )
        log(now_ms, "memory_sample", phase=phase, bytes=coordinator.memory_usage_bytes)

    initial_members = ["node-a", "node-b", "node-c"]
    initial_ring = coordinator.initialize_cluster(
        initial_members, now_ms=0, virtual_nodes=18, reason="initial-three-nodes"
    )
    client_view = RouteView("client-view", initial_ring)
    router_view = RouteView("router-view", initial_ring)
    client = CacheClient(f"client-{seed}", client_view)
    router = RouteLayer(f"router-{seed}", router_view)

    for index in range(6):
        client.write_once(
            coordinator,
            f"baseline-key-{index}",
            f"baseline-value-{index}",
            index * 10,
            write_id=f"seed{seed}-baseline-{index}",
        )
    sample_memory(60, "initial")

    # Phase 1: add node-d and move a contested interval to it.
    membership_t = 100 + rng.randint(0, 20)
    plan1, candidate1, specs1 = coordinator.propose_membership(
        ["node-a", "node-b", "node-c", "node-d"],
        now_ms=membership_t,
        reason="add-node-d",
        virtual_nodes=18,
    )
    log(membership_t, "membership_proposed", plan=plan1.plan_id, to_gen=candidate1.generation,
        transfers=len(specs1))
    spec1 = next((spec for spec in specs1 if spec.target_node == "node-d"), specs1[0])
    target_key = find_key_in_spec_range(initial_ring, spec1, f"phase1-{seed}")
    if target_key is None:
        raise RuntimeError("could not find a deterministic key in phase-1 transfer")
    log(membership_t + 5, "selected_transfer_key", key=target_key,
        source=spec1.source_node, target=spec1.target_node)

    client.write_once(
        coordinator, target_key, "gen1-before-migration", membership_t + 10,
        write_id=f"seed{seed}-phase1-0",
    )
    batch_size = rng.choice([1, 2, 4, config.migration_batch_size])
    catch1 = coordinator.catch_up(plan1.plan_id, membership_t + 80, batch_size=batch_size)
    log(membership_t + 80, "catchup", phase=1, **catch1)

    probe_hash = hash_key(target_key)
    stale_probe = ReadRequest(
        read_id=f"seed{seed}-stale-read-probe",
        key=target_key,
        key_hash=probe_hash,
        ring_generation=initial_ring.generation,
        fence_epoch=initial_ring.fence_epoch,
        target_node=spec1.target_node,
        created_at_ms=membership_t + 100,
    )
    rejection = _expect_routing_rejection(lambda: coordinator.read(stale_probe, membership_t + 100))
    if rejection is None:
        result.violations.append("unactivated target replica served a stale-range read")
    else:
        result.stale_reads_blocked += 1
        log(membership_t + 100, "unactivated_read_blocked", error=rejection,
            target=spec1.target_node)

    precut_write_ids: list[str] = []
    for write_index, value in enumerate(("gen1-during-1", "gen1-during-2"), start=1):
        write_id = f"seed{seed}-phase1-precut-{write_index}"
        precut_write_ids.append(write_id)
        client.write_once(
            coordinator, target_key, value, membership_t + 120 + write_index * 40,
            write_id=write_id,
        )
        coordinator.catch_up(
            plan1.plan_id, membership_t + 150 + write_index * 40,
            batch_size=batch_size,
        )

    prepare1_t = membership_t + 900
    coordinator.prepare_cutover(plan1.plan_id, prepare1_t)
    log(prepare1_t, "cutover_prepared", plan=plan1.plan_id)
    commit1_t = prepare1_t + 200
    receipt1 = coordinator.commit_cutover(plan1.plan_id, commit1_t)
    log(commit1_t, "cutover_committed", plan=plan1.plan_id,
        generation=receipt1.generation, fence=receipt1.fence_epoch)
    sample_memory(commit1_t, "phase1-commit")

    stale_write_request = client.build_write_request(
        target_key, "stale-after-phase1", commit1_t + 50,
        write_id=f"seed{seed}-stale-write-phase1",
    )
    rejection = _expect_routing_rejection(
        lambda: coordinator.submit_write(stale_write_request, commit1_t + 50)
    )
    if rejection is None:
        result.violations.append("stale-generation write was accepted after phase-1 cutover")
    else:
        result.stale_writes_rejected += 1
        log(commit1_t + 50, "stale_write_rejected", error=rejection,
            generation=stale_write_request.ring_generation)

    router_stale_request = router.build_write_request(
        target_key, "router-stale-after-phase1", commit1_t + 55,
        write_id=f"seed{seed}-router-stale-phase1",
    )
    rejection = _expect_routing_rejection(
        lambda: coordinator.submit_write(router_stale_request, commit1_t + 55)
    )
    if rejection is None:
        result.violations.append("stale router generation write was accepted")
    else:
        result.stale_writes_rejected += 1

    router_publish_t = commit1_t + 80
    coordinator.publish_to_view(router.view, router_publish_t)
    client_retry_t = commit1_t + 160
    retry_outcome = client.write_with_retry(
        coordinator, target_key, "post-phase1-cutover", client_retry_t,
    )
    result.retry_attempts += retry_outcome.attempts
    if not retry_outcome.receipt.idempotent_replay and retry_outcome.receipt.ring_generation != 2:
        result.violations.append("retried write did not commit on generation 2")
    log(client_retry_t, "client_retry_committed", attempts=retry_outcome.attempts,
        generation=retry_outcome.receipt.ring_generation,
        primary=retry_outcome.receipt.primary_id)

    replay_outcome = client.write_with_retry(
        coordinator,
        target_key,
        "gen1-during-2",
        client_retry_t + 10,
        write_id=precut_write_ids[-1],
    )
    result.idempotent_replays += int(replay_outcome.receipt.idempotent_replay)
    if not replay_outcome.receipt.idempotent_replay:
        result.violations.append("acknowledged pre-cut write replay was not deduplicated")

    read_outcome = client.read_with_retry(coordinator, target_key, client_retry_t + 20)
    if not read_outcome.result.found or read_outcome.result.value != "post-phase1-cutover":
        result.violations.append(
            f"final phase-1 read mismatch: {read_outcome.result.value!r}"
        )
    result.final_checks.append({
        "phase": 1, "key": target_key, "expected": "post-phase1-cutover",
        "actual": read_outcome.result.value, "version": read_outcome.result.version,
        "owner": read_outcome.result.owner,
    })

    converge1_t = commit1_t + 300
    coordinator.converge_views([client.view, router.view], converge1_t, plan1.plan_id)
    result.convergence_ms[plan1.plan_id] = (
        coordinator.plans[plan1.plan_id].convergence_elapsed_ms or 0
    )

    # Phase 2: remove node-c. Its token interval moves to the remaining nodes.
    remove_t = converge1_t + 200
    plan2, candidate2, specs2 = coordinator.propose_membership(
        ["node-a", "node-b", "node-d"],
        now_ms=remove_t,
        reason="remove-node-c",
        virtual_nodes=18,
    )
    log(remove_t, "membership_proposed", plan=plan2.plan_id, to_gen=candidate2.generation,
        transfers=len(specs2))
    spec2 = next((spec for spec in specs2 if spec.source_node == "node-c"), specs2[0])
    remove_key = find_key_in_spec_range(coordinator.rings.get(2), spec2, f"phase2-{seed}")
    if remove_key is None:
        raise RuntimeError("could not find phase-2 transfer key")
    client.write_once(
        coordinator, remove_key, "before-remove-c", remove_t + 20,
        write_id=f"seed{seed}-phase2-write",
    )
    coordinator.catch_up(plan2.plan_id, remove_t + 100, batch_size=batch_size)
    prepare2_t = remove_t + 500
    coordinator.prepare_cutover(plan2.plan_id, prepare2_t)
    commit2_t = prepare2_t + 200
    coordinator.commit_cutover(plan2.plan_id, commit2_t)
    converge2_t = commit2_t + 200
    coordinator.converge_views([client.view, router.view], converge2_t, plan2.plan_id)
    result.convergence_ms[plan2.plan_id] = (
        coordinator.plans[plan2.plan_id].convergence_elapsed_ms or 0
    )
    remove_read = client.read_with_retry(coordinator, remove_key, converge2_t + 20)
    if remove_read.result.value != "before-remove-c":
        result.violations.append("phase-2 migrated value mismatch")
    result.final_checks.append({
        "phase": 2, "key": remove_key, "expected": "before-remove-c",
        "actual": remove_read.result.value, "owner": remove_read.result.owner,
    })
    sample_memory(converge2_t, "phase2-commit")

    # Phase 3: node-c rejoins and a stale gen-1 ring is republished.
    faulty_publish_t = converge2_t + 400
    old_ring_gen1 = coordinator.rings.get(1)
    if old_ring_gen1 is None:
        raise RuntimeError("generation 1 ring was evicted too early")
    rejection = _expect_routing_rejection(
        lambda: coordinator.publish_external_ring(old_ring_gen1, faulty_publish_t)
    )
    if rejection is None:
        result.violations.append("expired generation-1 ring was published by authority")
    else:
        result.expired_publications_rejected += 1
        log(faulty_publish_t, "expired_ring_publication_rejected", error=rejection)
    try:
        client.view.update(old_ring_gen1, faulty_publish_t + 1)
    except StaleRingError:
        result.expired_publications_rejected += 1
        log(faulty_publish_t + 1, "client_view_rollback_rejected")
    else:
        result.violations.append("route view accepted generation rollback")

    rejoin_t = faulty_publish_t + 200
    plan3, candidate3, specs3 = coordinator.propose_membership(
        ["node-a", "node-b", "node-c", "node-d"],
        now_ms=rejoin_t,
        reason="rejoin-node-c-with-new-generation",
        virtual_nodes=18,
    )
    log(rejoin_t, "rejoin_proposed", plan=plan3.plan_id, to_gen=candidate3.generation,
        based_on=candidate3.based_on, transfers=len(specs3))
    spec3 = next((spec for spec in specs3 if spec.target_node == "node-c"), specs3[0])
    rejoin_key = find_key_in_spec_range(coordinator.rings.get(3), spec3, f"phase3-{seed}")
    if rejoin_key is None:
        raise RuntimeError("could not find phase-3 rejoin transfer key")
    client.write_once(
        coordinator, rejoin_key, "before-c-rejoin-cutover", rejoin_t + 20,
        write_id=f"seed{seed}-phase3-write",
    )
    coordinator.catch_up(plan3.plan_id, rejoin_t + 150, batch_size=batch_size)
    prepare3_t = rejoin_t + 500
    coordinator.prepare_cutover(plan3.plan_id, prepare3_t)
    commit3_t = prepare3_t + 200
    coordinator.commit_cutover(plan3.plan_id, commit3_t)
    converge3_t = commit3_t + 250
    coordinator.converge_views([client.view, router.view], converge3_t, plan3.plan_id)
    result.convergence_ms[plan3.plan_id] = (
        coordinator.plans[plan3.plan_id].convergence_elapsed_ms or 0
    )
    rejoin_read = client.read_with_retry(coordinator, rejoin_key, converge3_t + 20)
    if rejoin_read.result.value != "before-c-rejoin-cutover":
        result.violations.append("phase-3 rejoined replica read mismatch")
    if rejoin_read.result.owner != "node-c":
        result.violations.append(
            f"rejoined node-c is not owner for {rejoin_key}: {rejoin_read.result.owner}"
        )
    result.final_checks.append({
        "phase": 3, "key": rejoin_key, "expected": "before-c-rejoin-cutover",
        "actual": rejoin_read.result.value, "owner": rejoin_read.result.owner,
    })

    for expired_generation in (1, 3):
        expired_ring = coordinator.rings.get(expired_generation)
        if expired_ring is not None:
            rejection = _expect_routing_rejection(
                lambda ring=expired_ring: coordinator.publish_external_ring(
                    ring, converge3_t + 40
                )
            )
            if rejection is None:
                result.violations.append(f"expired ring gen{expired_generation} republished")
            else:
                result.expired_publications_rejected += 1

    # Phase 4: an explicit rollback to gen-1 topology must create gen-5.
    rollback_t = converge3_t + 400
    plan4, candidate4, specs4 = coordinator.propose_rollback(
        old_generation=1, now_ms=rollback_t
    )
    log(rollback_t, "safe_rollback_proposed", plan=plan4.plan_id,
        to_gen=candidate4.generation, based_on=candidate4.based_on,
        transfers=len(specs4))
    rollback_spec = next(
        (spec for spec in specs4 if spec.source_node == "node-d"), specs4[0]
    )
    rollback_key = find_key_in_spec_range(coordinator.rings.get(4), rollback_spec, f"phase4-{seed}")
    if rollback_key is None:
        raise RuntimeError("could not find phase-4 rollback transfer key")
    client.write_once(
        coordinator, rollback_key, "before-safe-rollback", rollback_t + 20,
        write_id=f"seed{seed}-phase4-write",
    )
    coordinator.catch_up(plan4.plan_id, rollback_t + 100, batch_size=batch_size)
    prepare4_t = rollback_t + 500
    coordinator.prepare_cutover(plan4.plan_id, prepare4_t)
    commit4_t = prepare4_t + 200
    rollback_receipt = coordinator.commit_cutover(plan4.plan_id, commit4_t)
    converge4_t = commit4_t + 300
    coordinator.converge_views([client.view, router.view], converge4_t, plan4.plan_id)
    result.convergence_ms[plan4.plan_id] = (
        coordinator.plans[plan4.plan_id].convergence_elapsed_ms or 0
    )
    if rollback_receipt.generation != 5 or candidate4.based_on != 1:
        result.violations.append("safe rollback did not allocate a fresh monotonic generation")

    final_write_t = converge4_t + 50
    final_outcome = client.write_with_retry(
        coordinator, rollback_key, "after-safe-rollback", final_write_t,
    )
    final_read = client.read_with_retry(coordinator, rollback_key, final_write_t + 10)
    if final_read.result.value != "after-safe-rollback":
        result.violations.append("final rollback write/read mismatch")
    result.final_checks.append({
        "phase": 4, "key": rollback_key, "expected": "after-safe-rollback",
        "actual": final_read.result.value, "owner": final_read.result.owner,
        "attempts": final_outcome.attempts,
    })

    report = coordinator.check_invariants()
    if not report.ok:
        result.violations.extend(report.violations)
    sample_memory(converge4_t, "final")
    result.memory_high_water_bytes = max(
        result.memory_high_water_bytes, coordinator.ledger.high_water_bytes
    )
    result.plan_count = len(coordinator.plans)
    result.transfer_count = len(coordinator.transfers)
    result.max_convergence_ms = max(result.convergence_ms.values(), default=0)
    if result.max_convergence_ms > config.convergence_limit_ms:
        result.violations.append(
            f"max convergence {result.max_convergence_ms}ms exceeds "
            f"{config.convergence_limit_ms}ms"
        )
    result.passed = not result.violations and report.ok
    log(converge4_t, "campaign_finished", passed=result.passed,
        max_convergence=result.max_convergence_ms,
        memory_bytes=result.memory_high_water_bytes)
    return result


def run_interleaving_matrix(count: int = 12) -> dict[str, Any]:
    results = [run_safe_campaign(seed=1_000 + index) for index in range(count)]
    return {
        "count": count,
        "passed": all(item.passed for item in results),
        "max_convergence_ms": max(item.max_convergence_ms for item in results),
        "results": [item.to_dict() for item in results],
    }

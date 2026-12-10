"""Paired control-plane benchmark and SLO gate.

The benchmark measures real in-process protocol control cost.  The end-to-end
cache latency model adds a fixed, documented service step for memory/network
work; this is an offline validator, not a substitute for a production load
test.  Gates use the same workload and paired samples for baseline and safe
planes.
"""

from __future__ import annotations

import gc
import statistics
import time
from dataclasses import dataclass, field
from typing import Any

from .coordinator import RingCoordinator
from .model import RingStatus, ValidatorConfig
from .routing import CacheClient, RouteView
from .ring import RingSnapshot


def percentile(samples: list[float], percent: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    rank = (percent / 100.0) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    fraction = rank - low
    return ordered[low] * (1.0 - fraction) + ordered[high] * fraction


@dataclass
class PerformanceResult:
    operations_per_round: int
    rounds: int
    baseline_control_p50_us: float
    safe_control_p50_us: float
    baseline_control_p99_us: float
    safe_control_p99_us: float
    baseline_model_p99_us: float
    safe_model_p99_us: float
    throughput_ratio: float
    p99_overhead_ratio: float
    baseline_control_throughput_ops_s: float
    safe_control_throughput_ops_s: float
    base_operation_us: float
    throughput_gate_passed: bool
    p99_gate_passed: bool
    passed: bool
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def _workload_operation(index: int, key_count: int) -> tuple[str, str, bool]:
    key = f"bench-key-{index % key_count:04d}"
    is_write = index % 5 != 0  # 80% writes, 20% reads
    value = f"value-{index}" if is_write else ""
    return key, value, is_write


def _measure_baseline_round(operations: int, key_count: int, ring: RingSnapshot) -> list[int]:
    store: dict[str, str] = {}
    samples: list[int] = []
    for index in range(operations):
        key, value, is_write = _workload_operation(index, key_count)
        start = time.perf_counter_ns()
        decision = ring.route(key)
        if is_write:
            store[key] = value
        else:
            _ = store.get(key)
        end = time.perf_counter_ns()
        samples.append(end - start)
    return samples


def _measure_safe_round(
    coordinator: RingCoordinator,
    client: CacheClient,
    operations: int,
    key_count: int,
    round_index: int,
) -> list[int]:
    samples: list[int] = []
    for index in range(operations):
        key, value, is_write = _workload_operation(index, key_count)
        now_ms = round_index * 100_000 + index
        start = time.perf_counter_ns()
        if is_write:
            client.write_once(
                coordinator,
                key,
                value,
                now_ms,
                write_id=f"bench-r{round_index}-w{index:06d}",
            )
        else:
            request = client.build_read_request(key, now_ms)
            coordinator.read(request, now_ms)
        end = time.perf_counter_ns()
        samples.append(end - start)
    return samples


def benchmark_slo(config: ValidatorConfig | None = None) -> PerformanceResult:
    cfg = config or ValidatorConfig.performance()
    key_count = 256
    members = ("node-a", "node-b", "node-c", "node-d")
    warmup = 120

    warm_ring = RingSnapshot.from_members(
        generation=1,
        fence_epoch=1,
        created_at_ms=0,
        reason="benchmark-warmup",
        members=members,
        virtual_nodes=24,
        status=RingStatus.COMMITTED,
        published_at_ms=0,
    )
    for index in range(warmup):
        key, value, is_write = _workload_operation(index, key_count)
        warm_ring.route(key)
        if is_write:
            pass

    coordinator = RingCoordinator(cfg)
    ring = coordinator.initialize_cluster(members, now_ms=0, virtual_nodes=24)
    client = CacheClient("bench-client", RouteView("bench-view", ring))

    for warm_index in range(warmup):
        key, value, is_write = _workload_operation(warm_index, key_count)
        if is_write:
            client.write_once(
                coordinator, key, value, warm_index,
                write_id=f"bench-warm-{warm_index:06d}",
            )
        else:
            request = client.build_read_request(key, warm_index)
            coordinator.read(request, warm_index)

    gc.collect()
    gc.disable()
    baseline_samples_ns: list[int] = []
    safe_samples_ns: list[int] = []
    baseline_total_ns = 0
    safe_total_ns = 0
    try:
        for round_index in range(cfg.benchmark_rounds):
            baseline_round = _measure_baseline_round(cfg.benchmark_operations, key_count, ring)
            safe_round = _measure_safe_round(
                coordinator, client, cfg.benchmark_operations, key_count, round_index
            )
            baseline_samples_ns.extend(baseline_round)
            safe_samples_ns.extend(safe_round)
            baseline_total_ns += sum(baseline_round)
            safe_total_ns += sum(safe_round)
    finally:
        gc.enable()

    baseline_control_us = [sample / 1_000.0 for sample in baseline_samples_ns]
    safe_control_us = [sample / 1_000.0 for sample in safe_samples_ns]
    baseline_model_us = [cfg.base_operation_us + sample for sample in baseline_control_us]
    safe_model_us = [cfg.base_operation_us + sample for sample in safe_control_us]

    baseline_p99_model = percentile(baseline_model_us, 99)
    safe_p99_model = percentile(safe_model_us, 99)
    p99_ratio = safe_p99_model / max(baseline_p99_model, 1e-9)

    total_operations = cfg.benchmark_operations * cfg.benchmark_rounds
    baseline_control_ops_s = total_operations / (baseline_total_ns / 1_000_000_000.0)
    safe_control_ops_s = total_operations / (safe_total_ns / 1_000_000_000.0)

    baseline_model_time_s = sum(baseline_model_us) / 1_000_000.0
    safe_model_time_s = sum(safe_model_us) / 1_000_000.0
    baseline_model_ops_s = total_operations / baseline_model_time_s
    safe_model_ops_s = total_operations / safe_model_time_s
    throughput_ratio = safe_model_ops_s / max(baseline_model_ops_s, 1e-9)

    throughput_passed = throughput_ratio >= cfg.throughput_floor_ratio
    p99_passed = p99_ratio <= cfg.p99_limit_ratio
    notes = [
        "Modeled end-to-end latency adds a fixed "
        f"{cfg.base_operation_us:.1f} us cache/service step to measured control cost.",
        "Control-plane numbers are real in-process timings; production network and "
        "storage latency should replace the fixed step in deployment benchmarks.",
        f"Tracked coordinator memory after benchmark: {coordinator.memory_usage_bytes} bytes.",
    ]
    return PerformanceResult(
        operations_per_round=cfg.benchmark_operations,
        rounds=cfg.benchmark_rounds,
        baseline_control_p50_us=percentile(baseline_control_us, 50),
        safe_control_p50_us=percentile(safe_control_us, 50),
        baseline_control_p99_us=percentile(baseline_control_us, 99),
        safe_control_p99_us=percentile(safe_control_us, 99),
        baseline_model_p99_us=baseline_p99_model,
        safe_model_p99_us=safe_p99_model,
        throughput_ratio=throughput_ratio,
        p99_overhead_ratio=p99_ratio,
        baseline_control_throughput_ops_s=baseline_control_ops_s,
        safe_control_throughput_ops_s=safe_control_ops_s,
        base_operation_us=cfg.base_operation_us,
        throughput_gate_passed=throughput_passed,
        p99_gate_passed=p99_passed,
        passed=throughput_passed and p99_passed,
        notes=notes,
    )

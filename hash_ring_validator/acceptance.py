"""Aggregate campaigns, controls, SLO gates and JSON artifact reporting."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from .baseline import run_naive_failure_demo
from .bounded import BoundedMap, MemoryLedger
from .model import CapacityExceeded, ValidatorConfig
from .performance import benchmark_slo
from .ring import TokenSpec
from .routing import CacheClient, RouteView
from .coordinator import RingCoordinator
from .scenario import run_interleaving_matrix, run_safe_campaign


ROOT = Path(__file__).resolve().parents[1]
ARTIFACT_DIR = ROOT / "artifacts"
REPORT_PATH = ARTIFACT_DIR / "hash-ring-remap-report.json"
RESULT_PATH = ARTIFACT_DIR / "result.json"


def current_uid() -> str:
    workspace_path = ARTIFACT_DIR / "workspace.json"
    try:
        data = json.loads(workspace_path.read_text(encoding="utf-8"))
        root = str(data.get("root", ""))
        return Path(root).name or "local"
    except (OSError, json.JSONDecodeError):
        return "local"


def resource_cap_gate() -> dict[str, Any]:
    """Verify entry-count and byte-budget limits are hard enforced."""
    config = ValidatorConfig(
        max_nodes=4,
        max_ring_snapshots=2,
        max_tokens_per_ring=16,
        max_plans=2,
        max_transfers=8,
        max_migration_records=8,
        max_catchup_states=8,
        max_route_views=4,
        max_keys_per_node=2,
        max_write_dedup_per_node=8,
        max_wal_records_per_node=8,
        max_known_keys=4,
        max_control_bytes=1024 * 1024,
        migration_batch_size=2,
        benchmark_operations=10,
        benchmark_rounds=1,
    )
    coordinator = RingCoordinator(config)
    ring = coordinator.initialize_with_tokens(
        [TokenSpec(token_id="only-token", position=12_345, owner="cap-node")],
        now_ms=0,
        reason="capacity-gate-ring",
    )
    client = CacheClient("cap-client", RouteView("cap-view", ring))
    for index in range(2):
        client.write_once(
            coordinator,
            f"cap-key-{index}",
            f"cap-value-{index}",
            index,
            write_id=f"cap-write-{index}",
        )
    entry_cap_enforced = False
    try:
        client.write_once(
            coordinator,
            "cap-key-2",
            "cap-value-2",
            3,
            write_id="cap-write-2",
        )
    except CapacityExceeded:
        entry_cap_enforced = True

    ledger = MemoryLedger(128)
    byte_map = BoundedMap(max_entries=10, ledger=ledger, name="byte-cap-test")
    byte_cap_enforced = False
    try:
        byte_map.put("x" * 64, "y" * 64)
    except CapacityExceeded:
        byte_cap_enforced = True

    return {
        "passed": entry_cap_enforced and byte_cap_enforced,
        "entry_cap_enforced": entry_cap_enforced,
        "byte_cap_enforced": byte_cap_enforced,
        "max_keys_per_node": config.max_keys_per_node,
        "byte_limit": 128,
        "coordinator_memory_bytes_after_partial": coordinator.memory_usage_bytes,
    }


def run_acceptance(
    quick: bool = False,
    write_report: bool = True,
    report_path: Optional[Path] = None,
) -> dict[str, Any]:
    campaign_seeds = [7] if quick else [7, 42, 123, 2024]
    campaigns = [run_safe_campaign(seed) for seed in campaign_seeds]
    matrix = run_interleaving_matrix(count=2 if quick else 12)
    naive = run_naive_failure_demo()
    performance = benchmark_slo(ValidatorConfig.performance())
    caps = resource_cap_gate()

    max_convergence = max(
        [item.max_convergence_ms for item in campaigns]
        + [matrix["max_convergence_ms"]]
    )
    primary = campaigns[0]
    campaigns_passed = all(item.passed for item in campaigns)
    primary_race_passed = (
        primary.passed
        and primary.stale_writes_rejected >= 2
        and primary.stale_reads_blocked >= 1
        and primary.expired_publications_rejected >= 1
        and primary.idempotent_replays >= 1
    )
    rejoin_rollback_passed = all(
        any(check["phase"] == phase for check in item.final_checks)
        for item in campaigns
        for phase in (3, 4)
    )
    convergence_passed = max_convergence <= ValidatorConfig().convergence_limit_ms
    throughput_passed = performance.throughput_gate_passed
    p99_passed = performance.p99_gate_passed
    resource_passed = bool(caps["passed"])
    naive_passed = all(
        [
            naive.dual_primary_commit,
            naive.conflicting_overwrite,
            naive.stale_replica_read,
            naive.acknowledged_write_lost,
            naive.expired_ring_republished,
        ]
    )

    gates = {
        "safe_campaigns_passed": campaigns_passed,
        "primary_race_passed": primary_race_passed,
        "rejoin_rollback_passed": rejoin_rollback_passed,
        "interleaving_matrix_passed": bool(matrix["passed"]),
        "convergence_max_elapsed_ms": max_convergence,
        "convergence_limit_ms": ValidatorConfig().convergence_limit_ms,
        "convergence_gate_passed": convergence_passed,
        "throughput_ratio": round(performance.throughput_ratio, 6),
        "throughput_floor_ratio": ValidatorConfig().throughput_floor_ratio,
        "throughput_gate_passed": throughput_passed,
        "p99_overhead_ratio": round(performance.p99_overhead_ratio, 6),
        "p99_limit_ratio": ValidatorConfig().p99_limit_ratio,
        "p99_gate_passed": p99_passed,
        "resource_caps_passed": resource_passed,
        "naive_baseline_reproduces_failure": naive_passed,
    }
    overall_passed = all(
        bool(value)
        for key, value in gates.items()
        if key.endswith("_passed") or key == "naive_baseline_reproduces_failure"
    )

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "uid": current_uid(),
        "passed": overall_passed,
        "quick": quick,
        "python": sys.version.split()[0],
        "dependencies": [],
        "gates": gates,
        "campaigns": [item.to_dict() for item in campaigns],
        "interleaving_matrix": {
            "count": matrix["count"],
            "passed": matrix["passed"],
            "max_convergence_ms": matrix["max_convergence_ms"],
            "seeds": [item["seed"] for item in matrix["results"]],
        },
        "naive_baseline": naive.to_dict(),
        "performance": performance.to_dict(),
        "resource_caps": caps,
    }

    if write_report:
        target = Path(report_path) if report_path is not None else REPORT_PATH
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        result = {
            "uid": report["uid"],
            "passed": overall_passed,
            "quick": quick,
            "gates": gates,
            "report": str(target),
            "generated_at": report["generated_at"],
        }
        RESULT_PATH.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    return report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run deterministic consistent-hash remap validator acceptance."
    )
    parser.add_argument("--quick", action="store_true", help="Run one campaign and a small matrix")
    parser.add_argument(
        "--no-write-report",
        action="store_true",
        help="Do not write artifacts JSON reports",
    )
    parser.add_argument("--report-path", default=None, help="Override JSON report path")
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    report = run_acceptance(
        quick=args.quick,
        write_report=not args.no_write_report,
        report_path=Path(args.report_path) if args.report_path else None,
    )
    gates = report["gates"]
    print("Consistent-hash replica remap validator")
    for name, value in gates.items():
        print(f"  {name}: {value}")
    print(f"overall: {'PASS' if report['passed'] else 'FAIL'}")
    if not args.no_write_report:
        print(f"report: {REPORT_PATH}")
        print(f"result: {RESULT_PATH}")
    return 0 if report["passed"] else 2

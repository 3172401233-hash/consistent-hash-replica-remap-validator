"""Naive last-writer-wins plane that reproduces the original failure chain.

This module is intentionally unsafe: it has no monotonic authority, fencing
tokens, catch-up barrier or idempotent commit protocol.  The acceptance
campaign runs it as a falsifiable control.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .ring import hash_key


@dataclass
class NaiveRing:
    generation: int
    token_positions: list[tuple[int, str]]

    def route(self, key: str) -> str:
        key_hash = hash_key(key)
        positions = [position for position, _ in self.token_positions]
        for position, owner in sorted(self.token_positions):
            if key_hash <= position:
                return owner
        return sorted(self.token_positions, key=lambda item: item[0])[0][1]


@dataclass
class NaiveNode:
    node_id: str
    store: dict[str, tuple[Any, int, int]] = field(default_factory=dict)
    commits: int = 0

    def write(self, key: str, value: Any, now_ms: int) -> tuple[Any, int, int]:
        previous = self.store.get(key)
        local_version = (previous[1] + 1) if previous else 1
        record = (value, local_version, now_ms)
        self.store[key] = record
        self.commits += 1
        return record

    def read(self, key: str) -> tuple[Any, int, int] | None:
        return self.store.get(key)


@dataclass
class NaiveFailureReport:
    dual_primary_commit: bool = False
    conflicting_overwrite: bool = False
    stale_replica_read: bool = False
    acknowledged_write_lost: bool = False
    expired_ring_republished: bool = False
    evidence: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "dual_primary_commit": self.dual_primary_commit,
            "conflicting_overwrite": self.conflicting_overwrite,
            "stale_replica_read": self.stale_replica_read,
            "acknowledged_write_lost": self.acknowledged_write_lost,
            "expired_ring_republished": self.expired_ring_republished,
            "evidence": self.evidence,
        }


def run_naive_failure_demo() -> NaiveFailureReport:
    """Reproduce split-brain writes, stale reads, loss and ring rollback."""
    report = NaiveFailureReport()
    conflict_key = "conflict-key"
    conflict_hash = hash_key(conflict_key)

    old_primary = NaiveNode("old-primary")
    new_primary = NaiveNode("new-primary")
    old_ring = NaiveRing(1, [(conflict_hash, "old-primary")])
    new_ring = NaiveRing(2, [(conflict_hash, "new-primary")])

    client_ring = old_ring
    router_ring = new_ring

    client_owner = client_ring.route(conflict_key)
    router_owner = router_ring.route(conflict_key)
    if client_owner == "old-primary" and router_owner == "new-primary":
        report.dual_primary_commit = True
        report.evidence.append(
            f"client ring gen1 routes {conflict_key} to {client_owner}; "
            f"router ring gen2 routes it to {router_owner}"
        )

    old_record = old_primary.write(conflict_key, "value-old", 100)
    new_record = new_primary.write(conflict_key, "value-new", 200)
    if old_primary.commits == 1 and new_primary.commits == 1:
        report.conflicting_overwrite = True
        report.evidence.append(
            f"both primaries accepted writes: old={old_record[0]}@v{old_record[1]}, "
            f"new={new_record[0]}@v{new_record[1]}; no fencing or version arbitration"
        )

    stale_read = old_primary.read(conflict_key)
    if stale_read is not None and stale_read[0] == "value-old":
        report.stale_replica_read = True
        report.evidence.append(
            "retry/read hit the old primary after remap and observed earlier value "
            f"{stale_read[0]!r} instead of new-primary value 'value-new'"
        )

    lost_key = "acknowledged-key"
    old_primary.write(lost_key, "durable-ack", 110)
    new_primary.read(lost_key)
    if new_primary.read(lost_key) is None:
        report.acknowledged_write_lost = True
        report.evidence.append(
            "old primary acknowledged a write, but cutover had no catch-up barrier; "
            "new primary has no record of it"
        )

    latest_ring = new_ring
    published_rings: list[NaiveRing] = [latest_ring]
    rejoined_member_ring = old_ring
    published_rings.append(rejoined_member_ring)
    latest_ring = rejoined_member_ring
    if latest_ring.generation == 1 and published_rings[-1].generation < published_rings[0].generation:
        report.expired_ring_republished = True
        report.evidence.append(
            "a rejoining member's stale gen1 ring was accepted and published as latest "
            "after gen2; route generation moved backwards"
        )

    return report


def naive_demo_passes() -> bool:
    report = run_naive_failure_demo()
    return all(
        (
            report.dual_primary_commit,
            report.conflicting_overwrite,
            report.stale_replica_read,
            report.acknowledged_write_lost,
            report.expired_ring_republished,
        )
    )

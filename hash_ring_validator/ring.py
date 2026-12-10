"""Deterministic 64-bit consistent hash ring and interval overlay."""

from __future__ import annotations

import hashlib
import json
from bisect import bisect_left
from dataclasses import dataclass, field
from typing import Iterable, Optional

from .model import (
    RING_SPACE,
    Arc,
    RingStatus,
    RouteDecision,
    TokenSpec,
)


def hash_key(key: str | bytes) -> int:
    """Return the deterministic unsigned 64-bit hash used by the ring."""
    if isinstance(key, str):
        raw = key.encode("utf-8")
    else:
        raw = key
    digest = hashlib.sha256(raw).digest()
    return int.from_bytes(digest[:8], "big", signed=False)


def token_position(node_id: str, virtual_index: int) -> int:
    return hash_key(f"hash-ring-token:{node_id}:{virtual_index:04d}")


def build_tokens(
    members: Iterable[str],
    virtual_nodes: int = 24,
    *,
    token_prefix: str = "tok",
) -> tuple[TokenSpec, ...]:
    if virtual_nodes <= 0:
        raise ValueError("virtual_nodes must be positive")
    tokens: list[TokenSpec] = []
    for node_id in sorted(set(members)):
        for virtual_index in range(virtual_nodes):
            tokens.append(
                TokenSpec(
                    token_id=f"{token_prefix}-{node_id}-v{virtual_index:03d}",
                    position=token_position(node_id, virtual_index),
                    owner=node_id,
                )
            )
    return tuple(sorted(tokens, key=lambda token: token.position))


@dataclass
class RingSnapshot:
    """An immutable routing topology at one monotonic generation."""

    generation: int
    fence_epoch: int
    created_at_ms: int
    reason: str
    tokens: tuple[TokenSpec, ...]
    status: RingStatus = RingStatus.DRAFT
    based_on: Optional[int] = None
    published_at_ms: Optional[int] = None
    _arc_cache: Optional[tuple[Arc, ...]] = field(default=None, init=False, repr=False)
    _token_cache: Optional[dict[str, TokenSpec]] = field(default=None, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.generation <= 0 or self.fence_epoch <= 0:
            raise ValueError("generation and fence_epoch must be positive")
        if not self.tokens:
            raise ValueError("ring must contain at least one token")
        if self.fence_epoch < self.generation:
            raise ValueError("fence epoch must be at least ring generation")
        ordered = tuple(sorted(self.tokens, key=lambda token: token.position))
        positions = [token.position for token in ordered]
        if len(set(positions)) != len(positions):
            raise ValueError("token positions must be unique")
        self.tokens = ordered
        if not self.reason:
            raise ValueError("ring reason is required")
        self._token_cache = {token.token_id: token for token in self.tokens}
        self._arc_cache = self._build_arcs()

    @classmethod
    def from_members(
        cls,
        generation: int,
        fence_epoch: int,
        created_at_ms: int,
        reason: str,
        members: Iterable[str],
        virtual_nodes: int = 24,
        *,
        status: RingStatus = RingStatus.DRAFT,
        based_on: Optional[int] = None,
        published_at_ms: Optional[int] = None,
    ) -> "RingSnapshot":
        return cls(
            generation=generation,
            fence_epoch=fence_epoch,
            created_at_ms=created_at_ms,
            reason=reason,
            tokens=build_tokens(members, virtual_nodes),
            status=status,
            based_on=based_on,
            published_at_ms=published_at_ms,
        )

    @property
    def positions(self) -> tuple[int, ...]:
        return tuple(token.position for token in self.tokens)

    @property
    def owners(self) -> tuple[str, ...]:
        return tuple(sorted({token.owner for token in self.tokens}))

    def arcs(self) -> tuple[Arc, ...]:
        """Return the disjoint hash intervals owned by this ring's tokens.

        Token at the smallest position owns the wrapped arc containing the
        low and high ends of the numeric hash space.
        """
        if self._arc_cache is not None:
            return self._arc_cache
        self._arc_cache = self._build_arcs()
        return self._arc_cache

    def _build_arcs(self) -> tuple[Arc, ...]:
        arcs: list[Arc] = []
        first = self.tokens[0]
        last = self.tokens[-1]
        arcs.append(Arc(0, first.position + 1, first.owner, first.token_id))
        if last.position + 1 < RING_SPACE:
            arcs.append(
                Arc(
                    last.position + 1,
                    RING_SPACE,
                    first.owner,
                    first.token_id,
                )
            )
        for index in range(1, len(self.tokens)):
            previous = self.tokens[index - 1]
            current = self.tokens[index]
            arcs.append(
                Arc(
                    previous.position + 1,
                    current.position + 1,
                    current.owner,
                    current.token_id,
                )
            )
        return tuple(arcs)

    def _token_by_id(self) -> dict[str, TokenSpec]:
        if self._token_cache is None:
            self._token_cache = {token.token_id: token for token in self.tokens}
        return self._token_cache

    def route_hash(self, key_hash: int, key: str = "") -> RouteDecision:
        if not 0 <= key_hash < RING_SPACE:
            raise ValueError("key hash is outside ring space")
        matched_arc = next((arc for arc in self.arcs() if arc.contains(key_hash)), None)
        if matched_arc is None:  # pragma: no cover - arcs always cover space
            raise RuntimeError("ring arcs do not cover hash space")
        token = self._token_by_id()[matched_arc.token_id]
        return RouteDecision(
            key=key,
            key_hash=key_hash,
            token=token,
            arc=matched_arc,
            generation=self.generation,
            fence_epoch=self.fence_epoch,
        )

    def route(self, key: str) -> RouteDecision:
        return self.route_hash(hash_key(key), key=key)

    def digest(self) -> str:
        payload = {
            "generation": self.generation,
            "fence_epoch": self.fence_epoch,
            "based_on": self.based_on,
            "tokens": [
                {"id": token.token_id, "position": token.position, "owner": token.owner}
                for token in self.tokens
            ],
        }
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()


@dataclass(frozen=True)
class RangeTransferSpec:
    range_start: int
    range_end: int
    old_token_id: str
    new_token_id: str
    source_node: str
    target_node: str


def overlay_transfers(
    old_ring: RingSnapshot,
    new_ring: RingSnapshot,
) -> list[RangeTransferSpec]:
    """Overlay two arc partitions and return every owner-changing interval."""
    old_arcs = list(old_ring.arcs())
    new_arcs = list(new_ring.arcs())
    boundaries = {0, RING_SPACE}
    for arc in old_arcs + new_arcs:
        boundaries.add(arc.start)
        boundaries.add(arc.end)
    ordered = sorted(boundaries)
    transfers: list[RangeTransferSpec] = []
    for start, end in zip(ordered, ordered[1:]):
        if end <= start:
            continue
        old_arc = next(arc for arc in old_arcs if arc.contains(start))
        new_arc = next(arc for arc in new_arcs if arc.contains(start))
        if old_arc.owner == new_arc.owner:
            continue
        transfers.append(
            RangeTransferSpec(
                range_start=start,
                range_end=end,
                old_token_id=old_arc.token_id,
                new_token_id=new_arc.token_id,
                source_node=old_arc.owner,
                target_node=new_arc.owner,
            )
        )
    return transfers


def find_key_in_range(
    ring: RingSnapshot,
    range_start: int,
    range_end: int,
    prefix: str = "remap-key",
    limit: int = 100_000,
) -> Optional[str]:
    """Find a deterministic string key whose hash lies in an interval."""
    for index in range(limit):
        key = f"{prefix}-{index}"
        key_hash = hash_key(key)
        if range_start <= key_hash < range_end:
            decision = ring.route_hash(key_hash, key=key)
            if decision.range_start == range_start and decision.range_end == range_end:
                return key
    return None

"""Client and route-layer views with monotonic ring updates and safe retries."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .model import (
    ReadRequest,
    ReadResult,
    RangeNotReadyError,
    RangeNotServedError,
    StaleRingError,
    WriteRequest,
    WriteReceipt,
)
from .ring import RingSnapshot, hash_key


class RouteView:
    """A cached ring at a client, router or storage-adjacent route layer."""

    def __init__(self, view_id: str, ring: RingSnapshot) -> None:
        self.view_id = view_id
        self.ring = ring
        self.last_update_ms = ring.published_at_ms or ring.created_at_ms

    @property
    def generation(self) -> int:
        return self.ring.generation

    @property
    def fence_epoch(self) -> int:
        return self.ring.fence_epoch

    def update(self, ring: RingSnapshot, now_ms: int) -> bool:
        if ring.generation < self.ring.generation:
            raise StaleRingError(
                f"route view {self.view_id} refuses rollback from generation "
                f"{self.ring.generation} to expired generation {ring.generation}"
            )
        changed = ring.generation != self.ring.generation
        self.ring = ring
        self.last_update_ms = now_ms
        return changed

    def route(self, key: str):
        return self.ring.route(key)


@dataclass
class RetryOutcome:
    receipt: WriteReceipt
    attempts: int
    refreshed: bool
    rejected_generations: list[int] = field(default_factory=list)


@dataclass
class ReadRetryOutcome:
    result: ReadResult
    attempts: int
    refreshed: bool
    rejected_generations: list[int] = field(default_factory=list)


class RouteEndpoint:
    """A client or routing-layer endpoint that owns a cached route view."""

    def __init__(self, endpoint_id: str, kind: str, view: RouteView) -> None:
        if kind not in ("client", "router", "route_layer", "replica"):
            raise ValueError("kind must be client, router, route_layer or replica")
        self.endpoint_id = endpoint_id
        self.kind = kind
        self.view = view
        self.write_counter = 0
        self.read_counter = 0

    def next_write_id(self) -> str:
        self.write_counter += 1
        return f"{self.endpoint_id}-write-{self.write_counter:06d}"

    def next_read_id(self) -> str:
        self.read_counter += 1
        return f"{self.endpoint_id}-read-{self.read_counter:06d}"

    def build_write_request(
        self,
        key: str,
        value: Any,
        now_ms: int,
        write_id: Optional[str] = None,
        attempt: int = 1,
    ) -> WriteRequest:
        decision = self.view.route(key)
        return WriteRequest(
            write_id=write_id or self.next_write_id(),
            key=key,
            value=value,
            client_id=self.endpoint_id,
            ring_generation=self.view.generation,
            fence_epoch=self.view.fence_epoch,
            target_node=decision.owner,
            key_hash=decision.key_hash,
            range_start=decision.range_start,
            range_end=decision.range_end,
            created_at_ms=now_ms,
            attempt=attempt,
        )

    def build_read_request(
        self,
        key: str,
        now_ms: int,
        min_version: Optional[int] = None,
        read_id: Optional[str] = None,
    ) -> ReadRequest:
        decision = self.view.route(key)
        return ReadRequest(
            read_id=read_id or self.next_read_id(),
            key=key,
            key_hash=decision.key_hash,
            ring_generation=self.view.generation,
            fence_epoch=self.view.fence_epoch,
            target_node=decision.owner,
            created_at_ms=now_ms,
            min_version=min_version,
        )

    def write_once(self, coordinator: Any, key: str, value: Any, now_ms: int,
                   write_id: Optional[str] = None) -> WriteReceipt:
        request = self.build_write_request(key, value, now_ms, write_id=write_id)
        return coordinator.submit_write(request, now_ms)

    def read_once(self, coordinator: Any, key: str, now_ms: int,
                  min_version: Optional[int] = None) -> ReadResult:
        request = self.build_read_request(key, now_ms, min_version=min_version)
        return coordinator.read(request, now_ms)

    def write_with_retry(
        self,
        coordinator: Any,
        key: str,
        value: Any,
        now_ms: int,
        write_id: Optional[str] = None,
        max_attempts: int = 5,
    ) -> RetryOutcome:
        effective_write_id = write_id or self.next_write_id()
        rejected_generations: list[int] = []
        last_error: Optional[BaseException] = None
        for attempt in range(1, max_attempts + 1):
            request = self.build_write_request(
                key,
                value,
                now_ms,
                write_id=effective_write_id,
                attempt=attempt,
            )
            try:
                receipt = coordinator.submit_write(request, now_ms)
            except (StaleRingError, RangeNotServedError, RangeNotReadyError) as exc:
                last_error = exc
                rejected_generations.append(request.ring_generation)
                coordinator.publish_to_view(self.view, now_ms)
                continue
            return RetryOutcome(
                receipt=receipt,
                attempts=attempt,
                refreshed=attempt > 1 or bool(rejected_generations),
                rejected_generations=rejected_generations,
            )
        assert last_error is not None
        raise last_error

    def read_with_retry(
        self,
        coordinator: Any,
        key: str,
        now_ms: int,
        min_version: Optional[int] = None,
        max_attempts: int = 5,
    ) -> ReadRetryOutcome:
        rejected_generations: list[int] = []
        last_error: Optional[BaseException] = None
        for attempt in range(1, max_attempts + 1):
            request = self.build_read_request(key, now_ms, min_version=min_version)
            try:
                result = coordinator.read(request, now_ms)
            except (StaleRingError, RangeNotServedError, RangeNotReadyError) as exc:
                last_error = exc
                rejected_generations.append(request.ring_generation)
                coordinator.publish_to_view(self.view, now_ms)
                continue
            return ReadRetryOutcome(
                result=result,
                attempts=attempt,
                refreshed=attempt > 1 or bool(rejected_generations),
                rejected_generations=rejected_generations,
            )
        assert last_error is not None
        raise last_error
class CacheClient(RouteEndpoint):
    def __init__(self, client_id: str, view: RouteView) -> None:
        super().__init__(client_id, "client", view)


class RouteLayer(RouteEndpoint):
    def __init__(self, router_id: str, view: RouteView) -> None:
        super().__init__(router_id, "router", view)

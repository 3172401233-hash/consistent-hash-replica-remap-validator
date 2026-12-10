"""Bounded maps and recursive logical memory accounting."""

from __future__ import annotations

import dataclasses
import sys
from collections.abc import Mapping
from typing import Any, Optional

from .model import CapacityExceeded


def deep_size(value: Any, seen: Optional[set[int]] = None) -> int:
    """Return a conservative recursively counted size in bytes.

    Python allocator overhead is not counted; the result is a deterministic
    logical footprint used by the validator's hard byte budget.
    """
    if seen is None:
        seen = set()
    object_id = id(value)
    if object_id in seen:
        return 0
    seen.add(object_id)

    size = sys.getsizeof(value)
    if value is None or isinstance(value, (str, bytes, bytearray, int, float, bool)):
        return size

    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        for item in dataclasses.fields(value):
            try:
                child = getattr(value, item.name)
            except AttributeError:
                continue
            size += deep_size(child, seen)
    elif isinstance(value, Mapping):
        for key, child in value.items():
            size += deep_size(key, seen)
            size += deep_size(child, seen)
    elif isinstance(value, (list, tuple, set, frozenset)):
        for child in value:
            size += deep_size(child, seen)
    elif hasattr(value, "__dict__"):
        for child in vars(value).values():
            size += deep_size(child, seen)
    return size


class MemoryLedger:
    """Shared byte budget for all control-plane collections."""

    def __init__(self, limit_bytes: int) -> None:
        if limit_bytes <= 0:
            raise ValueError("memory limit must be positive")
        self.limit_bytes = limit_bytes
        self.used_bytes = 0
        self.high_water_bytes = 0

    def charge(self, bytes_count: int) -> None:
        if bytes_count < 0:
            raise ValueError("charge must be non-negative")
        if self.used_bytes + bytes_count > self.limit_bytes:
            raise CapacityExceeded(
                f"control memory budget exceeded: "
                f"{self.used_bytes + bytes_count} > {self.limit_bytes}"
            )
        self.used_bytes += bytes_count
        self.high_water_bytes = max(self.high_water_bytes, self.used_bytes)

    def release(self, bytes_count: int) -> None:
        self.used_bytes = max(0, self.used_bytes - bytes_count)

    def adjust(self, delta: int) -> None:
        if delta > 0:
            self.charge(delta)
        elif delta < 0:
            self.release(-delta)


class BoundedMap:
    """Dictionary with both entry-count and optional shared byte limits."""

    def __init__(
        self,
        max_entries: int,
        ledger: Optional[MemoryLedger] = None,
        name: str = "bounded-map",
    ) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        self.max_entries = max_entries
        self.ledger = ledger
        self.name = name
        self._data: dict[str, Any] = {}
        self._costs: dict[str, int] = {}

    def _cost_of(self, key: str, value: Any) -> int:
        return deep_size(key) + deep_size(value)

    def put(self, key: str, value: Any, cost: Optional[int] = None) -> Any:
        cost = self._cost_of(key, value) if cost is None else cost
        if key in self._data:
            old_cost = self._costs[key]
            if self.ledger is not None:
                self.ledger.adjust(cost - old_cost)
            self._data[key] = value
            self._costs[key] = cost
            return value

        if len(self._data) >= self.max_entries:
            raise CapacityExceeded(
                f"{self.name} entry limit reached: {len(self._data)} >= {self.max_entries}"
            )
        if self.ledger is not None:
            self.ledger.charge(cost)
        self._data[key] = value
        self._costs[key] = cost
        return value

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self):
        return iter(self._data)

    def keys(self):
        return self._data.keys()

    def values(self):
        return self._data.values()

    def items(self):
        return self._data.items()

    def pop(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            if default is not None or key in self._costs:
                return default
            raise KeyError(key)
        value = self._data.pop(key)
        cost = self._costs.pop(key)
        if self.ledger is not None:
            self.ledger.release(cost)
        return value

    def remove(self, key: str) -> None:
        self.pop(key)

    def clear(self) -> None:
        if self.ledger is not None:
            for cost in self._costs.values():
                self.ledger.release(cost)
        self._data.clear()
        self._costs.clear()

    @property
    def tracked_bytes(self) -> int:
        return sum(self._costs.values())

    def as_dict(self) -> dict[str, Any]:
        return dict(self._data)

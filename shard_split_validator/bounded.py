from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple

from .model import ResourceLimitExceeded


@dataclass
class ResourceWatermark:
    name: str
    limit_count: int
    limit_bytes: int
    count: int = 0
    bytes_used: int = 0
    high_count: int = 0
    high_bytes: int = 0
    reserve_count_total: int = 0
    release_count_total: int = 0

    def reserve(self, count: int = 1, size_bytes: int = 0) -> None:
        if count <= 0 or size_bytes < 0:
            raise ValueError("resource reservation must be positive")
        next_count = self.count + count
        next_bytes = self.bytes_used + size_bytes
        if next_count > self.limit_count or next_bytes > self.limit_bytes:
            raise ResourceLimitExceeded(
                self.name,
                min(self.limit_count, self.limit_bytes),
                count if next_count > self.limit_count else size_bytes,
            )
        self.count = next_count
        self.bytes_used = next_bytes
        self.high_count = max(self.high_count, self.count)
        self.high_bytes = max(self.high_bytes, self.bytes_used)
        self.reserve_count_total += count

    def release(self, count: int = 1, size_bytes: int = 0) -> None:
        if count > self.count or size_bytes > self.bytes_used:
            raise ValueError(f"cannot release more {self.name} resources than reserved")
        self.count -= count
        self.bytes_used -= size_bytes
        self.release_count_total += count

    def report(self) -> Dict[str, int]:
        return {
            "limit_count": self.limit_count,
            "limit_bytes": self.limit_bytes,
            "current_count": self.count,
            "current_bytes": self.bytes_used,
            "high_water_count": self.high_count,
            "high_water_bytes": self.high_bytes,
            "utilization_count_pct": round(100.0 * self.high_count / max(1, self.limit_count), 3),
            "utilization_bytes_pct": round(100.0 * self.high_bytes / max(1, self.limit_bytes), 3),
        }


class MemoryBudget:
    def __init__(self, limits: Dict[str, Tuple[int, int]]):
        self.watermarks = {
            name: ResourceWatermark(name, limit_count, limit_bytes)
            for name, (limit_count, limit_bytes) in limits.items()
        }

    def reserve(self, resource: str, count: int = 1, size_bytes: int = 0) -> None:
        self.watermarks[resource].reserve(count, size_bytes)

    def release(self, resource: str, count: int = 1, size_bytes: int = 0) -> None:
        self.watermarks[resource].release(count, size_bytes)

    def report(self) -> Dict[str, Dict[str, int]]:
        return {name: watermark.report() for name, watermark in self.watermarks.items()}

    def assert_within_limits(self) -> None:
        for watermark in self.watermarks.values():
            if watermark.high_count > watermark.limit_count:
                raise AssertionError(f"{watermark.name} count exceeded")
            if watermark.high_bytes > watermark.limit_bytes:
                raise AssertionError(f"{watermark.name} bytes exceeded")

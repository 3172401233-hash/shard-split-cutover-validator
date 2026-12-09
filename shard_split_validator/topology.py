from __future__ import annotations

import bisect
import hashlib
import json
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .model import KeyRange, StaleTopologyError


@dataclass(frozen=True)
class Route:
    range: KeyRange
    shard_id: str
    generation_id: str
    endpoint: str
    fence_epoch: int
    role: str = "primary"

    def contains(self, key: str) -> bool:
        return self.range.contains(key)

    def to_dict(self) -> Dict[str, object]:
        return {
            "range": self.range.canonical(),
            "shard_id": self.shard_id,
            "generation_id": self.generation_id,
            "endpoint": self.endpoint,
            "fence_epoch": self.fence_epoch,
            "role": self.role,
        }


@dataclass(frozen=True)
class Topology:
    version: int
    routes: Tuple[Route, ...]
    kind: str
    published_at_ms: int
    split_id: Optional[str] = None
    reason: str = ""

    def __post_init__(self) -> None:
        starts = sorted(route.range.start for route in self.routes)
        object.__setattr__(self, "_starts", tuple(starts))
        object.__setattr__(self, "_routes_by_start", {route.range.start: route for route in self.routes})
        for route in self.routes:
            for other in self.routes:
                if route is other:
                    continue
                if route.range.overlaps(other.range):
                    raise ValueError(f"overlapping routes in topology {self.version}")

    def route_for(self, key: str) -> Optional[Route]:
        index = bisect.bisect_right(self._starts, key) - 1
        if index < 0:
            return None
        route = self._routes_by_start.get(self._starts[index])
        if route is not None and route.range.contains(key):
            return route
        return None

    def fingerprint(self) -> str:
        payload = {
            "version": self.version,
            "kind": self.kind,
            "split_id": self.split_id,
            "routes": [route.to_dict() for route in sorted(self.routes, key=lambda item: item.range.start)],
        }
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def to_dict(self) -> Dict[str, object]:
        return {
            "version": self.version,
            "kind": self.kind,
            "published_at_ms": self.published_at_ms,
            "split_id": self.split_id,
            "reason": self.reason,
            "fingerprint": self.fingerprint(),
            "routes": [route.to_dict() for route in sorted(self.routes, key=lambda item: item.range.start)],
        }


class TopologyAuthority:
    def __init__(self, initial: Topology):
        self._lock = threading.RLock()
        self._current = initial
        self.history: List[Topology] = [initial]

    @property
    def current(self) -> Topology:
        with self._lock:
            return self._current

    def publish(self, topology: Topology, expected_version: Optional[int] = None) -> Topology:
        with self._lock:
            if topology.version <= self._current.version:
                raise StaleTopologyError(
                    f"refuse topology {topology.version}: current is {self._current.version}"
                )
            if expected_version is not None and self._current.version != expected_version:
                raise StaleTopologyError(
                    f"CAS expected {expected_version}, current {self._current.version}"
                )
            self._current = topology
            self.history.append(topology)
            return topology

    def version_for(self, version: int) -> Topology:
        for topology in self.history:
            if topology.version == version:
                return topology
        raise KeyError(f"unknown topology version {version}")


class TopologyCache:
    def __init__(self, authority: TopologyAuthority, topology: Optional[Topology] = None):
        self.authority = authority
        self._lock = threading.RLock()
        self.topology = topology or authority.current
        self.update_count = 0
        self.rejected_stale_updates = 0

    @property
    def version(self) -> int:
        return self.topology.version

    def update(self, topology: Optional[Topology] = None) -> bool:
        candidate = topology or self.authority.current
        with self._lock:
            if candidate.version <= self.topology.version:
                self.rejected_stale_updates += 1
                return False
            self.topology = candidate
            self.update_count += 1
            return True

    def refresh(self) -> bool:
        return self.update(self.authority.current)

    def route_for(self, key: str) -> Route:
        route = self.topology.route_for(key)
        if route is None:
            raise KeyError(f"no route for key {key!r} in topology {self.topology.version}")
        return route


class VersionedRouter:
    def __init__(self, cache: TopologyCache, latency_recorder=None):
        self.cache = cache
        self.latency_recorder = latency_recorder
        self.lookups = 0

    def route(self, key: str) -> Route:
        self.lookups += 1
        return self.cache.route_for(key)

    def refresh(self) -> bool:
        return self.cache.refresh()

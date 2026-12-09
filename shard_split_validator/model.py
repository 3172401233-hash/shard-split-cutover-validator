from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple


class SplitError(Exception):
    """Base class for deterministic cutover protocol failures."""

    code = "split_error"


class ResourceLimitExceeded(SplitError):
    code = "resource_limit_exceeded"

    def __init__(self, resource: str, limit: int, requested: int):
        super().__init__(f"{resource} limit {limit} exceeded by request {requested}")
        self.resource = resource
        self.limit = limit
        self.requested = requested


class FencedRouteError(SplitError):
    code = "fenced_route"


class StaleTopologyError(SplitError):
    code = "stale_topology"


class ShardClosedError(SplitError):
    code = "shard_closed"


class SnapshotNotReadyError(SplitError):
    code = "snapshot_not_ready"


class VerificationError(SplitError):
    code = "verification_failed"


class SplitPhase(str, Enum):
    IDLE = "idle"
    PLANNED = "planned"
    SNAPSHOTTING = "snapshotting"
    MIRRORING = "mirroring"
    CATCHING_UP = "catching_up"
    VALIDATING = "validating"
    CUTTING_OVER = "cutting_over"
    CUTOVER_COMMITTED = "cutover_committed"
    RETIRED = "retired"
    COMPLETED = "completed"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"


class GenerationState(str, Enum):
    ACTIVE = "active"
    MIGRATING = "migrating"
    READ_ONLY = "read_only"
    FENCED = "fenced"
    CLOSED = "closed"
    ABORTED = "aborted"
    RESTORED = "restored"
    RETIRED = "retired"


@dataclass(frozen=True)
class KeyRange:
    start: str
    end: str

    def __post_init__(self) -> None:
        if self.start >= self.end:
            raise ValueError(f"invalid half-open range: [{self.start!r}, {self.end!r})")

    def contains(self, key: str) -> bool:
        return self.start <= key < self.end

    def split_at(self, point: str) -> Tuple["KeyRange", "KeyRange"]:
        if not self.start < point < self.end:
            raise ValueError(f"split point {point!r} is outside {self}")
        return KeyRange(self.start, point), KeyRange(point, self.end)

    def overlaps(self, other: "KeyRange") -> bool:
        return self.start < other.end and other.start < self.end

    def canonical(self) -> Dict[str, str]:
        return {"start": self.start, "end": self.end}

    def __str__(self) -> str:
        return f"[{self.start}, {self.end})"


@dataclass(frozen=True)
class Mutation:
    key: str
    value: Any
    operation: str = "upsert"

    def __post_init__(self) -> None:
        if self.operation not in {"upsert", "delete"}:
            raise ValueError(f"unsupported mutation operation: {self.operation}")
        if self.operation == "delete" and self.value is not None:
            raise ValueError("delete mutations must use value=None")

    @property
    def encoded_size(self) -> int:
        value_size = 0 if self.value is None else len(repr(self.value).encode("utf-8"))
        return len(self.key.encode("utf-8")) + value_size + 24

    def to_dict(self) -> Dict[str, Any]:
        return {"key": self.key, "value": self.value, "operation": self.operation}

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Mutation":
        return cls(
            key=str(data["key"]),
            value=data.get("value"),
            operation=str(data.get("operation", "upsert")),
        )


@dataclass
class Transaction:
    txn_id: str
    mutations: List[Mutation] = field(default_factory=list)
    created_at_ms: int = 0
    client_epoch: Optional[int] = None
    kind: str = "write"

    def size_bytes(self) -> int:
        return 64 + sum(mutation.encoded_size for mutation in self.mutations)

    def parent_mutations(self, parent_range: KeyRange) -> List[Mutation]:
        return [mutation for mutation in self.mutations if parent_range.contains(mutation.key)]


@dataclass(frozen=True)
class CutoverConfig:
    split_key: str = "key-005000"
    parent_start: str = "key-000000"
    parent_end: str = "key-010000"
    external_start: str = "ext-000000"
    external_end: str = "ext-010000"

    initial_parent_keys: int = 700
    initial_external_keys: int = 180
    workload_transactions: int = 1100
    workload_start_ms: int = 1200
    workload_duration_ms: int = 4200
    cross_boundary_ratio: float = 0.20
    cross_external_ratio: float = 0.22
    delete_ratio: float = 0.08
    stale_cache_count: int = 12

    replication_lag_ms: int = 1200
    replication_jitter_ms: int = 800
    cutover_at_ms: int = 6100
    catchup_step_ms: int = 100
    catchup_timeout_ms: int = 12000
    parent_retention_ms: int = 1200
    split_deadline_ms: int = 30000
    rollback_deadline_ms: int = 30000

    max_migration_events: int = 6000
    max_migration_bytes: int = 16 * 1024 * 1024
    max_dual_write_records: int = 12000
    max_dual_write_bytes: int = 24 * 1024 * 1024
    max_rollback_records: int = 256
    max_rollback_bytes: int = 4 * 1024 * 1024
    max_inflight_transactions: int = 4096

    benchmark_operations: int = 120000
    benchmark_route_operations: int = 200000

    def parent_range(self) -> KeyRange:
        return KeyRange(self.parent_start, self.parent_end)

    def external_range(self) -> KeyRange:
        return KeyRange(self.external_start, self.external_end)

    def child_ranges(self) -> Tuple[KeyRange, KeyRange]:
        return self.parent_range().split_at(self.split_key)

    def budget_limits(self) -> Dict[str, Tuple[int, int]]:
        return {
            "migration_queue": (self.max_migration_events, self.max_migration_bytes),
            "dual_write_state": (self.max_dual_write_records, self.max_dual_write_bytes),
            "rollback_records": (self.max_rollback_records, self.max_rollback_bytes),
            "inflight_transactions": (self.max_inflight_transactions, 64 * 1024 * 1024),
        }


class LogicalClock:
    def __init__(self, start_ms: int = 0):
        self.now_ms = start_ms

    def now(self) -> int:
        return self.now_ms

    def advance(self, delta_ms: int) -> int:
        if delta_ms < 0:
            raise ValueError("clock cannot move backwards")
        self.now_ms += int(delta_ms)
        return self.now_ms

    def set(self, now_ms: int) -> int:
        if now_ms < self.now_ms:
            raise ValueError("clock cannot move backwards")
        self.now_ms = int(now_ms)
        return self.now_ms

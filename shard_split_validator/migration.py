from __future__ import annotations

import heapq
import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .bounded import MemoryBudget
from .storage import CommitRecord


@dataclass
class MigrationEvent:
    seq: int
    record: CommitRecord
    created_at_ms: int
    available_at_ms: int
    replication_lag_ms: int
    target_generations: Tuple[str, ...]
    encoded_size: int
    dual_record_ids: List[str] = field(default_factory=list)
    attempts: int = 0


class MigrationQueue:
    def __init__(self, budget: MemoryBudget, resource_name: str = "migration_queue"):
        self.budget = budget
        self.resource_name = resource_name
        self._heap: List[Tuple[int, int, MigrationEvent]] = []
        self._next_seq = 1
        self.total_enqueued = 0
        self.total_delivered = 0

    def enqueue(
        self,
        record: CommitRecord,
        now_ms: int,
        lag_ms: int,
        target_generations: Tuple[str, ...],
    ) -> MigrationEvent:
        encoded_size = 128 + sum(mutation.encoded_size for mutation in record.mutations)
        event = MigrationEvent(
            seq=self._next_seq,
            record=record,
            created_at_ms=now_ms,
            available_at_ms=now_ms + max(0, lag_ms),
            replication_lag_ms=lag_ms,
            target_generations=tuple(target_generations),
            encoded_size=encoded_size,
        )
        self.budget.reserve(self.resource_name, 1, encoded_size)
        heapq.heappush(self._heap, (event.available_at_ms, event.seq, event))
        self._next_seq += 1
        self.total_enqueued += 1
        return event

    def pop_due(self, now_ms: int) -> Optional[MigrationEvent]:
        if not self._heap or self._heap[0][0] > now_ms:
            return None
        _, _, event = heapq.heappop(self._heap)
        self.budget.release(self.resource_name, 1, event.encoded_size)
        event.attempts += 1
        self.total_delivered += 1
        return event

    def due_count(self, now_ms: int) -> int:
        return sum(1 for available_at, _, _ in self._heap if available_at <= now_ms)

    @property
    def pending_count(self) -> int:
        return len(self._heap)

    def pending_bytes(self) -> int:
        return sum(event.encoded_size for _, _, event in self._heap)


@dataclass
class DualWriteRecord:
    record_id: str
    split_id: str
    txn_id: str
    key: str
    target_generation_id: str
    lsn: int
    created_at_ms: int
    status: str = "pending"
    applied_at_ms: Optional[int] = None
    attempts: int = 0
    size_bytes: int = 128


class DualWriteLedger:
    def __init__(self, budget: MemoryBudget, resource_name: str = "dual_write_state"):
        self.budget = budget
        self.resource_name = resource_name
        self.records: Dict[str, DualWriteRecord] = {}
        self._next_id = 1
        self.applied_count = 0
        self.duplicate_count = 0

    def add(
        self,
        split_id: str,
        txn_id: str,
        key: str,
        target_generation_id: str,
        lsn: int,
        now_ms: int,
    ) -> DualWriteRecord:
        record_id = f"DW-{self._next_id:06d}"
        size_bytes = 128 + len(txn_id) + len(key) + len(target_generation_id)
        self.budget.reserve(self.resource_name, 1, size_bytes)
        record = DualWriteRecord(
            record_id=record_id,
            split_id=split_id,
            txn_id=txn_id,
            key=key,
            target_generation_id=target_generation_id,
            lsn=lsn,
            created_at_ms=now_ms,
            size_bytes=size_bytes,
        )
        self.records[record_id] = record
        self._next_id += 1
        return record

    def mark_applied(self, record_id: str, now_ms: int, duplicate: bool = False) -> None:
        record = self.records[record_id]
        record.attempts += 1
        if record.status == "applied":
            self.duplicate_count += 1
            return
        record.status = "applied"
        record.applied_at_ms = now_ms
        self.applied_count += 1
        if duplicate:
            self.duplicate_count += 1

    def all_applied(self, split_id: Optional[str] = None) -> bool:
        for record in self.records.values():
            if split_id is not None and record.split_id != split_id:
                continue
            if record.status != "applied":
                return False
        return True

    def pending(self, split_id: Optional[str] = None) -> List[DualWriteRecord]:
        return [
            record
            for record in self.records.values()
            if record.status == "pending" and (split_id is None or record.split_id == split_id)
        ]

    def clear(self) -> int:
        count = len(self.records)
        for record in self.records.values():
            self.budget.release(self.resource_name, 1, record.size_bytes)
        self.records.clear()
        return count


@dataclass
class RollbackRecord:
    record_id: str
    split_id: str
    phase: str
    kind: str
    at_ms: int
    topology_version: int
    detail: Dict[str, object]
    size_bytes: int

    def to_dict(self) -> Dict[str, object]:
        return {
            "record_id": self.record_id,
            "split_id": self.split_id,
            "phase": self.phase,
            "kind": self.kind,
            "at_ms": self.at_ms,
            "topology_version": self.topology_version,
            "detail": self.detail,
            "size_bytes": self.size_bytes,
        }


class RollbackJournal:
    def __init__(self, budget: MemoryBudget, resource_name: str = "rollback_records"):
        self.budget = budget
        self.resource_name = resource_name
        self.records: List[RollbackRecord] = []
        self._next_id = 1

    def append(
        self,
        split_id: str,
        phase: str,
        kind: str,
        at_ms: int,
        topology_version: int,
        detail: Dict[str, object],
    ) -> RollbackRecord:
        payload = json.dumps(detail, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
        size_bytes = 256 + len(payload.encode("utf-8"))
        self.budget.reserve(self.resource_name, 1, size_bytes)
        record = RollbackRecord(
            record_id=f"RB-{self._next_id:06d}",
            split_id=split_id,
            phase=phase,
            kind=kind,
            at_ms=at_ms,
            topology_version=topology_version,
            detail=detail,
            size_bytes=size_bytes,
        )
        self.records.append(record)
        self._next_id += 1
        return record

    def latest(self, kind: Optional[str] = None) -> Optional[RollbackRecord]:
        for record in reversed(self.records):
            if kind is None or record.kind == kind:
                return record
        return None

    def report(self) -> List[Dict[str, object]]:
        return [record.to_dict() for record in self.records]

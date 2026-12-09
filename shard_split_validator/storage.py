from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

from .model import (
    FencedRouteError,
    GenerationState,
    KeyRange,
    Mutation,
    ShardClosedError,
)


@dataclass
class RowVersion:
    key: str
    value: Any
    commit_lsn: int
    txn_id: str
    tombstone: bool = False

    def sort_key(self) -> tuple:
        return (self.commit_lsn, self.txn_id)


@dataclass
class CommitRecord:
    lsn: int
    txn_id: str
    mutations: List[Mutation]
    committed_at_ms: int
    source: str = "client"

    def fingerprint(self) -> str:
        payload = "|".join(
            f"{mutation.key}:{mutation.operation}:{mutation.value!r}" for mutation in self.mutations
        )
        return hashlib.sha256(f"{self.lsn}:{self.txn_id}:{payload}".encode("utf-8")).hexdigest()


class GlobalCommitLog:
    def __init__(self):
        self.records: List[CommitRecord] = []
        self.by_txn: Dict[str, CommitRecord] = {}
        self.next_lsn = 1

    def append(self, txn_id: str, mutations: List[Mutation], now_ms: int, source: str = "client") -> CommitRecord:
        if txn_id in self.by_txn:
            raise ValueError(f"duplicate global transaction {txn_id}")
        record = CommitRecord(
            lsn=self.next_lsn,
            txn_id=txn_id,
            mutations=list(mutations),
            committed_at_ms=now_ms,
            source=source,
        )
        self.next_lsn += 1
        self.records.append(record)
        self.by_txn[txn_id] = record
        return record

    @property
    def max_lsn(self) -> int:
        return self.records[-1].lsn if self.records else 0

    def expected_snapshot(self, lsn: int) -> Dict[str, Any]:
        snapshot: Dict[str, Any] = {}
        for record in self.records:
            if record.lsn > lsn:
                break
            for mutation in record.mutations:
                if mutation.operation == "delete":
                    snapshot.pop(mutation.key, None)
                else:
                    snapshot[mutation.key] = mutation.value
        return snapshot


class ShardStore:
    def __init__(
        self,
        shard_id: str,
        generation_id: str,
        range_: KeyRange,
        endpoint: str,
        fence_epoch: int = 0,
    ):
        self.shard_id = shard_id
        self.generation_id = generation_id
        self.range = range_
        self.endpoint = endpoint
        self.fence_epoch = fence_epoch
        self.state = GenerationState.ACTIVE
        self.closed = False
        self.rows: Dict[str, List[RowVersion]] = {}
        self.wal: List[CommitRecord] = []
        self.applied_txns: Dict[str, int] = {}
        self.apply_count = 0
        self.duplicate_apply_count = 0
        self.rejected_fence_count = 0
        self.last_applied_lsn = 0

    def set_state(self, state: GenerationState) -> None:
        self.state = state

    def fence(self, epoch: int, state: GenerationState = GenerationState.READ_ONLY) -> None:
        if epoch < self.fence_epoch:
            raise ValueError("fence epoch cannot move backwards")
        self.fence_epoch = epoch
        self.state = state

    def close(self) -> None:
        self.closed = True
        self.state = GenerationState.CLOSED

    def reopen_as(self, generation_id: str, fence_epoch: int) -> "ShardStore":
        restored = ShardStore(
            self.shard_id,
            generation_id,
            self.range,
            self.endpoint,
            fence_epoch=fence_epoch,
        )
        restored.load_wal(self.wal)
        restored.state = GenerationState.RESTORED
        return restored

    def _check_client_writable(self, request_epoch: Optional[int]) -> None:
        if self.closed:
            self.rejected_fence_count += 1
            raise ShardClosedError(f"shard {self.generation_id} is closed")
        if request_epoch is not None and request_epoch < self.fence_epoch:
            self.rejected_fence_count += 1
            raise FencedRouteError(
                f"stale epoch {request_epoch} for {self.generation_id}; fence is {self.fence_epoch}"
            )
        if self.state in {GenerationState.ABORTED, GenerationState.RETIRED, GenerationState.CLOSED}:
            self.rejected_fence_count += 1
            raise FencedRouteError(f"shard generation {self.generation_id} is {self.state.value}")

    def _insert_row(self, row: RowVersion) -> bool:
        versions = self.rows.setdefault(row.key, [])
        for existing in versions:
            if existing.txn_id == row.txn_id and existing.key == row.key:
                if existing.commit_lsn == row.commit_lsn and existing.value == row.value:
                    return False
                raise ValueError(f"conflicting replay for transaction {row.txn_id} on {row.key}")
        versions.append(row)
        versions.sort(key=lambda item: (item.commit_lsn, item.txn_id))
        return True

    def commit(self, record: CommitRecord, request_epoch: Optional[int] = None) -> None:
        self._check_client_writable(request_epoch)
        if record.txn_id in self.applied_txns:
            if self.applied_txns[record.txn_id] != record.lsn:
                raise ValueError("transaction id reused with different LSN")
            self.duplicate_apply_count += 1
            return
        for mutation in record.mutations:
            if not self.range.contains(mutation.key):
                raise ValueError(f"key {mutation.key!r} outside store range {self.range}")
            inserted = self._insert_row(
                RowVersion(
                    key=mutation.key,
                    value=mutation.value,
                    commit_lsn=record.lsn,
                    txn_id=record.txn_id,
                    tombstone=mutation.operation == "delete",
                )
            )
            if not inserted:
                self.duplicate_apply_count += 1
        self.wal.append(record)
        self.applied_txns[record.txn_id] = record.lsn
        self.apply_count += 1
        self.last_applied_lsn = max(self.last_applied_lsn, record.lsn)

    def apply_remote(self, record: CommitRecord) -> bool:
        changed = False
        duplicate_rows = 0
        for mutation in record.mutations:
            if not self.range.contains(mutation.key):
                continue
            row = RowVersion(
                key=mutation.key,
                value=mutation.value,
                commit_lsn=record.lsn,
                txn_id=record.txn_id,
                tombstone=mutation.operation == "delete",
            )
            try:
                inserted = self._insert_row(row)
            except ValueError:
                duplicate_rows += 1
                inserted = False
            changed = inserted or changed
            if not inserted:
                duplicate_rows += 1
        self.duplicate_apply_count += duplicate_rows
        if changed:
            self.wal.append(record)
            self.apply_count += 1
        self.applied_txns[record.txn_id] = record.lsn
        self.last_applied_lsn = max(self.last_applied_lsn, record.lsn)
        return changed

    def load_snapshot_from(self, source: "ShardStore", lsn: int) -> int:
        copied = 0
        for key, versions in source.rows.items():
            if not self.range.contains(key):
                continue
            visible = [version for version in versions if version.commit_lsn <= lsn]
            if not visible:
                continue
            self.rows[key] = [
                RowVersion(
                    key=version.key,
                    value=version.value,
                    commit_lsn=version.commit_lsn,
                    txn_id=version.txn_id,
                    tombstone=version.tombstone,
                )
                for version in visible
            ]
            copied += len(visible)
        for record in source.wal:
            if record.lsn <= lsn:
                self.applied_txns[record.txn_id] = record.lsn
        self.last_applied_lsn = max(self.last_applied_lsn, lsn)
        return copied

    def load_wal(self, records: List[CommitRecord]) -> int:
        replayed = 0
        for record in records:
            self.apply_remote(record)
            replayed += 1
        return replayed

    def read_version_at(self, key: str, lsn: int) -> Optional[RowVersion]:
        versions = self.rows.get(key, [])
        visible = [version for version in versions if version.commit_lsn <= lsn]
        return visible[-1] if visible else None

    def read_at(self, key: str, lsn: int) -> Any:
        version = self.read_version_at(key, lsn)
        if version is None or version.tombstone:
            return None
        return version.value

    def current_snapshot(self) -> Dict[str, Any]:
        snapshot: Dict[str, Any] = {}
        for key, versions in self.rows.items():
            if not versions:
                continue
            latest = max(versions, key=lambda item: (item.commit_lsn, item.txn_id))
            if not latest.tombstone:
                snapshot[key] = latest.value
        return snapshot

    def snapshot_at(self, lsn: int) -> Dict[str, Any]:
        snapshot: Dict[str, Any] = {}
        for key in self.rows:
            value = self.read_at(key, lsn)
            if value is not None:
                snapshot[key] = value
        return snapshot

    def transaction_keys(self, txn_id: str) -> List[str]:
        return [key for key, versions in self.rows.items() if any(version.txn_id == txn_id for version in versions)]

    def checksum(self, lsn: Optional[int] = None) -> str:
        snapshot = self.current_snapshot() if lsn is None else self.snapshot_at(lsn)
        payload = json_canonical(snapshot)
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def row_count(self) -> int:
        return sum(len(versions) for versions in self.rows.values())


def json_canonical(value: Any) -> str:
    import json

    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)

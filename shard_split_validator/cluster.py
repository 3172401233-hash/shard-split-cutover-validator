from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import MemoryBudget
from .migration import DualWriteLedger, MigrationQueue, RollbackJournal
from .model import (
    CutoverConfig,
    FencedRouteError,
    LogicalClock,
    Mutation,
    ResourceLimitExceeded,
    SnapshotNotReadyError,
    SplitPhase,
    Transaction,
    GenerationState,
    ShardClosedError,
)
from .storage import CommitRecord, GlobalCommitLog, ShardStore
from .topology import Route, Topology, TopologyAuthority, TopologyCache, VersionedRouter


@dataclass
class SplitState:
    split_id: str
    split_key: str
    phase: SplitPhase
    started_at_ms: int
    left_generation_id: str
    right_generation_id: str
    snapshot_lsn: Optional[int] = None
    snapshot_at_ms: Optional[int] = None
    mirroring: bool = False
    cutover_lsn: Optional[int] = None
    cutover_version: Optional[int] = None
    cutover_at_ms: Optional[int] = None
    rollback_version: Optional[int] = None
    rollback_at_ms: Optional[int] = None
    completed_at_ms: Optional[int] = None
    rollback_reason: str = ""
    merged_parent_generation_id: Optional[str] = None


class SafeSplitCluster:
    def __init__(
        self,
        config: Optional[CutoverConfig] = None,
        seed: int = 76339,
        clock: Optional[LogicalClock] = None,
    ):
        self.config = config or CutoverConfig()
        self.seed = seed
        self.clock = clock or LogicalClock(0)
        self.rng = random.Random(seed)
        self.budget = MemoryBudget(self.config.budget_limits())

        self.parent_range = self.config.parent_range()
        self.external_range = self.config.external_range()
        self.left_range, self.right_range = self.config.child_ranges()
        parent_range = self.parent_range
        external_range = self.external_range
        self.parent_store = ShardStore(
            shard_id="parent",
            generation_id="parent-g1",
            range_=parent_range,
            endpoint="shard-parent.local:7000",
            fence_epoch=1,
        )
        self.external_store = ShardStore(
            shard_id="external",
            generation_id="external-g1",
            range_=external_range,
            endpoint="shard-external.local:7000",
            fence_epoch=1,
        )
        self.stores: Dict[str, ShardStore] = {
            self.parent_store.generation_id: self.parent_store,
            self.external_store.generation_id: self.external_store,
        }

        initial_topology = Topology(
            version=1,
            routes=(
                Route(parent_range, "parent", self.parent_store.generation_id, self.parent_store.endpoint, 1),
                Route(
                    external_range,
                    "external",
                    self.external_store.generation_id,
                    self.external_store.endpoint,
                    1,
                ),
            ),
            kind="single",
            published_at_ms=0,
            reason="initial range topology",
        )
        self.authority = TopologyAuthority(initial_topology)
        self.cache = TopologyCache(self.authority, initial_topology)
        self.router = VersionedRouter(self.cache)

        self.commit_log = GlobalCommitLog()
        self.migration_queue = MigrationQueue(self.budget)
        self.dual_writes = DualWriteLedger(self.budget)
        self.rollback_journal = RollbackJournal(self.budget)

        self.split: Optional[SplitState] = None
        self.known_keys: set = set()
        self.event_log: List[Dict[str, Any]] = []
        self.metrics: Dict[str, int] = {
            "write_attempts": 0,
            "write_committed": 0,
            "stale_route_rejections": 0,
            "stale_route_retries": 0,
            "migration_events_enqueued": 0,
            "migration_events_applied": 0,
            "migration_row_duplicates": 0,
            "snapshot_checks": 0,
            "rollbacks": 0,
            "merge_records_replayed": 0,
            "merge_duplicate_records": 0,
        }
        self._split_counter = 0
        self._event_seq = 0

    def now_ms(self) -> int:
        return self.clock.now()

    def record_event(self, event_type: str, **details: Any) -> Dict[str, Any]:
        self._event_seq += 1
        event = {
            "seq": self._event_seq,
            "at_ms": self.now_ms(),
            "type": event_type,
            **details,
        }
        self.event_log.append(event)
        return event

    def _budget_can_reserve(self, resource: str, count: int, size_bytes: int) -> bool:
        watermark = self.budget.watermarks[resource]
        return (
            watermark.count + count <= watermark.limit_count
            and watermark.bytes_used + size_bytes <= watermark.limit_bytes
        )

    def _migration_plan_for_mutations(
        self, mutations: List[Mutation]
    ) -> Optional[Tuple[List[Mutation], Tuple[str, str]]]:
        if self.split is None or not self.split.mirroring:
            return None
        parent_mutations = [mutation for mutation in mutations if self.parent_range.contains(mutation.key)]
        if not parent_mutations:
            return None
        return parent_mutations, (self.split.left_generation_id, self.split.right_generation_id)

    def submit_transaction(
        self,
        transaction: Transaction,
        router: Optional[VersionedRouter] = None,
        now_ms: Optional[int] = None,
    ) -> CommitRecord:
        router = router or self.router
        now = self.now_ms() if now_ms is None else now_ms
        self.metrics["write_attempts"] += 1

        route_groups: Dict[str, Tuple[Route, List[Mutation]]] = {}
        for mutation in transaction.mutations:
            route = router.route(mutation.key)
            if route.generation_id not in self.stores:
                raise KeyError(f"route {route.generation_id} has no local store")
            group = route_groups.setdefault(route.generation_id, (route, []))
            group[1].append(mutation)

        for generation_id, (route, _) in route_groups.items():
            self.stores[generation_id]._check_client_writable(route.fence_epoch)

        migration_plan = None
        if self.split is not None and self.split.mirroring:
            migration_plan = self._migration_plan_for_mutations(transaction.mutations)
            if migration_plan is not None:
                parent_mutations, target_generations = migration_plan
                queue_size = 128 + sum(mutation.encoded_size for mutation in parent_mutations)
                dual_size = 0
                for mutation in parent_mutations:
                    child_index = 0 if self.left_range.contains(mutation.key) else 1
                    dual_size += 128 + len(transaction.txn_id) + len(mutation.key) + len(target_generations[child_index])
                if not self._budget_can_reserve("migration_queue", 1, queue_size):
                    watermark = self.budget.watermarks["migration_queue"]
                    raise ResourceLimitExceeded(
                        "migration_queue", watermark.limit_count, watermark.count + 1
                    )
                if not self._budget_can_reserve("dual_write_state", len(parent_mutations), dual_size):
                    watermark = self.budget.watermarks["dual_write_state"]
                    raise ResourceLimitExceeded(
                        "dual_write_state",
                        watermark.limit_count,
                        watermark.count + len(parent_mutations),
                    )

        global_record = self.commit_log.append(transaction.txn_id, transaction.mutations, now)

        for generation_id, (route, mutations) in route_groups.items():
            store = self.stores[generation_id]
            group_record = CommitRecord(
                lsn=global_record.lsn,
                txn_id=transaction.txn_id,
                mutations=mutations,
                committed_at_ms=now,
                source="client",
            )
            store.commit(group_record, request_epoch=route.fence_epoch)

        self.known_keys.update(mutation.key for mutation in transaction.mutations)
        self.metrics["write_committed"] += 1

        if migration_plan is not None:
            parent_mutations, target_generations = migration_plan
            migration_record = CommitRecord(
                lsn=global_record.lsn,
                txn_id=transaction.txn_id,
                mutations=parent_mutations,
                committed_at_ms=now,
                source="cdc-migration",
            )
            lag = max(
                0,
                self.config.replication_lag_ms
                + self.rng.randint(-self.config.replication_jitter_ms // 2, self.config.replication_jitter_ms),
            )
            event = self.migration_queue.enqueue(
                migration_record,
                now,
                lag,
                target_generations,
            )
            for mutation in parent_mutations:
                child_index = 0 if self.left_range.contains(mutation.key) else 1
                target_generation = target_generations[child_index]
                dual_record = self.dual_writes.add(
                    split_id=self.split.split_id,
                    txn_id=transaction.txn_id,
                    key=mutation.key,
                    target_generation_id=target_generation,
                    lsn=global_record.lsn,
                    now_ms=now,
                )
                event.dual_record_ids.append(dual_record.record_id)
            self.metrics["migration_events_enqueued"] += 1

        return global_record

    def submit_with_stale_cache(
        self,
        transaction: Transaction,
        cache: TopologyCache,
        now_ms: Optional[int] = None,
    ) -> Tuple[CommitRecord, bool]:
        router = VersionedRouter(cache)
        try:
            record = self.submit_transaction(transaction, router=router, now_ms=now_ms)
            return record, False
        except (FencedRouteError, ShardClosedError, KeyError):
            self.metrics["stale_route_rejections"] += 1
            cache.refresh()
            self.metrics["stale_route_retries"] += 1
            record = self.submit_transaction(transaction, router=VersionedRouter(cache), now_ms=now_ms)
            return record, True

    def load_initial_data(self, key_values: List[Tuple[str, Any]], now_ms: int = 0) -> int:
        count = 0
        for index, (key, value) in enumerate(key_values):
            transaction = Transaction(
                txn_id=f"INIT-{self.seed}-{index:06d}",
                mutations=[Mutation(key=key, value=value)],
                created_at_ms=now_ms,
                kind="initial",
            )
            self.submit_transaction(transaction, now_ms=now_ms)
            count += 1
        return count

    def start_split(self, now_ms: Optional[int] = None) -> SplitState:
        if self.split is not None and self.split.phase not in {SplitPhase.ROLLED_BACK, SplitPhase.COMPLETED}:
            raise RuntimeError("a split is already active")
        now = self.now_ms() if now_ms is None else now_ms
        self._split_counter += 1
        split_id = f"SPLIT-{self.seed}-{self._split_counter:04d}"
        left_range, right_range = self.config.child_ranges()
        left_generation = f"{split_id}-L-g2"
        right_generation = f"{split_id}-R-g2"
        left_store = ShardStore(
            shard_id="parent-left",
            generation_id=left_generation,
            range_=left_range,
            endpoint="shard-left.local:7001",
            fence_epoch=0,
        )
        right_store = ShardStore(
            shard_id="parent-right",
            generation_id=right_generation,
            range_=right_range,
            endpoint="shard-right.local:7002",
            fence_epoch=0,
        )
        left_store.set_state(GenerationState.MIGRATING)
        right_store.set_state(GenerationState.MIGRATING)
        self.stores[left_generation] = left_store
        self.stores[right_generation] = right_store

        self.split = SplitState(
            split_id=split_id,
            split_key=self.config.split_key,
            phase=SplitPhase.PLANNED,
            started_at_ms=now,
            left_generation_id=left_generation,
            right_generation_id=right_generation,
        )
        self.rollback_journal.append(
            split_id=split_id,
            phase=SplitPhase.PLANNED.value,
            kind="split-started",
            at_ms=now,
            topology_version=self.authority.current.version,
            detail={
                "parent_generation": self.parent_store.generation_id,
                "left_range": left_range.canonical(),
                "right_range": right_range.canonical(),
                "split_key": self.config.split_key,
            },
        )
        self.record_event("split-started", split_id=split_id)
        return self.split

    def take_snapshot(self, now_ms: Optional[int] = None) -> Dict[str, Any]:
        if self.split is None or self.split.phase != SplitPhase.PLANNED:
            raise RuntimeError("snapshot requires a planned split")
        now = self.now_ms() if now_ms is None else now_ms
        self.split.phase = SplitPhase.SNAPSHOTTING
        snapshot_lsn = self.commit_log.max_lsn
        left = self.stores[self.split.left_generation_id]
        right = self.stores[self.split.right_generation_id]
        left_copied = left.load_snapshot_from(self.parent_store, snapshot_lsn)
        right_copied = right.load_snapshot_from(self.parent_store, snapshot_lsn)

        parent_snapshot = self.parent_store.snapshot_at(snapshot_lsn)
        mismatches: List[Dict[str, str]] = []
        for key, value in parent_snapshot.items():
            child = left if left.range.contains(key) else right
            actual = child.read_at(key, snapshot_lsn)
            if actual != value:
                mismatches.append({"key": key, "expected": repr(value), "actual": repr(actual)})
        if mismatches:
            raise AssertionError(f"initial snapshot mismatch: {mismatches[:3]}")

        self.split.snapshot_lsn = snapshot_lsn
        self.split.snapshot_at_ms = now
        self.split.phase = SplitPhase.MIRRORING
        self.split.mirroring = True
        self.metrics["snapshot_checks"] += 1
        self.rollback_journal.append(
            split_id=self.split.split_id,
            phase=self.split.phase.value,
            kind="snapshot-taken",
            at_ms=now,
            topology_version=self.authority.current.version,
            detail={
                "snapshot_lsn": snapshot_lsn,
                "left_versions_copied": left_copied,
                "right_versions_copied": right_copied,
                "parent_keys": len(parent_snapshot),
                "left_checksum": left.checksum(snapshot_lsn),
                "right_checksum": right.checksum(snapshot_lsn),
            },
        )
        self.record_event(
            "snapshot-taken",
            snapshot_lsn=snapshot_lsn,
            left_copied=left_copied,
            right_copied=right_copied,
        )
        return {
            "snapshot_lsn": snapshot_lsn,
            "left_copied": left_copied,
            "right_copied": right_copied,
            "parent_keys": len(parent_snapshot),
        }

    def apply_migration_event(self, event) -> None:
        record = event.record
        left = self.stores[self.split.left_generation_id] if self.split else None
        right = self.stores[self.split.right_generation_id] if self.split else None
        before_duplicates = self.metrics["migration_row_duplicates"]
        if left is not None:
            left.apply_remote(record)
        if right is not None:
            right.apply_remote(record)
        duplicate_delta = (
            left.duplicate_apply_count + right.duplicate_apply_count
            if left and right
            else 0
        )
        self.metrics["migration_row_duplicates"] = max(before_duplicates, duplicate_delta)
        for record_id in event.dual_record_ids:
            self.dual_writes.mark_applied(record_id, self.now_ms())
        self.metrics["migration_events_applied"] += 1

    def pump_migration(self, now_ms: Optional[int] = None, limit: Optional[int] = None) -> int:
        now = self.now_ms() if now_ms is None else now_ms
        processed = 0
        while True:
            event = self.migration_queue.pop_due(now)
            if event is None:
                break
            self.apply_migration_event(event)
            processed += 1
            if limit is not None and processed >= limit:
                break
        return processed

    def wait_catchup(self, timeout_ms: Optional[int] = None, step_ms: Optional[int] = None) -> bool:
        if self.split is None:
            return True
        timeout = self.config.catchup_timeout_ms if timeout_ms is None else timeout_ms
        step = self.config.catchup_step_ms if step_ms is None else step_ms
        deadline = self.now_ms() + timeout
        while True:
            self.pump_migration()
            if self.migration_queue.pending_count == 0 and self.dual_writes.all_applied(self.split.split_id):
                return True
            if self.now_ms() >= deadline:
                self.pump_migration()
                return (
                    self.migration_queue.pending_count == 0
                    and self.dual_writes.all_applied(self.split.split_id)
                )
            self.clock.advance(step)

    def cutover(self, now_ms: Optional[int] = None) -> Topology:
        if self.split is None:
            raise RuntimeError("no split in progress")
        if self.split.cutover_version is not None:
            raise RuntimeError("cutover already committed")
        if self.split.phase not in {SplitPhase.MIRRORING, SplitPhase.CATCHING_UP, SplitPhase.VALIDATING}:
            raise RuntimeError(f"cannot cut over from phase {self.split.phase.value}")
        now = self.now_ms() if now_ms is None else now_ms
        self.split.phase = SplitPhase.CUTTING_OVER
        cutover_lsn = self.commit_log.max_lsn
        if not self.wait_catchup():
            raise SnapshotNotReadyError(
                f"cutover barrier LSN {cutover_lsn} has not been replicated to children"
            )
        version = self.authority.current.version + 1
        left_range, right_range = self.config.child_ranges()
        left = self.stores[self.split.left_generation_id]
        right = self.stores[self.split.right_generation_id]
        topology = Topology(
            version=version,
            routes=(
                Route(left_range, left.shard_id, left.generation_id, left.endpoint, version),
                Route(right_range, right.shard_id, right.generation_id, right.endpoint, version),
                Route(
                    self.config.external_range(),
                    self.external_store.shard_id,
                    self.external_store.generation_id,
                    self.external_store.endpoint,
                    version,
                ),
            ),
            kind="split",
            published_at_ms=now,
            split_id=self.split.split_id,
            reason="atomic range split cutover with monotonic fence",
        )
        self.authority.publish(topology, expected_version=self.authority.current.version)

        self.parent_store.fence(version, GenerationState.FENCED)
        left.fence(version, GenerationState.ACTIVE)
        right.fence(version, GenerationState.ACTIVE)
        self.external_store.fence(version, GenerationState.ACTIVE)
        self.cache.update(topology)

        self.split.cutover_lsn = cutover_lsn
        self.split.cutover_version = version
        self.split.cutover_at_ms = now
        self.split.phase = SplitPhase.CUTOVER_COMMITTED
        self.split.mirroring = False
        self.rollback_journal.append(
            split_id=self.split.split_id,
            phase=self.split.phase.value,
            kind="cutover-committed",
            at_ms=now,
            topology_version=version,
            detail={
                "cutover_lsn": cutover_lsn,
                "parent_generation": self.parent_store.generation_id,
                "left_generation": left.generation_id,
                "right_generation": right.generation_id,
                "topology_fingerprint": topology.fingerprint(),
            },
        )
        self.record_event("cutover-committed", version=version, cutover_lsn=cutover_lsn)
        return topology

    def retire_parent(self, now_ms: Optional[int] = None) -> None:
        if self.split is None or self.split.cutover_version is None:
            raise RuntimeError("parent retirement requires committed cutover")
        self.wait_catchup()
        now = self.now_ms() if now_ms is None else now_ms
        if self.split.cutover_at_ms is not None and now < self.split.cutover_at_ms + self.config.parent_retention_ms:
            self.clock.set(self.split.cutover_at_ms + self.config.parent_retention_ms)
            now = self.now_ms()
        if self.parent_store.wal and self.parent_store.wal[-1].lsn > self.split.cutover_lsn:
            raise AssertionError("parent accepted a transaction after cutover barrier")
        self.parent_store.close()
        self.split.phase = SplitPhase.RETIRED
        self.rollback_journal.append(
            split_id=self.split.split_id,
            phase=self.split.phase.value,
            kind="parent-retired",
            at_ms=now,
            topology_version=self.authority.current.version,
            detail={
                "parent_generation": self.parent_store.generation_id,
                "wal_records": len(self.parent_store.wal),
                "wal_checksum": self._wal_checksum(self.parent_store.wal),
                "closed": True,
            },
        )
        self.record_event("parent-retired", parent_generation=self.parent_store.generation_id)

    def complete_split(self, now_ms: Optional[int] = None) -> None:
        if self.split is None or self.split.cutover_version is None:
            raise RuntimeError("cannot complete an uncommitted split")
        now = self.now_ms() if now_ms is None else now_ms
        self.split.phase = SplitPhase.COMPLETED
        self.split.completed_at_ms = now
        self.record_event("split-completed", elapsed_ms=now - self.split.started_at_ms)

    def rollback(self, reason: str = "injected-failure", now_ms: Optional[int] = None) -> Topology:
        if self.split is None:
            raise RuntimeError("no split to roll back")
        now = self.now_ms() if now_ms is None else now_ms
        self.split.rollback_reason = reason
        if self.split.phase in {
            SplitPhase.PLANNED,
            SplitPhase.SNAPSHOTTING,
            SplitPhase.MIRRORING,
            SplitPhase.CATCHING_UP,
            SplitPhase.VALIDATING,
            SplitPhase.CUTTING_OVER,
        }:
            return self._rollback_before_cutover(now, reason)
        if self.split.phase in {
            SplitPhase.CUTOVER_COMMITTED,
            SplitPhase.RETIRED,
            SplitPhase.COMPLETED,
        }:
            return self._rollback_after_cutover(now, reason)
        raise RuntimeError(f"rollback impossible from phase {self.split.phase.value}")

    def _rollback_before_cutover(self, now: int, reason: str) -> Topology:
        self.split.phase = SplitPhase.ROLLING_BACK
        self.split.mirroring = False
        self.pump_migration(now)
        version = self.authority.current.version + 1
        parent_range = self.config.parent_range()
        self.parent_store.fence(version, GenerationState.ACTIVE)
        self.external_store.fence(version, GenerationState.ACTIVE)
        topology = Topology(
            version=version,
            routes=(
                Route(parent_range, self.parent_store.shard_id, self.parent_store.generation_id,
                      self.parent_store.endpoint, version),
                Route(self.config.external_range(), self.external_store.shard_id,
                      self.external_store.generation_id, self.external_store.endpoint, version),
            ),
            kind="rollback-single",
            published_at_ms=now,
            split_id=self.split.split_id,
            reason=f"pre-cutover rollback: {reason}",
        )
        self.authority.publish(topology, expected_version=self.authority.current.version)
        self.cache.update(topology)
        left = self.stores[self.split.left_generation_id]
        right = self.stores[self.split.right_generation_id]
        left.set_state(GenerationState.ABORTED)
        right.set_state(GenerationState.ABORTED)
        self._finish_rollback(now, version, topology, {
            "mode": "pre-cutover",
            "reason": reason,
            "parent_generation": self.parent_store.generation_id,
            "speculative_generations": [left.generation_id, right.generation_id],
            "parent_wal_records": len(self.parent_store.wal),
        })
        return topology

    def _rollback_after_cutover(self, now: int, reason: str) -> Topology:
        self.split.phase = SplitPhase.ROLLING_BACK
        self.split.mirroring = False
        self.wait_catchup()
        version = self.authority.current.version + 1
        barrier_lsn = self.commit_log.max_lsn
        parent_range = self.config.parent_range()
        merged = ShardStore(
            shard_id=self.parent_store.shard_id,
            generation_id=f"{self.split.split_id}-parent-merged-g{version}",
            range_=parent_range,
            endpoint=self.parent_store.endpoint,
            fence_epoch=version,
        )
        parent_replayed = merged.load_wal(self.parent_store.wal)
        self.metrics["merge_records_replayed"] += parent_replayed

        child_records = 0
        duplicate_before = self.metrics["merge_duplicate_records"]
        for generation_id in (self.split.left_generation_id, self.split.right_generation_id):
            child = self.stores[generation_id]
            for record in child.wal:
                before_txns = set(merged.applied_txns)
                changed = merged.apply_remote(record)
                child_records += 1
                if not changed and record.txn_id in before_txns:
                    self.metrics["merge_duplicate_records"] += 1
        self.stores[merged.generation_id] = merged
        self.split.merged_parent_generation_id = merged.generation_id

        expected_parent = self.commit_log.expected_snapshot(barrier_lsn)
        expected_parent = {
            key: value for key, value in expected_parent.items() if parent_range.contains(key)
        }
        actual_parent = merged.current_snapshot()
        missing = sorted(set(expected_parent) - set(actual_parent))
        divergent = sorted(
            key for key in expected_parent
            if key in actual_parent and actual_parent[key] != expected_parent[key]
        )
        if missing or divergent:
            raise AssertionError(f"merge-back verification failed missing={missing[:5]} divergent={divergent[:5]}")

        self.parent_store.set_state(GenerationState.RESTORED)
        self.parent_store.closed = True
        for generation_id in (self.split.left_generation_id, self.split.right_generation_id):
            self.stores[generation_id].fence(version, GenerationState.ABORTED)
        self.external_store.fence(version, GenerationState.ACTIVE)

        topology = Topology(
            version=version,
            routes=(
                Route(parent_range, merged.shard_id, merged.generation_id, merged.endpoint, version),
                Route(self.config.external_range(), self.external_store.shard_id,
                      self.external_store.generation_id, self.external_store.endpoint, version),
            ),
            kind="rollback-merged-single",
            published_at_ms=now,
            split_id=self.split.split_id,
            reason=f"post-cutover merge-back rollback: {reason}",
        )
        self.authority.publish(topology, expected_version=self.authority.current.version)
        self.cache.update(topology)
        self._finish_rollback(now, version, topology, {
            "mode": "post-cutover-merge-back",
            "reason": reason,
            "barrier_lsn": barrier_lsn,
            "old_parent_generation": self.parent_store.generation_id,
            "merged_parent_generation": merged.generation_id,
            "parent_wal_records_replayed": parent_replayed,
            "child_wal_records_replayed": child_records,
            "duplicate_merge_records": self.metrics["merge_duplicate_records"] - duplicate_before,
            "merged_keys": len(actual_parent),
            "merged_checksum": merged.checksum(),
        })
        return topology

    def _finish_rollback(self, now: int, version: int, topology: Topology, detail: Dict[str, Any]) -> None:
        assert self.split is not None
        self.split.phase = SplitPhase.ROLLED_BACK
        self.split.rollback_version = version
        self.split.rollback_at_ms = now
        self.metrics["rollbacks"] += 1
        self.rollback_journal.append(
            split_id=self.split.split_id,
            phase=self.split.phase.value,
            kind="rollback-committed",
            at_ms=now,
            topology_version=version,
            detail=detail,
        )
        self.record_event("rollback-committed", version=version, mode=detail.get("mode"))

    def _wal_checksum(self, records: List[CommitRecord]) -> str:
        import hashlib

        digest = hashlib.sha256()
        for record in records:
            digest.update(record.fingerprint().encode("ascii"))
        return digest.hexdigest()

    def resource_report(self) -> Dict[str, Any]:
        return self.budget.report()

    def timeline(self) -> Dict[str, Optional[int]]:
        if self.split is None:
            return {}
        return {
            "started_at_ms": self.split.started_at_ms,
            "snapshot_at_ms": self.split.snapshot_at_ms,
            "cutover_at_ms": self.split.cutover_at_ms,
            "rollback_at_ms": self.split.rollback_at_ms,
            "completed_at_ms": self.split.completed_at_ms,
        }

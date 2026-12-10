import unittest

from shard_split_validator.bounded import MemoryBudget
from shard_split_validator.cluster import SafeSplitCluster
from shard_split_validator.model import (
    CutoverConfig,
    KeyRange,
    LogicalClock,
    Mutation,
    ResourceLimitExceeded,
    Transaction,
)
from shard_split_validator.storage import CommitRecord, ShardStore
from shard_split_validator.topology import Route, Topology, TopologyAuthority, TopologyCache
from shard_split_validator.verifier import verify_final_state
from shard_split_validator.verifier import verify_snapshot_at


class RangeAndTopologyTests(unittest.TestCase):
    def test_split_point_belongs_to_right_half_open_range(self):
        parent = KeyRange("key-000000", "key-010000")
        left, right = parent.split_at("key-005000")
        self.assertTrue(left.contains("key-004999"))
        self.assertFalse(left.contains("key-005000"))
        self.assertTrue(right.contains("key-005000"))
        self.assertFalse(right.contains("key-010000"))

    def test_topology_cache_rejects_older_version(self):
        config = CutoverConfig()
        initial = Topology(
            version=1,
            routes=(Route(config.parent_range(), "p", "p-g1", "p", 1),),
            kind="single",
            published_at_ms=0,
        )
        authority = TopologyAuthority(initial)
        cache = TopologyCache(authority, initial)
        newer = Topology(
            version=2,
            routes=(Route(config.parent_range(), "p", "p-g2", "p", 2),),
            kind="rollback",
            published_at_ms=1,
        )
        authority.publish(newer)
        self.assertTrue(cache.update(newer))
        older = Topology(
            version=1,
            routes=(Route(config.parent_range(), "p", "p-g1", "p", 1),),
            kind="single",
            published_at_ms=0,
        )
        self.assertFalse(cache.update(older))
        self.assertEqual(cache.version, 2)

    def test_overlapping_topology_is_rejected(self):
        with self.assertRaises(ValueError):
            Topology(
                version=1,
                routes=(
                    Route(KeyRange("a", "m"), "a", "a", "a", 1),
                    Route(KeyRange("k", "z"), "b", "b", "b", 1),
                ),
                kind="bad",
                published_at_ms=0,
            )


class BoundedResourceTests(unittest.TestCase):
    def test_count_and_byte_limits_are_enforced(self):
        budget = MemoryBudget({"queue": (2, 100)})
        budget.reserve("queue", 1, 40)
        budget.reserve("queue", 1, 40)
        with self.assertRaises(ResourceLimitExceeded):
            budget.reserve("queue", 1, 20)
        budget.release("queue", 1, 40)
        budget.reserve("queue", 1, 40)
        report = budget.report()["queue"]
        self.assertEqual(report["high_water_count"], 2)
        self.assertEqual(report["high_water_bytes"], 80)


class StorageIdempotencyTests(unittest.TestCase):
    def test_remote_replay_is_idempotent_per_transaction_key(self):
        store = ShardStore("left", "L-g2", KeyRange("key-000000", "key-005000"), "left", 2)
        record = CommitRecord(
            lsn=10,
            txn_id="TXN-DUP",
            mutations=[Mutation("key-000100", "value")],
            committed_at_ms=0,
        )
        self.assertTrue(store.apply_remote(record))
        self.assertFalse(store.apply_remote(record))
        self.assertEqual(store.current_snapshot()["key-000100"], "value")
        self.assertEqual(len(store.rows["key-000100"]), 1)

    def test_same_transaction_on_two_child_subsets_merges_without_lost_key(self):
        merged = ShardStore("parent", "P-merged", KeyRange("key-000000", "key-010000"), "parent", 3)
        left_part = CommitRecord(
            lsn=20,
            txn_id="CROSS-CHILD",
            mutations=[Mutation("key-000100", "left-value")],
            committed_at_ms=0,
        )
        right_part = CommitRecord(
            lsn=20,
            txn_id="CROSS-CHILD",
            mutations=[Mutation("key-006100", "right-value")],
            committed_at_ms=0,
        )
        merged.apply_remote(left_part)
        merged.apply_remote(right_part)
        snapshot = merged.current_snapshot()
        self.assertEqual(snapshot["key-000100"], "left-value")
        self.assertEqual(snapshot["key-006100"], "right-value")
        self.assertEqual(len(merged.rows["key-000100"]), 1)
        self.assertEqual(len(merged.rows["key-006100"]), 1)


class FencedCutoverTests(unittest.TestCase):
    def _cluster(self):
        config = CutoverConfig(
            replication_lag_ms=0,
            replication_jitter_ms=0,
            catchup_timeout_ms=1000,
            parent_retention_ms=10,
        )
        return SafeSplitCluster(config, seed=1, clock=LogicalClock(0))

    def test_stale_cache_write_is_fenced_then_retried_once(self):
        cluster = self._cluster()
        cluster.start_split(now_ms=10)
        cluster.take_snapshot(now_ms=20)
        cluster.submit_transaction(
            Transaction("PRE-CUT", [Mutation("key-000100", "pre")]), now_ms=30
        )
        cluster.pump_migration(30)
        cluster.cutover(now_ms=100)

        stale_cache = TopologyCache(cluster.authority, cluster.authority.version_for(1))
        transaction = Transaction(
            "STALE-RETRY-1", [Mutation("key-000200", "after-cutover")], created_at_ms=110
        )
        record, retried = cluster.submit_with_stale_cache(transaction, stale_cache, now_ms=110)

        self.assertTrue(retried)
        self.assertEqual(record.txn_id, "STALE-RETRY-1")
        self.assertGreaterEqual(cluster.metrics["stale_route_rejections"], 1)
        self.assertEqual(len(cluster.commit_log.records), 2)
        self.assertIn("STALE-RETRY-1", cluster.commit_log.by_txn)
        verification = verify_final_state(cluster)
        self.assertTrue(verification["ok"], msg=verification)
        self.assertEqual(cluster.authority.current.version, 2)
        self.assertEqual(
            cluster.stores[cluster.split.left_generation_id].current_snapshot()["key-000200"],
            "after-cutover",
        )

    def test_post_cutover_write_does_not_reenter_migration_queue(self):
        cluster = self._cluster()
        cluster.start_split(now_ms=10)
        cluster.take_snapshot(now_ms=20)
        cluster.cutover(now_ms=100)
        before = cluster.migration_queue.total_enqueued
        cluster.submit_transaction(
            Transaction("POST-CUT", [Mutation("key-000300", "direct-child")]), now_ms=110
        )
        self.assertEqual(cluster.migration_queue.total_enqueued, before)
        verification = verify_final_state(cluster)
        self.assertTrue(verification["ok"], msg=verification)

    def test_cutover_waits_for_barrier_before_publishing_topology(self):
        config = CutoverConfig(
            replication_lag_ms=5000,
            replication_jitter_ms=0,
            catchup_step_ms=100,
            catchup_timeout_ms=20000,
            parent_retention_ms=0,
        )
        cluster = SafeSplitCluster(config, seed=2, clock=LogicalClock(0))
        cluster.start_split(now_ms=10)
        cluster.take_snapshot(now_ms=20)
        record = cluster.submit_transaction(
            Transaction(
                "BARRIER-PRE-CUT",
                [
                    Mutation("key-000100", "left-barrier"),
                    Mutation("key-006100", "right-barrier"),
                ],
                created_at_ms=100,
            ),
            now_ms=100,
        )
        self.assertEqual(cluster.migration_queue.pending_count, 1)

        topology = cluster.cutover(now_ms=200)

        self.assertEqual(cluster.split.cutover_lsn, record.lsn)
        self.assertEqual(cluster.clock.now(), 5100)
        self.assertEqual(cluster.migration_queue.pending_count, 0)
        self.assertTrue(cluster.dual_writes.all_applied(cluster.split.split_id))
        snapshot = verify_snapshot_at(
            cluster,
            cluster.split.cutover_lsn,
            topology,
            "immediate-cutover-barrier",
        )
        self.assertTrue(snapshot["ok"], msg=snapshot)
        final = verify_final_state(cluster)
        self.assertTrue(final["ok"], msg=final)


if __name__ == "__main__":
    unittest.main()

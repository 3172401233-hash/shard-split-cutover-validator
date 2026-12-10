from __future__ import annotations

import dataclasses
from typing import Any, Dict, List, Optional

from .baseline import run_legacy_campaign
from .cluster import SafeSplitCluster
from .model import CutoverConfig, LogicalClock, Mutation, ResourceLimitExceeded, Transaction
from .migration import MigrationQueue
from .storage import CommitRecord
from .topology import TopologyCache
from .verifier import stale_topology_probe, verify_final_state, verify_snapshot_at
from .workload import generate_workload, parent_key


def quick_config() -> CutoverConfig:
    return CutoverConfig(
        initial_parent_keys=56,
        initial_external_keys=14,
        workload_transactions=140,
        workload_start_ms=1000,
        workload_duration_ms=3200,
        cross_boundary_ratio=0.22,
        cross_external_ratio=0.20,
        delete_ratio=0.08,
        replication_lag_ms=500,
        replication_jitter_ms=240,
        cutover_at_ms=2400,
        catchup_timeout_ms=5000,
        parent_retention_ms=250,
        max_migration_events=2048,
        max_migration_bytes=8 * 1024 * 1024,
        max_dual_write_records=4096,
        max_dual_write_bytes=12 * 1024 * 1024,
        max_rollback_records=128,
        max_rollback_bytes=2 * 1024 * 1024,
        benchmark_operations=40000,
        benchmark_route_operations=60000,
    )


def build_cluster(config: CutoverConfig, seed: int):
    clock = LogicalClock(0)
    cluster = SafeSplitCluster(config, seed=seed, clock=clock)
    plan = generate_workload(config, seed)
    cluster.load_initial_data(plan.initial_parent + plan.initial_external, now_ms=0)
    return cluster, plan


def _timing_report(cluster: SafeSplitCluster) -> Dict[str, Any]:
    timeline = cluster.timeline()
    terminal = timeline.get("completed_at_ms") or timeline.get("rollback_at_ms") or timeline.get("cutover_at_ms")
    started = timeline.get("started_at_ms", 0)
    elapsed = None if terminal is None else max(0, terminal - started)
    return {
        "started_at_ms": started,
        "terminal_at_ms": terminal,
        "elapsed_ms": elapsed,
        "deadline_ms": cluster.config.split_deadline_ms,
        "passed": elapsed is not None and elapsed <= cluster.config.split_deadline_ms,
    }


def _snapshot_samples(cluster: SafeSplitCluster, count: int = 10) -> List[Dict[str, Any]]:
    lsns = [record.lsn for record in cluster.commit_log.records]
    if not lsns:
        return []
    step = max(1, len(lsns) // count)
    selected = lsns[::step][:count]
    return [
        verify_snapshot_at(cluster, lsn, cluster.authority.current, f"mvcc-sample-{lsn}")
        for lsn in selected
    ]


def run_happy_path(seed: int, config: Optional[CutoverConfig] = None) -> Dict[str, Any]:
    cfg = config or dataclasses.replace(
        CutoverConfig(),
        cutover_at_ms=4300,
        workload_duration_ms=5200,
    )
    cluster, plan = build_cluster(cfg, seed)
    cluster.clock.set(800)
    cluster.start_split()
    cluster.clock.set(900)
    snapshot_manifest = cluster.take_snapshot()

    cutover_done = False
    stale_attempts: List[Dict[str, Any]] = []
    immediate_cutover_snapshot: Optional[Dict[str, Any]] = None
    for index, transaction in enumerate(plan.all_transactions):
        cluster.clock.set(max(cluster.now_ms(), transaction.created_at_ms))
        cluster.pump_migration()
        if not cutover_done and transaction.created_at_ms >= cfg.cutover_at_ms:
            cluster.pump_migration()
            cutover_topology = cluster.cutover(cfg.cutover_at_ms)
            cutover_done = True
            immediate_cutover_snapshot = verify_snapshot_at(
                cluster,
                cluster.split.cutover_lsn,
                cutover_topology,
                "immediate-cutover-barrier",
            )
        if cutover_done and index % 71 == 0:
            stale_cache = TopologyCache(cluster.authority, cluster.authority.version_for(1))
            _, retried = cluster.submit_with_stale_cache(transaction, stale_cache)
            stale_attempts.append({"index": index, "cache_version": 1, "retried_after_fence": retried})
        else:
            cluster.submit_transaction(transaction)
        cluster.pump_migration()

    caught_up = cluster.wait_catchup()
    cutover_snapshot = verify_snapshot_at(
        cluster, cluster.split.cutover_lsn, cluster.authority.current, "cutover-barrier"
    )
    sample_snapshots = _snapshot_samples(cluster)
    stale_probe = stale_topology_probe(
        cluster, TopologyCache(cluster.authority, cluster.authority.version_for(1))
    )

    cluster.clock.set(max(cluster.now_ms(), cluster.split.cutover_at_ms + cfg.parent_retention_ms))
    cluster.retire_parent()
    cluster.complete_split()
    final = verify_final_state(cluster)
    timing = _timing_report(cluster)

    snapshot_ok = cutover_snapshot["ok"] and all(item["ok"] for item in sample_snapshots)
    immediate_ok = bool(immediate_cutover_snapshot and immediate_cutover_snapshot["ok"])
    stale_ok = all(item["ok"] for item in [stale_probe]) and all(item["retried_after_fence"] for item in stale_attempts)
    passed = bool(
        cutover_done
        and caught_up
        and immediate_ok
        and snapshot_ok
        and stale_ok
        and final["ok"]
        and timing["passed"]
    )
    return {
        "name": "happy-path-cutover",
        "seed": seed,
        "passed": passed,
        "snapshot_manifest": snapshot_manifest,
        "catch_up_complete": caught_up,
        "cutover_snapshot": cutover_snapshot,
        "immediate_cutover_snapshot": immediate_cutover_snapshot,
        "sample_snapshot_count": len(sample_snapshots),
        "sample_snapshots_ok": all(item["ok"] for item in sample_snapshots),
        "stale_attempts": stale_attempts,
        "stale_probe": stale_probe,
        "timing": timing,
        "final_verification": final,
        "rollback_records": cluster.rollback_journal.report(),
    }


def run_rollback_before_cutover(seed: int, config: Optional[CutoverConfig] = None) -> Dict[str, Any]:
    cfg = config or CutoverConfig()
    cluster, plan = build_cluster(cfg, seed)
    cluster.clock.set(800)
    cluster.start_split()
    cluster.clock.set(900)
    cluster.take_snapshot()

    rollback_at_ms = 3600
    rollback_done = False
    for index, transaction in enumerate(plan.all_transactions):
        cluster.clock.set(max(cluster.now_ms(), transaction.created_at_ms))
        cluster.pump_migration()
        if not rollback_done and transaction.created_at_ms >= rollback_at_ms:
            cluster.pump_migration()
            topology = cluster.rollback(
                "replication lag and stale topology cache", now_ms=rollback_at_ms
            )
            rollback_done = True
            rollback_version = topology.version
        cluster.submit_transaction(transaction)
        cluster.pump_migration()

    caught_up = cluster.wait_catchup()
    snapshot = verify_snapshot_at(
        cluster, cluster.split.snapshot_lsn, cluster.authority.current, "pre-cutover-rollback-snapshot"
    )
    stale_probe = stale_topology_probe(
        cluster, TopologyCache(cluster.authority, cluster.authority.version_for(1))
    )
    final = verify_final_state(cluster)
    timing = _timing_report(cluster)
    passed = bool(
        rollback_done
        and caught_up
        and snapshot["ok"]
        and stale_probe["ok"]
        and final["ok"]
        and timing["passed"]
        and cluster.authority.current.kind == "rollback-single"
        and cluster.authority.current.version == 2
    )
    return {
        "name": "rollback-before-cutover",
        "seed": seed,
        "passed": passed,
        "rollback_at_ms": rollback_at_ms,
        "rollback_version": 2,
        "catch_up_complete": caught_up,
        "snapshot": snapshot,
        "stale_probe": stale_probe,
        "timing": timing,
        "final_verification": final,
        "rollback_records": cluster.rollback_journal.report(),
    }


def run_rollback_after_cutover(seed: int, config: Optional[CutoverConfig] = None) -> Dict[str, Any]:
    cfg = config or dataclasses.replace(
        CutoverConfig(),
        cutover_at_ms=3000,
        workload_duration_ms=5200,
    )
    cluster, plan = build_cluster(cfg, seed)
    cluster.clock.set(800)
    cluster.start_split()
    cluster.clock.set(900)
    cluster.take_snapshot()

    cutover_done = False
    stale_attempts: List[Dict[str, Any]] = []
    immediate_cutover_snapshot: Optional[Dict[str, Any]] = None
    for index, transaction in enumerate(plan.all_transactions):
        cluster.clock.set(max(cluster.now_ms(), transaction.created_at_ms))
        cluster.pump_migration()
        if not cutover_done and transaction.created_at_ms >= cfg.cutover_at_ms:
            cluster.pump_migration()
            cutover_topology = cluster.cutover(cfg.cutover_at_ms)
            cutover_done = True
            immediate_cutover_snapshot = verify_snapshot_at(
                cluster,
                cluster.split.cutover_lsn,
                cutover_topology,
                "immediate-cutover-barrier",
            )
        if cutover_done and index % 61 == 0:
            stale_cache = TopologyCache(cluster.authority, cluster.authority.version_for(1))
            _, retried = cluster.submit_with_stale_cache(transaction, stale_cache)
            stale_attempts.append({"index": index, "cache_version": 1, "retried_after_fence": retried})
        else:
            cluster.submit_transaction(transaction)
        cluster.pump_migration()

    caught_up_before_retire = cluster.wait_catchup()
    cutover_snapshot_before_rollback = verify_snapshot_at(
        cluster, cluster.split.cutover_lsn, cluster.authority.current, "post-cutover-barrier"
    )
    cluster.retire_parent()
    parent_closed = cluster.parent_store.closed

    rollback_topology = cluster.rollback("rollback after old parent closed during replication lag")
    rollback_record = cluster.rollback_journal.latest("rollback-committed")
    barrier_lsn = int(rollback_record.detail["barrier_lsn"]) if rollback_record else cluster.commit_log.max_lsn
    barrier_snapshot = verify_snapshot_at(
        cluster, barrier_lsn, rollback_topology, "post-rollback-merge-barrier"
    )
    cutover_lsn_snapshot = verify_snapshot_at(
        cluster, cluster.split.cutover_lsn, rollback_topology, "post-rollback-cutover-lsn"
    )

    post_rollback_transactions = 60
    for index in range(post_rollback_transactions):
        transaction = Transaction(
            txn_id=f"POST-ROLLBACK-{seed}-{index:04d}",
            mutations=[Mutation(parent_key(7000 + (index * 37) % 2500), f"post-rollback-{index}")],
            created_at_ms=cluster.now_ms(),
            kind="post-rollback-write",
        )
        cluster.submit_transaction(transaction)

    stale_v1 = stale_topology_probe(
        cluster, TopologyCache(cluster.authority, cluster.authority.version_for(1))
    )
    stale_v2 = stale_topology_probe(
        cluster, TopologyCache(cluster.authority, cluster.authority.version_for(2))
    )
    final = verify_final_state(cluster)
    timing = _timing_report(cluster)
    stale_ok = stale_v1["ok"] and stale_v2["ok"] and all(item["retried_after_fence"] for item in stale_attempts)
    passed = bool(
        cutover_done
        and caught_up_before_retire
        and parent_closed
        and bool(immediate_cutover_snapshot and immediate_cutover_snapshot["ok"])
        and rollback_topology.kind == "rollback-merged-single"
        and barrier_snapshot["ok"]
        and cutover_lsn_snapshot["ok"]
        and stale_ok
        and final["ok"]
        and timing["passed"]
    )
    return {
        "name": "rollback-after-cutover-closed-parent",
        "seed": seed,
        "passed": passed,
        "catch_up_before_retire": caught_up_before_retire,
        "parent_closed_before_rollback": parent_closed,
        "rollback_topology_version": rollback_topology.version,
        "rollback_detail": rollback_record.detail if rollback_record else {},
        "cutover_snapshot": cutover_snapshot_before_rollback,
        "immediate_cutover_snapshot": immediate_cutover_snapshot,
        "barrier_snapshot": barrier_snapshot,
        "cutover_lsn_snapshot_after_merge": cutover_lsn_snapshot,
        "post_rollback_transactions": post_rollback_transactions,
        "stale_attempts": stale_attempts,
        "stale_probes": [stale_v1, stale_v2],
        "timing": timing,
        "final_verification": final,
        "rollback_records": cluster.rollback_journal.report(),
    }


def run_bounds_pressure(seed: int, config: Optional[CutoverConfig] = None) -> Dict[str, Any]:
    cfg = config or CutoverConfig(
        max_migration_events=64,
        max_migration_bytes=1_000_000,
        max_dual_write_records=64,
        max_dual_write_bytes=1_000_000,
        max_rollback_records=8,
        max_rollback_bytes=200_000,
    )
    cluster = SafeSplitCluster(cfg, seed=seed, clock=LogicalClock(0))
    cluster.start_split(now_ms=100)
    cluster.take_snapshot(now_ms=200)

    queue_error: Optional[str] = None
    for index in range(cfg.max_migration_events + 1):
        record = CommitRecord(
            lsn=5000 + index,
            txn_id=f"BOUND-QUEUE-{seed}-{index:04d}",
            mutations=[Mutation(parent_key(index % 10000), f"queue-bound-{index}")],
            committed_at_ms=200,
        )
        try:
            cluster.migration_queue.enqueue(record, 200, 1000, ("left", "right"))
        except ResourceLimitExceeded as exc:
            queue_error = exc.code
            break

    cluster.clock.set(2000)
    drained = cluster.pump_migration(2000)

    dual_error: Optional[str] = None
    for index in range(cfg.max_dual_write_records + 1):
        try:
            cluster.dual_writes.add(
                split_id=cluster.split.split_id,
                txn_id=f"BOUND-DUAL-{index}",
                key=parent_key(index % 10000),
                target_generation_id="left",
                lsn=index,
                now_ms=200,
            )
        except ResourceLimitExceeded as exc:
            dual_error = exc.code
            break
    cluster.dual_writes.clear()

    rollback_error: Optional[str] = None
    for index in range(cfg.max_rollback_records + 1):
        try:
            cluster.rollback_journal.append(
                split_id=cluster.split.split_id,
                phase="bounds",
                kind="bound-probe",
                at_ms=200,
                topology_version=1,
                detail={"index": index},
            )
        except ResourceLimitExceeded as exc:
            rollback_error = exc.code
            break

    bounds = cluster.resource_report()
    passed = bool(
        queue_error == "resource_limit_exceeded"
        and dual_error == "resource_limit_exceeded"
        and rollback_error == "resource_limit_exceeded"
        and drained == cfg.max_migration_events
        and bounds["migration_queue"]["high_water_count"] <= cfg.max_migration_events
        and bounds["dual_write_state"]["high_water_count"] <= cfg.max_dual_write_records
        and bounds["rollback_records"]["high_water_count"] <= cfg.max_rollback_records
    )
    return {
        "name": "bounded-memory-pressure",
        "seed": seed,
        "passed": passed,
        "queue_limit_enforced": queue_error,
        "dual_limit_enforced": dual_error,
        "rollback_limit_enforced": rollback_error,
        "queue_events_drained": drained,
        "resource_bounds": bounds,
    }


def run_legacy_comparison(seed: int, quick: bool = False) -> Dict[str, Any]:
    if quick:
        config = dataclasses.replace(
            quick_config(),
            cutover_at_ms=1800,
            workload_duration_ms=2600,
        )
    else:
        config = dataclasses.replace(
            CutoverConfig(),
            cutover_at_ms=4200,
            workload_duration_ms=5200,
        )
    return run_legacy_campaign(seed, config)


def run_all_scenarios(seed: int, quick: bool = False) -> Dict[str, Any]:
    base_config = quick_config() if quick else None
    scenarios = [
        run_happy_path(seed, base_config if quick else None),
        run_rollback_before_cutover(seed, base_config),
        run_rollback_after_cutover(seed, base_config if quick else None),
        run_bounds_pressure(seed),
    ]
    legacy = run_legacy_comparison(seed, quick=quick)
    safe_passed = all(scenario["passed"] for scenario in scenarios)
    legacy_triggers_failure = legacy["violation_count"] > 0
    return {
        "seed": seed,
        "quick": quick,
        "passed": safe_passed and legacy_triggers_failure,
        "safe_scenarios": scenarios,
        "legacy_comparison": legacy,
    }

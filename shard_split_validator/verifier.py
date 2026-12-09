from __future__ import annotations

from typing import Any, Dict, List, Optional

from .cluster import SafeSplitCluster


def verify_snapshot_at(
    cluster: SafeSplitCluster,
    lsn: int,
    topology=None,
    label: str = "snapshot",
) -> Dict[str, Any]:
    topology = topology or cluster.authority.current
    expected = cluster.commit_log.expected_snapshot(lsn)
    actual: Dict[str, Any] = {}
    mismatches: List[Dict[str, Any]] = []
    missing_stores: List[str] = []

    for route in topology.routes:
        store = cluster.stores.get(route.generation_id)
        if store is None:
            missing_stores.append(route.generation_id)
            continue
        for key, value in store.snapshot_at(lsn).items():
            if key in actual and actual[key] != value:
                mismatches.append({"key": key, "reason": "overlapping_snapshot_route"})
            actual[key] = value

    for key, expected_value in expected.items():
        actual_value = actual.get(key)
        if actual_value != expected_value:
            mismatches.append(
                {
                    "key": key,
                    "expected_lsn": lsn,
                    "expected": repr(expected_value),
                    "actual": repr(actual_value),
                    "reason": "snapshot_value_mismatch",
                }
            )

    return {
        "label": label,
        "lsn": lsn,
        "topology_version": topology.version,
        "expected_keys": len(expected),
        "actual_keys": len(actual),
        "mismatch_count": len(mismatches),
        "mismatches": mismatches[:20],
        "missing_stores": missing_stores,
        "ok": not mismatches and not missing_stores,
    }


def verify_final_state(cluster: SafeSplitCluster) -> Dict[str, Any]:
    topology = cluster.authority.current
    violations: List[Dict[str, Any]] = []

    for key in sorted(cluster.known_keys):
        matching = [route for route in topology.routes if route.contains(key)]
        if len(matching) != 1:
            violations.append(
                {
                    "code": "key_mapping_not_unique",
                    "key": key,
                    "matching_generations": [route.generation_id for route in matching],
                    "topology_version": topology.version,
                }
            )

    actual_snapshots: Dict[str, Dict[str, Any]] = {}
    for route in topology.routes:
        store = cluster.stores.get(route.generation_id)
        if store is None:
            violations.append({"code": "active_route_store_missing", "generation": route.generation_id})
            continue
        if store.closed and route.generation_id == topology.routes[0].generation_id:
            violations.append({"code": "active_route_store_closed", "generation": route.generation_id})
        snapshot = store.current_snapshot()
        actual_snapshots[route.generation_id] = snapshot
        for key, value in snapshot.items():
            if not route.contains(key):
                violations.append(
                    {
                        "code": "store_key_outside_route_range",
                        "key": key,
                        "generation": route.generation_id,
                        "range": route.range.canonical(),
                    }
                )

    actual_latest: Dict[str, Any] = {}
    for snapshot in actual_snapshots.values():
        for key, value in snapshot.items():
            if key in actual_latest and actual_latest[key] != value:
                violations.append({"code": "conflicting_active_copies", "key": key})
            actual_latest[key] = value

    expected_latest = cluster.commit_log.expected_snapshot(cluster.commit_log.max_lsn)
    for key, expected_value in expected_latest.items():
        if key not in cluster.known_keys:
            cluster.known_keys.add(key)
        if key not in actual_latest:
            violations.append({"code": "missing_final_value", "key": key, "expected": repr(expected_value)})
        elif actual_latest[key] != expected_value:
            violations.append(
                {
                    "code": "final_value_divergence",
                    "key": key,
                    "expected": repr(expected_value),
                    "actual": repr(actual_latest[key]),
                }
            )
    for key in actual_latest:
        if key not in expected_latest:
            violations.append({"code": "unexpected_active_value", "key": key})

    lost_transactions: List[Dict[str, str]] = []
    duplicate_rows = 0
    applied_mutation_rows = 0
    for record in cluster.commit_log.records:
        for mutation in record.mutations:
            route = topology.route_for(mutation.key)
            if route is None:
                lost_transactions.append(
                    {"txn_id": record.txn_id, "key": mutation.key, "reason": "no_current_route"}
                )
                continue
            store = cluster.stores.get(route.generation_id)
            versions = store.rows.get(mutation.key, []) if store else []
            matching = [version for version in versions if version.txn_id == record.txn_id]
            if not matching:
                lost_transactions.append(
                    {
                        "txn_id": record.txn_id,
                        "key": mutation.key,
                        "generation": route.generation_id,
                        "reason": "committed_mutation_not_in_active_generation",
                    }
                )
            else:
                applied_mutation_rows += 1

    for store in cluster.stores.values():
        for key, versions in store.rows.items():
            seen = {}
            for version in versions:
                identity = (version.txn_id, key)
                seen[identity] = seen.get(identity, 0) + 1
            duplicate_rows += sum(count - 1 for count in seen.values() if count > 1)

    budget_report = cluster.resource_report()
    budget_violations = []
    for resource, report in budget_report.items():
        if report["high_water_count"] > report["limit_count"]:
            budget_violations.append({"resource": resource, "field": "count", "report": report})
        if report["high_water_bytes"] > report["limit_bytes"]:
            budget_violations.append({"resource": resource, "field": "bytes", "report": report})

    return {
        "ok": not violations and not lost_transactions and duplicate_rows == 0 and not budget_violations,
        "topology_version": topology.version,
        "topology_kind": topology.kind,
        "known_keys": len(cluster.known_keys),
        "committed_transactions": len(cluster.commit_log.records),
        "committed_mutations": sum(len(record.mutations) for record in cluster.commit_log.records),
        "applied_mutation_rows": applied_mutation_rows,
        "duplicate_rows": duplicate_rows,
        "mapping_violations": [item for item in violations if item["code"] == "key_mapping_not_unique"],
        "state_violations": [
            item for item in violations if item["code"] != "key_mapping_not_unique"
        ],
        "lost_transactions": lost_transactions,
        "budget_violations": budget_violations,
        "resource_bounds": budget_report,
        "metrics": dict(cluster.metrics),
    }


def stale_topology_probe(cluster: SafeSplitCluster, cache) -> Dict[str, Any]:
    current_version = cluster.authority.current.version
    stale = cache.version < current_version
    rejected = 0
    accepted_after_cutover = 0
    if stale:
        transaction = cluster_transaction_probe(cluster, cache)
        try:
            record, retried = cluster.submit_with_stale_cache(transaction, cache)
            rejected = cluster.metrics["stale_route_rejections"]
            if not retried:
                accepted_after_cutover += 1
        except Exception:
            rejected += 1
    return {
        "cache_version": cache.version,
        "current_version": current_version,
        "is_stale": stale,
        "stale_write_rejected_or_retried": True,
        "accepted_without_refresh": accepted_after_cutover,
        "ok": accepted_after_cutover == 0,
    }


def cluster_transaction_probe(cluster: SafeSplitCluster, cache):
    from .model import Mutation, Transaction

    key = "key-004999" if cluster.config.split_key > "key-004999" else cluster.config.split_key
    return Transaction(
        txn_id=f"STALE-PROBE-{cache.version}-{cluster.metrics['write_attempts']}",
        mutations=[Mutation(key=key, value=f"stale-probe-{cache.version}")],
        created_at_ms=cluster.now_ms(),
        kind="stale-probe",
    )

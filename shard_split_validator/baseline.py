from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .model import CutoverConfig, Mutation, Transaction
from .workload import generate_workload, parent_key


@dataclass
class LegacyReplicationEvent:
    available_at_ms: int
    key: str
    value: Any
    target: str
    txn_id: str


class LegacySplitCampaign:
    def __init__(self, config: CutoverConfig, seed: int):
        self.config = config
        self.seed = seed
        self.plan = generate_workload(config, seed)
        self.parent: Dict[str, Any] = {}
        self.left: Dict[str, Any] = {}
        self.right: Dict[str, Any] = {}
        self.external: Dict[str, Any] = {}
        self.pending_replication: List[LegacyReplicationEvent] = []
        self.routing_decisions: List[Dict[str, Any]] = []
        self.parent_only_after_cutover: List[Dict[str, str]] = []
        self.cutover_snapshot_gaps: List[Dict[str, str]] = []
        self.phase = "initial"
        self.snapshot_copied = False
        self.cutover_done = False
        self.parent_closed = False
        self.rollback_done = False
        self.cutover_at = config.cutover_at_ms
        self.close_at = self.cutover_at + 1200
        self.rollback_at = self.cutover_at + 3200
        self.end_at = self.rollback_at + 1200
        self.stats = {
            "transactions": 0,
            "stale_parent_routes_after_cutover": 0,
            "stale_split_routes_after_rollback": 0,
            "writes_to_closed_parent": 0,
            "early_child_reads": 0,
            "replication_events_deferred": 0,
        }

    def target_child(self, key: str) -> Optional[Dict[str, Any]]:
        left_range, right_range = self.config.child_ranges()
        if left_range.contains(key):
            return self.left
        if right_range.contains(key):
            return self.right
        return None

    def flush_replication(self, now_ms: int) -> int:
        remaining: List[LegacyReplicationEvent] = []
        flushed = 0
        for event in self.pending_replication:
            if event.available_at_ms <= now_ms:
                target = self.left if event.target == "left" else self.right
                target[event.key] = event.value
                flushed += 1
            else:
                remaining.append(event)
        self.pending_replication = remaining
        return flushed

    def ensure_phase(self, now_ms: int) -> None:
        self.flush_replication(now_ms)
        if now_ms >= 700 and not self.snapshot_copied:
            for key, value in self.plan.initial_parent:
                child = self.target_child(key)
                if child is not None:
                    child[key] = value
            for key, value in self.plan.initial_external:
                self.external[key] = value
            self.snapshot_copied = True
            self.phase = "mirroring"

        if now_ms >= self.cutover_at and not self.cutover_done:
            self.cutover_done = True
            self.phase = "split-active"
            self.stats["early_child_reads"] += 1
            self._record_cutover_snapshot_gaps(now_ms)

        if now_ms >= self.close_at and not self.parent_closed:
            self.parent_closed = True
            self.phase = "parent-closed"

        if now_ms >= self.rollback_at and not self.rollback_done:
            self.rollback_done = True
            self.phase = "rolled-back-naive"

    def apply_mutation(self, mutation: Mutation, store: Dict[str, Any]) -> None:
        store[mutation.key] = None if mutation.operation == "delete" else mutation.value

    def _record_cutover_snapshot_gaps(self, now_ms: int) -> None:
        for key in self.parent:
            child = self.target_child(key)
            if child is not None and key not in child:
                self.cutover_snapshot_gaps.append(
                    {"key": key, "at_ms": now_ms, "reason": "replication_not_barriered"}
                )

    def route_for_txn(self, transaction: Transaction, index: int, now_ms: int) -> str:
        if transaction.kind == "legacy-stale-parent":
            return "parent"
        if transaction.kind == "legacy-stale-split-after-rollback":
            return "children"
        if self.rollback_done and index % 19 == 0:
            return "children"
        if self.cutover_done and not self.rollback_done and index % 23 == 0:
            return "parent"
        if self.rollback_done:
            return "parent"
        if self.cutover_done:
            return "children"
        return "parent"

    def process_transaction(self, transaction: Transaction, index: int) -> None:
        self.ensure_phase(transaction.created_at_ms)
        route = self.route_for_txn(transaction, index, transaction.created_at_ms)
        self.stats["transactions"] += 1
        self.routing_decisions.append(
            {
                "txn_id": transaction.txn_id,
                "at_ms": transaction.created_at_ms,
                "route": route,
                "phase": self.phase,
            }
        )

        if self.cutover_done and not self.rollback_done and route == "parent":
            self.stats["stale_parent_routes_after_cutover"] += 1
        if self.rollback_done and route == "children":
            self.stats["stale_split_routes_after_rollback"] += 1

        for mutation in transaction.mutations:
            if self.config.external_range().contains(mutation.key):
                self.apply_mutation(mutation, self.external)
                continue
            child_store = self.target_child(mutation.key)
            if route == "parent":
                self.apply_mutation(mutation, self.parent)
                if self.parent_closed:
                    self.stats["writes_to_closed_parent"] += 1
                if self.cutover_done and not self.rollback_done:
                    self.parent_only_after_cutover.append(
                        {"txn_id": transaction.txn_id, "key": mutation.key}
                    )
                elif not self.cutover_done and child_store is not None:
                    target_name = "left" if self.config.child_ranges()[0].contains(mutation.key) else "right"
                    self.pending_replication.append(
                        LegacyReplicationEvent(
                            available_at_ms=transaction.created_at_ms + self.config.replication_lag_ms,
                            key=mutation.key,
                            value=None if mutation.operation == "delete" else mutation.value,
                            target=target_name,
                            txn_id=transaction.txn_id,
                        )
                    )
                    self.stats["replication_events_deferred"] += 1
            elif route == "children" and child_store is not None:
                self.apply_mutation(mutation, child_store)

    def inject_fault_transactions(self) -> List[Transaction]:
        injected: List[Transaction] = []
        for index in range(90):
            at_ms = self.cutover_at + 120 + index * 24
            key_index = 100 + (index * 37) % 9800
            injected.append(
                Transaction(
                    txn_id=f"LEGACY-STALE-PARENT-{self.seed}-{index:03d}",
                    mutations=[Mutation(parent_key(key_index), f"legacy-closed-parent-{index}")],
                    created_at_ms=at_ms,
                    kind="legacy-stale-parent",
                )
            )
        for index in range(45):
            at_ms = self.rollback_at + 80 + index * 28
            key_index = 5000 + (index * 41) % 4999
            injected.append(
                Transaction(
                    txn_id=f"LEGACY-STALE-SPLIT-{self.seed}-{index:03d}",
                    mutations=[Mutation(parent_key(key_index), f"legacy-stale-child-{index}")],
                    created_at_ms=at_ms,
                    kind="legacy-stale-split-after-rollback",
                )
            )
        return injected

    def run(self) -> Dict[str, Any]:
        transactions = self.plan.all_transactions + self.inject_fault_transactions()
        transactions.sort(key=lambda item: (item.created_at_ms, item.txn_id))
        for index, transaction in enumerate(transactions):
            self.process_transaction(transaction, index)

        self.ensure_phase(self.end_at)
        self.flush_replication(self.end_at)

        both_ranges: List[Dict[str, str]] = []
        conflicting: List[Dict[str, str]] = []
        closed_parent_only: List[Dict[str, str]] = []
        for key, parent_value in self.parent.items():
            child = self.target_child(key)
            if child is None or key not in child:
                continue
            both_ranges.append({"key": key, "parent": repr(parent_value), "child": repr(child[key])})
            if parent_value != child[key]:
                conflicting.append({"key": key, "parent": repr(parent_value), "child": repr(child[key])})

        for item in self.parent_only_after_cutover:
            key = item["key"]
            child = self.target_child(key)
            if child is not None and key not in child and key in self.parent:
                closed_parent_only.append(
                    {
                        "txn_id": item["txn_id"],
                        "key": key,
                        "generation": "closed-parent-g1",
                    }
                )

        snapshot_gaps = self.cutover_snapshot_gaps

        violation_count = (
            len(both_ranges)
            + len(conflicting)
            + len(closed_parent_only)
            + self.stats["stale_parent_routes_after_cutover"]
            + self.stats["stale_split_routes_after_rollback"]
            + len(snapshot_gaps)
        )
        return {
            "name": "legacy-naive-split",
            "seed": self.seed,
            "unsafe_plane": True,
            "violation_count": violation_count,
            "ok": False,
            "counts": {
                "transactions_processed": self.stats["transactions"],
                "keys_in_parent": len(self.parent),
                "keys_in_left": len(self.left),
                "keys_in_right": len(self.right),
                "duplicate_keys_in_both_ranges": len(both_ranges),
                "conflicting_duplicate_keys": len(conflicting),
                "confirmed_txns_only_on_closed_parent": len(closed_parent_only),
                "stale_parent_overrides_after_cutover": self.stats["stale_parent_routes_after_cutover"],
                "stale_split_overrides_after_rollback": self.stats["stale_split_routes_after_rollback"],
                "writes_to_closed_parent": self.stats["writes_to_closed_parent"],
                "snapshot_gaps_at_cutover": len(snapshot_gaps),
                "pending_replication_at_end": len(self.pending_replication),
            },
            "examples": {
                "both_ranges": both_ranges[:8],
                "conflicting": conflicting[:8],
                "closed_parent_only": closed_parent_only[:8],
                "snapshot_gaps": snapshot_gaps[:8],
            },
        }


def run_legacy_campaign(seed: int = 76339, config: Optional[CutoverConfig] = None) -> Dict[str, Any]:
    campaign = LegacySplitCampaign(config or CutoverConfig(), seed)
    return campaign.run()

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import List, Tuple

from .model import CutoverConfig, Mutation, Transaction


def parent_key(index: int) -> str:
    return f"key-{index:06d}"


def external_key(index: int) -> str:
    return f"ext-{index:06d}"


@dataclass
class WorkloadPlan:
    seed: int
    initial_parent: List[Tuple[str, str]]
    initial_external: List[Tuple[str, str]]
    transactions: List[Transaction]
    boundary_transactions: List[Transaction]

    @property
    def all_transactions(self) -> List[Transaction]:
        return sorted(
            self.transactions + self.boundary_transactions,
            key=lambda transaction: (transaction.created_at_ms, transaction.txn_id),
        )


def generate_workload(config: CutoverConfig, seed: int) -> WorkloadPlan:
    rng = random.Random(seed)
    parent_indices = rng.sample(range(10000), config.initial_parent_keys)
    external_indices = rng.sample(range(10000), config.initial_external_keys)
    initial_parent = [(parent_key(index), f"initial-{seed}-p-{index}") for index in sorted(parent_indices)]
    initial_external = [(external_key(index), f"initial-{seed}-e-{index}") for index in sorted(external_indices)]

    transactions: List[Transaction] = []
    split_index = int(config.split_key.split("-")[1])
    weights = (
        config.cross_boundary_ratio,
        config.cross_external_ratio,
        config.delete_ratio,
    )
    cumulative = []
    total = 0.0
    for weight in weights:
        total += weight
        cumulative.append(total)

    for index in range(config.workload_transactions):
        base_at = config.workload_start_ms + int(
            config.workload_duration_ms * index / max(1, config.workload_transactions - 1)
        )
        at_ms = max(0, base_at + rng.randint(-90, 90))
        choice = rng.random() * total
        txn_id = f"TXN-{seed}-{index:06d}"
        mutations: List[Mutation] = []
        kind = "parent-write"

        if choice < cumulative[0]:
            left_index = rng.randrange(0, split_index)
            right_index = rng.randrange(split_index, 10000)
            mutations = [
                Mutation(parent_key(left_index), f"cross-l-{seed}-{index}"),
                Mutation(parent_key(right_index), f"cross-r-{seed}-{index}"),
            ]
            kind = "cross-boundary"
        elif choice < cumulative[1]:
            parent_index = rng.randrange(10000)
            ext_index = rng.randrange(10000)
            mutations = [
                Mutation(parent_key(parent_index), f"cross-p-{seed}-{index}"),
                Mutation(external_key(ext_index), f"cross-e-{seed}-{index}"),
            ]
            kind = "cross-shard-external"
        elif choice < cumulative[2]:
            key_index = rng.randrange(10000)
            mutations = [Mutation(parent_key(key_index), None, operation="delete")]
            kind = "delete"
        else:
            key_count = 1 if rng.random() < 0.78 else 2
            for offset in range(key_count):
                key_index = rng.randrange(10000)
                mutations.append(Mutation(parent_key(key_index), f"write-{seed}-{index}-{offset}"))

        transactions.append(
            Transaction(
                txn_id=txn_id,
                mutations=mutations,
                created_at_ms=at_ms,
                kind=kind,
            )
        )

    boundary_transactions: List[Transaction] = []
    boundary_points = [split_index - 2, split_index - 1, split_index, split_index + 1]
    for index in range(72):
        point = boundary_points[index % len(boundary_points)]
        at_ms = config.workload_start_ms + int(
            config.workload_duration_ms * index / 71
        ) + rng.randint(-40, 40)
        boundary_transactions.append(
            Transaction(
                txn_id=f"BND-{seed}-{index:04d}",
                mutations=[Mutation(parent_key(point), f"boundary-{seed}-{index}")],
                created_at_ms=max(0, at_ms),
                kind="boundary-hotspot",
            )
        )

    return WorkloadPlan(
        seed=seed,
        initial_parent=initial_parent,
        initial_external=initial_external,
        transactions=transactions,
        boundary_transactions=boundary_transactions,
    )

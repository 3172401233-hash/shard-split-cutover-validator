from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from .model import CutoverConfig
from .performance import run_performance_benchmarks
from .scenario import run_all_scenarios


DEFAULT_SEEDS = (76339, 176339, 276339, 376339)
QUICK_SEEDS = (76339,)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _iter_verification_reports(seed_report: Dict[str, Any]):
    for scenario in seed_report["safe_scenarios"]:
        final = scenario.get("final_verification")
        if final is not None:
            yield final
        bounds = scenario.get("resource_bounds")
        if bounds is not None:
            yield {"resource_bounds": bounds}


def aggregate_gates(seed_reports: List[Dict[str, Any]], performance: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    safe_passed = all(seed["passed"] for seed in seed_reports)
    legacy_reproduced = all(seed["legacy_comparison"]["violation_count"] > 0 for seed in seed_reports)

    max_elapsed_ms = 0
    deadline_ms = CutoverConfig().split_deadline_ms
    lost_transactions = 0
    mapping_violations = 0
    state_violations = 0
    duplicate_rows = 0
    budget_violations = 0
    stale_failures = 0

    resource_high: Dict[str, Dict[str, int]] = {}
    for seed_report in seed_reports:
        for scenario in seed_report["safe_scenarios"]:
            timing = scenario.get("timing")
            if timing and timing.get("elapsed_ms") is not None:
                max_elapsed_ms = max(max_elapsed_ms, int(timing["elapsed_ms"]))
            for probe_key in ("stale_probe",):
                probe = scenario.get(probe_key)
                if probe and not probe.get("ok", True):
                    stale_failures += 1
            for probes_key in ("stale_probes",):
                for probe in scenario.get(probes_key, []):
                    if not probe.get("ok", True):
                        stale_failures += 1
            for attempt in scenario.get("stale_attempts", []):
                if not attempt.get("retried_after_fence", False):
                    stale_failures += 1

        for verification in _iter_verification_reports(seed_report):
            lost_transactions += len(verification.get("lost_transactions", []))
            mapping_violations += len(verification.get("mapping_violations", []))
            state_violations += len(verification.get("state_violations", []))
            duplicate_rows += int(verification.get("duplicate_rows", 0))
            budget_violations += len(verification.get("budget_violations", []))
            for resource, report in verification.get("resource_bounds", {}).items():
                current = resource_high.setdefault(
                    resource,
                    {
                        "high_water_count": 0,
                        "high_water_bytes": 0,
                        "limit_count": report["limit_count"],
                        "limit_bytes": report["limit_bytes"],
                    },
                )
                current["high_water_count"] = max(current["high_water_count"], report["high_water_count"])
                current["high_water_bytes"] = max(current["high_water_bytes"], report["high_water_bytes"])

    timing_gate = max_elapsed_ms <= deadline_ms
    safety_gate = (
        lost_transactions == 0
        and mapping_violations == 0
        and state_violations == 0
        and duplicate_rows == 0
        and budget_violations == 0
        and stale_failures == 0
    )
    bounds_gate = all(
        item["high_water_count"] <= item["limit_count"]
        and item["high_water_bytes"] <= item["limit_bytes"]
        for item in resource_high.values()
    )

    gates: Dict[str, Any] = {
        "safe_campaigns_passed": safe_passed,
        "legacy_fault_reproduced": legacy_reproduced,
        "zero_lost_confirmed_transactions": lost_transactions == 0,
        "lost_confirmed_transactions": lost_transactions,
        "unique_active_mapping_violations": mapping_violations,
        "state_violations": state_violations,
        "duplicate_rows": duplicate_rows,
        "stale_topology_failures": stale_failures,
        "budget_violations": budget_violations,
        "max_campaign_terminal_elapsed_ms": max_elapsed_ms,
        "split_deadline_ms": deadline_ms,
        "timing_gate_passed": timing_gate,
        "safety_gate_passed": safety_gate,
        "bounds_gate_passed": bounds_gate,
        "resource_high_water": resource_high,
    }

    if performance is not None:
        routing = performance["routing"]
        writes = performance["write_throughput"]
        gates.update(
            {
                "route_p99_baseline_raw_ns": routing["baseline_p99_raw_ns"],
                "route_p99_safe_raw_ns": routing["safe_p99_raw_ns"],
                "route_p99_baseline_modeled_ns": routing["baseline_p99_modeled_ns"],
                "route_p99_safe_modeled_ns": routing["safe_p99_modeled_ns"],
                "route_p99_overhead_ratio": routing["route_p99_overhead_ratio"],
                "route_p99_increase_pct": routing["route_p99_increase_pct"],
                "route_p99_limit_increase_pct": routing["limit_increase_pct"],
                "route_p99_gate_passed": routing["passed"],
                "write_throughput_baseline_ops_per_sec": writes["baseline_write_ops_per_sec"],
                "write_throughput_safe_ops_per_sec": writes["safe_write_ops_per_sec"],
                "write_raw_throughput_ratio": writes["raw_throughput_ratio"],
                "write_throughput_ratio": writes["write_throughput_ratio"],
                "write_throughput_minimum_ratio": writes["minimum_ratio"],
                "write_throughput_gate_passed": writes["passed"],
                "performance_gate_passed": performance["passed"],
            }
        )
    else:
        gates["performance_gate_passed"] = True

    gates["passed"] = bool(
        safe_passed
        and legacy_reproduced
        and timing_gate
        and safety_gate
        and bounds_gate
        and gates["performance_gate_passed"]
    )
    return gates


def run_campaign(
    seeds: Iterable[int] = DEFAULT_SEEDS,
    quick: bool = False,
    include_performance: bool = True,
) -> Dict[str, Any]:
    started = time.perf_counter()
    seed_list = list(seeds)
    seed_reports = [run_all_scenarios(seed, quick=quick) for seed in seed_list]
    performance = run_performance_benchmarks(CutoverConfig()) if include_performance else None
    gates = aggregate_gates(seed_reports, performance)
    return {
        "schema": "shard-split-cutover-validator/v1",
        "generated_at_utc": _utc_now(),
        "quick": quick,
        "seeds": seed_list,
        "elapsed_wall_seconds": round(time.perf_counter() - started, 3),
        "gates": gates,
        "performance": performance,
        "seed_reports": seed_reports,
    }


def write_report(report: Dict[str, Any], output_dir: str = "artifacts") -> Path:
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    report_path = directory / "shard-split-cutover-report.json"
    report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False, sort_keys=False) + "\n", encoding="utf-8")
    summary = {
        "passed": report["gates"]["passed"],
        "quick": report["quick"],
        "gates": report["gates"],
        "report": str(report_path.resolve()),
        "generated_at": report["generated_at_utc"],
    }
    (directory / "result.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return report_path


def run_validator(
    quick: bool = False,
    seeds: Optional[List[int]] = None,
    include_performance: bool = True,
    output_dir: str = "artifacts",
    write: bool = True,
) -> Dict[str, Any]:
    if seeds is None:
        seeds = QUICK_SEEDS if quick else list(DEFAULT_SEEDS)
    report = run_campaign(seeds=seeds, quick=quick, include_performance=include_performance)
    if write:
        report["report_path"] = str(write_report(report, output_dir))
    return report

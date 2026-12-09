from __future__ import annotations

import argparse
import json
import sys
from typing import List, Optional

from .acceptance import run_validator


def parse_seeds(value: Optional[str]) -> List[int]:
    if not value:
        return []
    return [int(part.strip()) for part in value.split(",") if part.strip()]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m shard_split_validator",
        description="Run deterministic online range-shard split cutover validation.",
    )
    parser.add_argument("--quick", action="store_true", help="use a smaller deterministic campaign")
    parser.add_argument("--seeds", default="", help="comma-separated deterministic seeds")
    parser.add_argument("--no-performance", action="store_true", help="skip paired performance benchmarks")
    parser.add_argument("--output-dir", default="artifacts", help="report output directory")
    parser.add_argument("--output", default="", help="write the full JSON report to this path")
    parser.add_argument("--fail-on-failure", action="store_true", help="exit with code 1 when gates fail")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    seeds = parse_seeds(args.seeds) or None
    report = run_validator(
        quick=args.quick,
        seeds=seeds,
        include_performance=not args.no_performance,
        output_dir=args.output_dir,
        write=not args.output,
    )
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            json.dump(report, handle, indent=2, ensure_ascii=False)
            handle.write("\n")

    gates = report["gates"]
    print("Shard split cutover validator")
    print(f"  passed: {gates['passed']}")
    print(f"  seeds: {report['seeds']} quick={report['quick']} wall={report['elapsed_wall_seconds']}s")
    print(f"  max terminal elapsed: {gates['max_campaign_terminal_elapsed_ms']}ms / {gates['split_deadline_ms']}ms")
    print(f"  lost transactions: {gates['lost_confirmed_transactions']}")
    print(f"  mapping violations: {gates['unique_active_mapping_violations']}")
    print(f"  duplicate rows: {gates['duplicate_rows']}")
    print(f"  stale topology failures: {gates['stale_topology_failures']}")
    if "write_throughput_ratio" in gates:
        print(
            f"  write throughput ratio: {gates['write_throughput_ratio']:.4f} "
            f"(threshold {gates['write_throughput_minimum_ratio']})"
        )
        print(
            f"  route P99 overhead ratio: {gates['route_p99_overhead_ratio']:.4f} "
            f"(increase {gates['route_p99_increase_pct']:.3f}% / limit {gates['route_p99_limit_increase_pct']}%)"
        )
    print(f"  resource highs: {json.dumps(gates['resource_high_water'], ensure_ascii=False, sort_keys=True)}")
    if "report_path" in report:
        print(f"  report: {report['report_path']}")
    elif args.output:
        print(f"  report: {args.output}")

    if args.fail_on_failure and not gates["passed"]:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

import argparse
import json
import re
import statistics
import subprocess
import time
from datetime import datetime
from pathlib import Path

from src.evaluation.benchmark_hadoop import (
    derive_range_max_keys,
    expected_join_count,
    hdfs_line_count,
    extract_counter,
)

def run_job(args, phase, run_number, stamp):
    dataset = Path(args.input_dir).name
    output = (
        f"{args.hdfs_base}/range_corrected_repeated/"
        f"{dataset}_{stamp}/{phase}_{run_number:02d}"
    )

    command = [
        "hadoop", "jar", "src/hadoop/jars/bd13-skew-joins.jar",
        "SkewJoin", "RANGE",
        f"{args.hdfs_base}/A",
        f"{args.hdfs_base}/B",
        output,
        str(args.reducers), "", "8", str(args.range_max_keys)
    ]

    print(f"\n{phase.upper()} | RANGE | Run {run_number}")
    print(f"Range maximum: {args.range_max_keys}")

    start = time.perf_counter()
    result = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True
    )
    wall_time = time.perf_counter() - start

    match = re.search(
        r"Execution time \(ms\):\s*(\d+)",
        result.stdout
    )
    execution_time = (
        int(match.group(1)) / 1000 if match else wall_time
    )

    log_dir = (
        Path("results/evaluation/range_corrected")
        / dataset
    )
    log_dir.mkdir(parents=True, exist_ok=True)

    log_path = log_dir / f"{stamp}_{phase}_{run_number:02d}.log"
    log_path.write_text(result.stdout)

    if result.returncode != 0:
        raise RuntimeError(
            f"RANGE failed. Check {log_path}\n{result.stdout[-3000:]}"
        )

    actual = hdfs_line_count(output)
    expected = expected_join_count(args.input_dir)

    if actual != expected:
        raise RuntimeError(
            f"Incorrect output: expected {expected}, got {actual}"
        )

    record = {
        "phase": phase,
        "run": run_number,
        "strategy": "RANGE",
        "dataset": dataset,
        "range_max_keys": args.range_max_keys,
        "execution_time_seconds": execution_time,
        "wall_time_seconds": wall_time,
        "actual_output_records": actual,
        "expected_output_records": expected,
        "correctness": True,
        "shuffle_bytes": extract_counter(
            result.stdout, "Reduce shuffle bytes"
        ),
        "spilled_records": extract_counter(
            result.stdout, "Spilled Records"
        ),
        "log_file": str(log_path),
        "hdfs_output": output
    }

    print(f"Hadoop execution time: {execution_time:.3f} seconds")
    print(f"Wall-clock time: {wall_time:.3f} seconds")
    print(f"Output: {actual} / {expected}")
    print(f"Shuffle: {record['shuffle_bytes']}")
    print(f"Spills: {record['spilled_records']}")

    return record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--hdfs-base", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--reducers", type=int, default=4)
    parser.add_argument("--range-max-keys", type=int, default=None)
    args = parser.parse_args()

    if args.runs < 1:
        raise ValueError("--runs must be at least 1")

    if args.range_max_keys is None:
        args.range_max_keys = derive_range_max_keys(args.input_dir)

    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    print("BD-13 CORRECTED HADOOP RANGE BENCHMARK")
    print(f"Dataset: {args.input_dir}")
    print(f"Range maximum: {args.range_max_keys}")
    print("Warm-up runs: 1")
    print(f"Measured runs: {args.runs}")

    run_job(args, "warmup", 0, stamp)

    records = [
        run_job(args, "measured", i, stamp)
        for i in range(1, args.runs + 1)
    ]

    times = [r["execution_time_seconds"] for r in records]

    summary = {
        "platform": "hadoop",
        "strategy": "RANGE",
        "dataset": args.input_dir,
        "range_max_keys": args.range_max_keys,
        "warmup_runs": 1,
        "measured_runs": args.runs,
        "runs": records,
        "mean_seconds": statistics.mean(times),
        "median_seconds": statistics.median(times),
        "stddev_seconds": (
            statistics.stdev(times) if len(times) > 1 else 0
        ),
        "min_seconds": min(times),
        "max_seconds": max(times),
        "all_correct": all(r["correctness"] for r in records)
    }

    output_dir = (
        Path("results/evaluation/range_corrected")
        / Path(args.input_dir).name
    )
    output_dir.mkdir(parents=True, exist_ok=True)

    summary_path = output_dir / f"summary_{stamp}.json"
    summary_path.write_text(json.dumps(summary, indent=2))

    print("\nCORRECTED RANGE SUMMARY")
    print("-" * 55)
    print(f"Mean:       {summary['mean_seconds']:.3f} seconds")
    print(f"Median:     {summary['median_seconds']:.3f} seconds")
    print(f"Std dev:    {summary['stddev_seconds']:.3f} seconds")
    print(f"Minimum:    {summary['min_seconds']:.3f} seconds")
    print(f"Maximum:    {summary['max_seconds']:.3f} seconds")
    print(f"All correct: {summary['all_correct']}")
    print(f"Saved: {summary_path}")


if __name__ == "__main__":
    main()

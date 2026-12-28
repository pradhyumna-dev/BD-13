import argparse
import csv
import json
import re
import statistics
import subprocess
import time
from pathlib import Path


def expected_join_count(input_dir):
    def frequencies(path):
        counts = {}
        with open(path, newline="") as f:
            for row in csv.DictReader(f):
                key = row["join_key"]
                counts[key] = counts.get(key, 0) + 1
        return counts

    a = frequencies(Path(input_dir) / "table_A.csv")
    b = frequencies(Path(input_dir) / "table_B.csv")
    return sum(count * b.get(key, 0) for key, count in a.items())



def derive_heavy_keys(input_dir, threshold=2.0):
    """Identify heavy keys using the same rule as the Spark implementation."""
    def frequencies(filename):
        counts = {}
        with open(Path(input_dir) / filename, newline="") as f:
            for row in csv.DictReader(f):
                key = row["join_key"]
                counts[key] = counts.get(key, 0) + 1
        return counts

    a = frequencies("table_A.csv")
    b = frequencies("table_B.csv")

    avg_a = sum(a.values()) / max(len(a), 1)
    avg_b = sum(b.values()) / max(len(b), 1)

    heavy = {
        key for key, count in a.items()
        if count > threshold * avg_a
    }
    heavy.update(
        key for key, count in b.items()
        if count > threshold * avg_b
    )

    return sorted(heavy, key=lambda key: int(key[1:] if key.startswith("K") else key))

def derive_range_max_keys(input_dir):
    keys = []

    for filename in ("table_A.csv", "table_B.csv"):
        path = Path(input_dir) / filename

        with open(path, newline="") as f:
            for row in csv.DictReader(f):
                key = row["join_key"].strip()
                numeric_part = key[1:] if key.startswith("K") else key

                try:
                    keys.append(int(numeric_part))
                except ValueError:
                    raise ValueError(
                        f"Range partitioning requires numeric keys: {key}"
                    )

    if not keys:
        raise ValueError("No join keys found in input dataset.")

    return max(keys) + 1


def hdfs_line_count(path):
    process = subprocess.Popen(
        ["hdfs", "dfs", "-cat", f"{path}/part-*"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True
    )
    count = sum(1 for _ in process.stdout)
    _, error = process.communicate()

    if process.returncode != 0:
        raise RuntimeError(f"HDFS output counting failed: {error}")

    return count


def extract_counter(log, name):
    pattern = rf"^\s*{re.escape(name)}\s*=\s*([\d,]+)\s*$"
    match = re.search(pattern, log, re.MULTILINE | re.IGNORECASE)
    return int(match.group(1).replace(",", "")) if match else None


def run_job(strategy, args, run_number, phase, heavy_keys):
    run_name = f"{phase}_{run_number:02d}"
    output = (
        f"{args.hdfs_base}/results/repeated_hadoop/"
        f"{Path(args.input_dir).name}/{strategy.lower()}/{run_name}"
    )

    input_a = f"{args.hdfs_base}/A"
    input_b_file = f"{args.hdfs_base}/B/table_B.csv"
    input_b_dir = f"{args.hdfs_base}/B"

    if strategy == "BROADCAST":
        command = [
            "hadoop", "jar", "src/hadoop/jars/bd13-skew-joins.jar",
            "SkewJoin", strategy, input_a, input_b_file, output,
            str(args.reducers)
        ]
    elif strategy == "SALTING":
        command = [
            "hadoop", "jar", "src/hadoop/jars/bd13-skew-joins.jar",
            "SkewJoin", strategy, input_a, input_b_dir, output,
            str(args.reducers), "", str(args.salt_buckets)
        ]
    elif strategy == "RANGE":
        command = [
            "hadoop", "jar", "src/hadoop/jars/bd13-skew-joins.jar",
            "SkewJoin", strategy, input_a, input_b_dir, output,
            str(args.reducers), "", "8", str(args.range_max_keys)
        ]
    else:
        command = [
            "hadoop", "jar", "src/hadoop/jars/bd13-skew-joins.jar",
            "SkewJoin", strategy, input_a, input_b_dir, output,
            str(args.reducers), heavy_keys, str(args.salt_buckets)
        ]

    print(f"\n{phase.upper()} | {strategy} | Run {run_number}")
    print(f"HDFS output: {output}")

    start = time.perf_counter()
    result = subprocess.run(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True
    )
    wall_seconds = time.perf_counter() - start

    log_dir = (
        Path("results/evaluation/repeated_hadoop")
        / Path(args.input_dir).name / strategy.lower()
    )
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"{run_name}.log"
    log_path.write_text(result.stdout)

    if result.returncode != 0:
        raise RuntimeError(
            f"{strategy} failed. Check log: {log_path}\n"
            f"{result.stdout[-3000:]}"
        )

    match = re.search(
        r"Execution time \(ms\):\s*(\d+)",
        result.stdout
    )
    execution_seconds = (
        int(match.group(1)) / 1000 if match else wall_seconds
    )

    actual = hdfs_line_count(output)
    expected = expected_join_count(args.input_dir)

    map_records = extract_counter(result.stdout, "Map input records") or 0
    reduce_records = extract_counter(result.stdout, "Reduce input records") or 0

    record = {
        "phase": phase,
        "run": run_number,
        "platform": "hadoop",
        "dataset": args.input_dir,
        "strategy": strategy,
        "execution_time_seconds": execution_seconds,
        "wall_time_seconds": wall_seconds,
        "expected_output_records": expected,
        "actual_output_records": actual,
        "correctness": actual == expected,
        "shuffle_bytes": extract_counter(
            result.stdout, "Reduce shuffle bytes"
        ),
        "spilled_records": extract_counter(
            result.stdout, "Spilled Records"
        ),
        "cpu_time_ms": extract_counter(
            result.stdout, "CPU time spent (ms)"
        ),
        "input_records": map_records + reduce_records,
        "hdfs_output": output,
        "log_file": str(log_path)
    }

    if phase == "measured":
        json_path = log_dir / f"run_{run_number:02d}.json"
        json_path.write_text(json.dumps(record, indent=2))

    print(f"Execution time: {execution_seconds:.3f} seconds")
    print(f"Output records: {actual} / {expected}")
    print(f"Correctness: {record['correctness']}")
    print(f"Shuffle bytes: {record['shuffle_bytes']}")
    print(f"Spilled records: {record['spilled_records']}")

    if not record["correctness"]:
        raise RuntimeError(f"{strategy} produced an incorrect result.")

    return record


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--hdfs-base", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--reducers", type=int, default=4)
    parser.add_argument("--salt-buckets", type=int, default=4)
    parser.add_argument("--range-max-keys", type=int, default=None)
    parser.add_argument("--heavy-threshold", type=float, default=2.0)
    args = parser.parse_args()

    if args.range_max_keys is None:
        args.range_max_keys = derive_range_max_keys(args.input_dir)

    if args.range_max_keys <= 0:
        raise ValueError("--range-max-keys must be positive.")

    heavy_key_list = derive_heavy_keys(
        args.input_dir, args.heavy_threshold
    )
    heavy_keys = ",".join(heavy_key_list)

    strategies = ["BROADCAST", "SALTING", "RANGE", "HYBRID"]
    summary = {
        "platform": "hadoop",
        "dataset": args.input_dir,
        "warmup_runs": 1,
        "measured_runs": args.runs,
        "strategies": {}
    }

    print("BD-13 REPEATED HADOOP BENCHMARK")
    print(f"Dataset: {args.input_dir}")
    print(f"Warm-up runs: 1")
    print(f"Measured runs: {args.runs}")
    print(f"Range partition maximum key limit: {args.range_max_keys}")
    print(f"Heavy-key threshold: {args.heavy_threshold}")
    print(f"Detected heavy-key count: {len(heavy_key_list)}")
    print(f"HYBRID heavy keys: {heavy_keys or '(none)'}")

    for strategy in strategies:
        run_job(strategy, args, 0, "warmup", heavy_keys)

        records = [
            run_job(strategy, args, i, "measured", heavy_keys)
            for i in range(1, args.runs + 1)
        ]

        times = [r["wall_time_seconds"] for r in records]
        summary["strategies"][strategy] = {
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
        Path("results/evaluation/repeated_hadoop")
        / Path(args.input_dir).name
    )
    output_dir.mkdir(parents=True, exist_ok=True)
    summary_path = output_dir / "summary.json"
    summary_path.write_text(json.dumps(summary, indent=2))

    print("\nHADOOP REPEATED BENCHMARK SUMMARY")
    print("-" * 75)
    print(
        f"{'Strategy':<12} {'Mean':>10} {'Median':>10} "
        f"{'Std Dev':>10} {'Min':>10} {'Max':>10} {'Correct':>10}"
    )

    for strategy, data in summary["strategies"].items():
        print(
            f"{strategy:<12} "
            f"{data['mean_seconds']:>10.3f} "
            f"{data['median_seconds']:>10.3f} "
            f"{data['stddev_seconds']:>10.3f} "
            f"{data['min_seconds']:>10.3f} "
            f"{data['max_seconds']:>10.3f} "
            f"{str(data['all_correct']):>10}"
        )

    print(f"\nSummary saved to: {summary_path}")


if __name__ == "__main__":
    main()

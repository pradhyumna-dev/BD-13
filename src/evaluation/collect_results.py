
import argparse
import csv
import json
import subprocess
import time
from pathlib import Path


def expected_join_count(input_dir):
    def frequencies(path):
        counts = {}
        with open(path, newline="") as file:
            for row in csv.DictReader(file):
                key = row["join_key"]
                counts[key] = counts.get(key, 0) + 1
        return counts

    a = frequencies(Path(input_dir) / "table_A.csv")
    b = frequencies(Path(input_dir) / "table_B.csv")

    return sum(count * b.get(key, 0) for key, count in a.items())


def hdfs_line_count(path):
    command = f"hdfs dfs -cat {path}/part-*"
    result = subprocess.run(
        command,
        shell=True,
        capture_output=True,
        text=True,
        check=True
    )
    return len(result.stdout.splitlines())


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--hdfs-output", required=True)
    parser.add_argument("--platform", choices=["hadoop"], default="hadoop")
    parser.add_argument("--strategy", required=True)
    parser.add_argument("--execution-seconds", type=float, required=True)
    parser.add_argument("--shuffle-bytes", type=int, default=0)
    parser.add_argument("--spilled-records", type=int, default=0)
    parser.add_argument("--cpu-ms", type=int, default=0)
    parser.add_argument("--input-records", type=int, default=0)
    args = parser.parse_args()

    expected = expected_join_count(args.input_dir)
    actual = hdfs_line_count(args.hdfs_output)

    result = {
        "platform": args.platform,
        "dataset": args.input_dir,
        "strategy": args.strategy.upper(),
        "execution_time_seconds": args.execution_seconds,
        "expected_output_records": expected,
        "actual_output_records": actual,
        "correctness": actual == expected,
        "shuffle_bytes": args.shuffle_bytes,
        "spilled_records": args.spilled_records,
        "cpu_time_ms": args.cpu_ms,
        "input_records": args.input_records
    }

    output_dir = Path("results/measurements")
    output_dir.mkdir(parents=True, exist_ok=True)

    filename = (
        f"{Path(args.input_dir).name}_"
        f"{args.platform}_{args.strategy.lower()}.json"
    )
    output_path = output_dir / filename
    output_path.write_text(json.dumps(result, indent=2))

    print("\nBD-13 EXPERIMENT MEASUREMENT")
    print("-" * 45)
    print(f"Strategy: {args.strategy.upper()}")
    print(f"Expected records: {expected:,}")
    print(f"Actual records: {actual:,}")
    print(f"Correctness: {'PASS' if actual == expected else 'FAIL'}")
    print(f"Execution time: {args.execution_seconds:.2f} seconds")
    print(f"Shuffle bytes: {args.shuffle_bytes:,}")
    print(f"Spilled records: {args.spilled_records:,}")
    print(f"CPU time: {args.cpu_ms:,} ms")
    print(f"Saved: {output_path}")


if __name__ == "__main__":
    main()

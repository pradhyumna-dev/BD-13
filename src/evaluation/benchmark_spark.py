import argparse
import json
import statistics
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def summarize(values):
    return {
        "runs": len(values),
        "mean": round(statistics.mean(values), 4),
        "median": round(statistics.median(values), 4),
        "std_dev": round(statistics.stdev(values), 4) if len(values) > 1 else 0.0,
        "min": round(min(values), 4),
        "max": round(max(values), 4)
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--salt-buckets", type=int, default=4)
    args = parser.parse_args()

    if args.runs < 2:
        parser.error("Use at least 2 measured runs")

    dataset = Path(args.input_dir).name
    measurement_file = ROOT / "results/measurements" / f"{dataset}_spark.json"
    output_dir = ROOT / "results/evaluation/repeated_runs" / dataset
    output_dir.mkdir(parents=True, exist_ok=True)

    command = [
        sys.executable,
        str(ROOT / "src/strategies/spark_joins.py"),
        "--input-dir", args.input_dir,
        "--partitions", str(args.partitions),
        "--salt-buckets", str(args.salt_buckets)
    ]

    print(f"\nBD-13 REPEATED SPARK BENCHMARK")
    print(f"Dataset: {dataset}")
    print(f"Warm-up runs: 1")
    print(f"Measured runs: {args.runs}")
    print("-" * 55)

    all_runs = []

    for run_number in range(args.runs + 1):
        label = "WARMUP" if run_number == 0 else f"RUN {run_number}"

        print(f"\nStarting {label}...")

        process = subprocess.run(
            command,
            cwd=ROOT,
            capture_output=True,
            text=True
        )

        log_path = output_dir / f"{label.lower().replace(' ', '_')}.log"
        log_path.write_text(process.stdout + "\n" + process.stderr)

        if process.returncode != 0:
            print(f"ERROR during {label}.")
            print(f"Check log: {log_path}")
            print(process.stderr[-3000:])
            return

        if not measurement_file.exists():
            print("ERROR: Spark measurement file was not created.")
            return

        data = json.loads(measurement_file.read_text())

        if run_number == 0:
            print("Warm-up completed; results excluded.")
            continue

        run_copy = output_dir / f"run_{run_number:02d}.json"
        run_copy.write_text(json.dumps(data, indent=2))
        all_runs.append(data)

        print(f"{label} completed.")

        for name, metrics in data["strategies"].items():
            print(
                f"  {name}: {metrics['execution_time_seconds']:.3f}s, "
                f"correct={metrics['correctness']}"
            )

    strategy_names = list(all_runs[0]["strategies"].keys())
    summary = {
        "platform": "spark",
        "dataset": args.input_dir,
        "warmup_runs": 1,
        "measured_runs": args.runs,
        "strategies": {},
        "standard_join": {},
        "all_correct": True
    }

    standard_times = [
        run["standard_join"]["execution_time_seconds"]
        for run in all_runs
    ]
    summary["standard_join"]["execution_time_seconds"] = summarize(
        standard_times
    )

    for name in strategy_names:
        records = [run["strategies"][name] for run in all_runs]
        times = [r["execution_time_seconds"] for r in records]
        shuffle = [
            r["shuffle_write_bytes"]
            for r in records if "shuffle_write_bytes" in r
        ]
        memory_spill = [
            r["memory_spilled_bytes"]
            for r in records if "memory_spilled_bytes" in r
        ]
        disk_spill = [
            r["disk_spilled_bytes"]
            for r in records if "disk_spilled_bytes" in r
        ]

        correctness = all(r["correctness"] for r in records)
        summary["all_correct"] &= correctness

        result = {
            "execution_time_seconds": summarize(times),
            "correctness_all_runs": correctness,
            "shuffle_write_bytes": summarize(shuffle) if shuffle else None,
            "memory_spilled_bytes": summarize(memory_spill) if memory_spill else None,
            "disk_spilled_bytes": summarize(disk_spill) if disk_spill else None
        }
        summary["strategies"][name] = result

    summary_path = output_dir / "summary.json"
    summary_path.write_text(json.dumps(summary, indent=2))

    print("\n" + "=" * 65)
    print("REPEATED BENCHMARK SUMMARY")
    print("=" * 65)
    print(f"{'Strategy':<14}{'Mean (s)':>12}{'Median (s)':>13}"
          f"{'Std Dev':>12}{'Correct':>12}")

    for name, result in summary["strategies"].items():
        stats = result["execution_time_seconds"]
        print(
            f"{name:<14}{stats['mean']:>12.3f}"
            f"{stats['median']:>13.3f}"
            f"{stats['std_dev']:>12.3f}"
            f"{str(result['correctness_all_runs']):>12}"
        )

    baseline = summary["standard_join"]["execution_time_seconds"]
    print(
        f"\nStandard join median: {baseline['median']:.3f} seconds"
    )
    print(f"All strategies correct in every run: {summary['all_correct']}")
    print(f"Individual runs: {output_dir}")
    print(f"Summary: {summary_path}")


if __name__ == "__main__":
    main()

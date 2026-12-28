import json
import argparse
import statistics
from pathlib import Path


def load_json(path):
    return json.loads(Path(path).read_text())


def get_stats(value, mean_key=None, median_key=None, std_key=None):
    """Normalize Spark and Hadoop metric formats."""
    if isinstance(value, dict):
        return {
            "runs": value.get("runs", 0) if isinstance(value.get("runs"), int) else None,
            "mean": value.get("mean", value.get(mean_key)) if mean_key else value.get("mean"),
            "median": value.get("median", value.get(median_key)) if median_key else value.get("median"),
            "std_dev": value.get("std_dev", value.get(std_key)) if std_key else value.get("std_dev"),
            "min": value.get("min", value.get("min_seconds")),
            "max": value.get("max", value.get("max_seconds")),
        }
    return {}


def summarize_hadoop_runs(runs, field):
    values = [
        run[field] for run in runs
        if run.get("phase") == "measured" and run.get(field) is not None
    ]
    if not values:
        return None
    return statistics.mean(values)


def normalize_strategy(platform, data):
    if platform == "spark":
        time_stats = get_stats(data.get("execution_time_seconds"))
        shuffle_stats = get_stats(data.get("shuffle_write_bytes"))
        memory_stats = get_stats(data.get("memory_spilled_bytes"))
        disk_stats = get_stats(data.get("disk_spilled_bytes"))

        memory_spill = memory_stats.get("mean") or 0
        disk_spill = disk_stats.get("mean") or 0

        return {
            "runs": time_stats.get("runs"),
            "mean_seconds": time_stats.get("mean"),
            "median_seconds": time_stats.get("median"),
            "stddev_seconds": time_stats.get("std_dev"),
            "min_seconds": time_stats.get("min"),
            "max_seconds": time_stats.get("max"),
            "shuffle_bytes_mean": shuffle_stats.get("mean"),
            "spill_mean": memory_spill + disk_spill,
            "spill_metric_type": "memory_plus_disk_spilled_bytes",
            "correctness": data.get("correctness_all_runs", False),
            "output_records": None,
        }

    runs = data.get("runs", [])
    measured = [r for r in runs if r.get("phase") == "measured"]

    return {
        "runs": len(measured),
        "mean_seconds": data.get("mean_seconds"),
        "median_seconds": data.get("median_seconds"),
        "stddev_seconds": data.get("stddev_seconds"),
        "min_seconds": data.get("min_seconds"),
        "max_seconds": data.get("max_seconds"),
        "shuffle_bytes_mean": summarize_hadoop_runs(measured, "shuffle_bytes"),
        "spill_mean": summarize_hadoop_runs(measured, "spilled_records") or 0,
        "spill_metric_type": "spilled_records",
        "correctness": data.get("all_correct", False),
        "output_records": (
            measured[0].get("actual_output_records") if measured else None
        ),
    }


def load_repeated_summary(platform, dataset, base_dir):
    if platform == "spark":
        path = base_dir / "repeated_runs" / dataset / "summary.json"
    else:
        path = base_dir / "repeated_hadoop" / dataset / "summary.json"

    if not path.exists():
        return None, path

    return load_json(path), path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cost-model", required=True)
    parser.add_argument("--evaluation-dir", default="results/evaluation")
    parser.add_argument("--max-imbalance", type=float, default=1.5)
    args = parser.parse_args()

    model = load_json(args.cost_model)
    platform = model["platform"].lower()
    dataset = Path(model["dataset"]).name
    evaluation_dir = Path(args.evaluation_dir)

    summary, summary_path = load_repeated_summary(
        platform, dataset, evaluation_dir
    )

    if summary is None:
        print(f"Repeated benchmark summary not found: {summary_path}")
        return

    raw_strategies = summary.get("strategies", {})
    measurements = {
        name: normalize_strategy(platform, data)
        for name, data in raw_strategies.items()
    }

    if not measurements:
        print("No matching strategy measurements found.")
        return

    print("\nBD-13 REPEATED MODEL AND MEASUREMENT EVALUATION")
    print("=" * 112)
    print(f"Platform: {platform.upper()}")
    print(f"Dataset: {dataset}")
    print(f"Measured runs per strategy: {summary.get('measured_runs', 'N/A')}")
    print(f"Cost model: {args.cost_model}")
    print("=" * 112)

    print(
        f"{'Strategy':<12}"
        f"{'Pred. Comm.':>15}"
        f"{'Obs. Shuffle':>16}"
        f"{'Mean (s)':>11}"
        f"{'Median (s)':>12}"
        f"{'Std Dev':>10}"
        f"{'Correct':>10}"
    )

    report_strategies = {}

    for name, actual in measurements.items():
        predicted_data = model["strategies"].get(name)

        if predicted_data is None:
            print(f"{name:<12} Missing from cost model")
            continue

        predicted = predicted_data["estimated_communication_bytes"]
        observed = actual["shuffle_bytes_mean"]

        observed_text = "N/A" if observed is None else f"{observed:,.0f}"
        mean = actual["mean_seconds"]
        median = actual["median_seconds"]
        stddev = actual["stddev_seconds"]

        print(
            f"{name:<12}"
            f"{predicted:>15,}"
            f"{observed_text:>16}"
            f"{mean:>11.3f}"
            f"{median:>12.3f}"
            f"{stddev:>10.3f}"
            f"{str(actual['correctness']):>10}"
        )

        report_strategies[name] = {
            "predicted_logical_communication_bytes": predicted,
            "observed_mean_shuffle_bytes": observed,
            "mean_execution_time_seconds": mean,
            "median_execution_time_seconds": median,
            "execution_time_stddev_seconds": stddev,
            "min_execution_time_seconds": actual["min_seconds"],
            "max_execution_time_seconds": actual["max_seconds"],
            "measured_runs": actual["runs"],
            "correctness_all_runs": actual["correctness"],
            "output_records": actual["output_records"],
            "mean_spill_metric": actual["spill_mean"],
            "spill_metric_type": actual["spill_metric_type"],
            "predicted_imbalance_ratio": predicted_data[
                "estimated_imbalance_ratio"
            ],
            "computation_proxy": predicted_data["computation_proxy"],
        }

    # Only strategies that passed every measured run are eligible.
    valid = {
        name: measurements[name]
        for name in report_strategies
        if measurements[name]["correctness"]
        and measurements[name]["median_seconds"] is not None
    }

    if not valid:
        print("\nNo strategy passed all correctness checks.")
        return

    best_observed = min(
        valid,
        key=lambda name: valid[name]["median_seconds"]
    )

    feasible = {
        name: model["strategies"][name]
        for name in valid
        if model["strategies"][name]["estimated_imbalance_ratio"]
        <= args.max_imbalance
    }

    if feasible:
        selected = min(
            feasible,
            key=lambda name: (
                feasible[name]["estimated_communication_bytes"],
                feasible[name]["computation_proxy"],
            ),
        )
    else:
        selected = min(
            valid,
            key=lambda name: model["strategies"][name][
                "estimated_imbalance_ratio"
            ],
        )

    selected_median = valid[selected]["median_seconds"]
    fastest_median = valid[best_observed]["median_seconds"]
    regret = ((selected_median / fastest_median) - 1) * 100

    ranking = sorted(
        valid,
        key=lambda name: valid[name]["median_seconds"]
    )

    print("\nSelector evaluation")
    print("-" * 55)
    print(f"Selector choice: {selected}")
    print(f"Fastest observed (median): {best_observed}")
    print(f"Agreement: {'YES' if selected == best_observed else 'NO'}")
    print(f"Selector runtime regret: {regret:.2f}%")
    print(f"Runtime ranking: {' < '.join(ranking)}")

    standard = summary.get("standard_join", {})
    if standard:
        if platform == "spark":
            baseline = get_stats(standard.get("execution_time_seconds"))
            print(
                f"Standard join baseline: mean={baseline.get('mean')} s, "
                f"median={baseline.get('median')} s"
            )

    print("\nMeasurement limitations:")
    print("- Communication predictions are logical CSV payload estimates.")
    print("- Observed shuffle is platform-reported shuffle output.")
    print("- These quantities are not directly comparable; no MAPE is reported.")
    print("- Imbalance values are analytical predictions, not measured partition loads.")
    print("- Runtime comparisons use repeated local benchmark measurements.")
    print("- Results describe these datasets and this execution environment only.")

    report = {
        "platform": platform,
        "dataset": dataset,
        "measured_runs": summary.get("measured_runs"),
        "warmup_runs": summary.get("warmup_runs"),
        "strategies": report_strategies,
        "selector_choice": selected,
        "fastest_observed_strategy": best_observed,
        "selector_agreement": selected == best_observed,
        "selector_runtime_regret_percent": round(regret, 4),
        "runtime_ranking": ranking,
        "standard_join": standard,
        "communication_comparison": (
            "Separate reporting only; logical payload estimates and "
            "physical shuffle bytes are not directly comparable."
        ),
        "imbalance_validation": (
            "Predicted only; actual partition loads not collected."
        ),
        "benchmark_status": "Repeated local measurements",
    }

    output = evaluation_dir
    output.mkdir(parents=True, exist_ok=True)
    report_path = output / f"{dataset}_{platform}_validation.json"
    report_path.write_text(json.dumps(report, indent=2))

    print(f"\nSaved report: {report_path}")


if __name__ == "__main__":
    main()


import argparse
import csv
import json
from collections import Counter, defaultdict
from pathlib import Path


def load_table(path):
    frequencies = Counter()
    total_bytes = 0
    records = 0

    with open(path, newline="") as file:
        reader = csv.DictReader(file)
        for row in reader:
            key = row["join_key"]
            frequencies[key] += 1
            total_bytes += sum(len(str(v).encode("utf-8")) for v in row.values()) + 2
            records += 1

    return frequencies, records, total_bytes


def java_hash(value):
    result = 0
    for char in value:
        result = (31 * result + ord(char)) & 0xffffffff
    return result if result < 0x80000000 else result - 0x100000000


def partition_for(key, partitions, platform):
    if platform == "hadoop":
        return (java_hash(key) & 0x7fffffff) % partitions
    return (java_hash(key) & 0x7fffffff) % partitions


def calculate_imbalance(loads):
    if not loads or sum(loads) == 0:
        return 0.0
    average = sum(loads) / len(loads)
    return max(loads) / average


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", required=True)
    parser.add_argument("--platform", choices=["hadoop", "spark"], required=True)
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--salt-buckets", type=int, default=4)
    parser.add_argument("--heavy-threshold", type=float, default=2.0)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--range-max-keys", type=int, default=None)
    args = parser.parse_args()

    if args.range_max_keys is None:
        keys = []
        for filename in ("table_A.csv", "table_B.csv"):
            with open(Path(args.input_dir) / filename, newline="") as f:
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
            raise ValueError("No join keys found.")

        args.range_max_keys = max(keys) + 1

    if args.range_max_keys <= 0:
        raise ValueError("--range-max-keys must be positive.")

    if min(args.partitions, args.salt_buckets, args.workers) < 1:
        parser.error("partitions, salt-buckets and workers must be positive")

    folder = Path(args.input_dir)
    freq_a, n_a, bytes_a = load_table(folder / "table_A.csv")
    freq_b, n_b, bytes_b = load_table(folder / "table_B.csv")

    avg_a = n_a / max(len(freq_a), 1)
    avg_b = n_b / max(len(freq_b), 1)

    heavy_keys = {
        key for key in set(freq_a) | set(freq_b)
        if freq_a[key] > args.heavy_threshold * avg_a
        or freq_b[key] > args.heavy_threshold * avg_b
    }

    heavy_b_records = sum(freq_b[k] for k in heavy_keys)
    heavy_b_bytes = 0
    with open(folder / "table_B.csv", newline="") as file:
        for row in csv.DictReader(file):
            if row["join_key"] in heavy_keys:
                heavy_b_bytes += sum(
                    len(str(v).encode("utf-8")) for v in row.values()
                ) + 2

    join_pairs = {
        key: freq_a[key] * freq_b[key]
        for key in set(freq_a) | set(freq_b)
    }
    total_join_pairs = sum(join_pairs.values())
    # Estimate broadcast workload across workers
    broadcast_key_loads = defaultdict(
        lambda: [0.0] * args.partitions
    )

    with open(folder / "table_A.csv", newline="") as file:
        for row in csv.DictReader(file):
            key = row["join_key"]
            partition = partition_for(
                row["row_id"], args.partitions, args.platform
            )
            broadcast_key_loads[key][partition] += 1 + freq_b[key]

    strategies = {}
    for strategy in ["BROADCAST", "SALTING", "RANGE", "HYBRID"]:
        if strategy == "BROADCAST":
            replicated_b = (args.workers - 1) * n_b
            communication = args.workers * bytes_b
        elif strategy == "SALTING" and args.platform == "hadoop":
            replicated_b = (args.salt_buckets - 1) * n_b
            communication = bytes_a + args.salt_buckets * bytes_b
        elif strategy == "SALTING":
            replicated_b = (args.salt_buckets - 1) * heavy_b_records
            communication = (
                bytes_a + bytes_b
                + (args.salt_buckets - 1) * heavy_b_bytes
            )
        elif strategy == "HYBRID":
            replicated_b = (args.salt_buckets - 1) * heavy_b_records
            communication = (
                bytes_a + bytes_b
                + (args.salt_buckets - 1) * heavy_b_bytes
            )
        else:
            replicated_b = 0
            communication = bytes_a + bytes_b

        computation = n_a + n_b + replicated_b + total_join_pairs

        loads = [0.0] * args.partitions
        for key, work in join_pairs.items():
            if strategy == "BROADCAST":
                for partition, task_work in enumerate(
                    broadcast_key_loads[key]
                ):
                    loads[partition] += task_work
                continue

            salted = (
                strategy == "HYBRID" and key in heavy_keys
            ) or (
                strategy == "SALTING"
                and (args.platform == "hadoop" or key in heavy_keys)
            )

            if strategy == "RANGE":
                digits = "".join(c for c in key if c.isdigit())
                key_number = int(digits) if digits else 0
                partition = min(
                    args.partitions - 1,
                    key_number * args.partitions
                    // max(args.range_max_keys, 1)
                )
                loads[partition] += work

            elif salted:
                for salt in range(args.salt_buckets):
                    partition = partition_for(
                        f"{key}#{salt}", args.partitions, args.platform
                    )
                    loads[partition] += work / args.salt_buckets
            else:
                partition = partition_for(key, args.partitions, args.platform)
                loads[partition] += work

        strategies[strategy] = {
            "estimated_communication_bytes": communication,
            "replicated_b_records": replicated_b,
            "computation_proxy": computation,
            "estimated_imbalance_ratio": round(
                calculate_imbalance(loads), 4
            ),
            "partition_workloads": loads
        }

    results = {
        "platform": args.platform,
        "dataset": str(folder),
        "input": {
            "records_a": n_a,
            "records_b": n_b,
            "bytes_a": bytes_a,
            "bytes_b": bytes_b,
            "distinct_keys": len(set(freq_a) | set(freq_b)),
            "heavy_keys": sorted(heavy_keys),
            "heavy_key_count": len(heavy_keys),
            "heavy_b_records": heavy_b_records,
            "join_output_pairs": total_join_pairs
        },
        "settings": vars(args),
        "models": {
            "communication": "Estimated logical data-transfer bytes",
            "computation": "Input records + replicated B records + join output pairs",
            "imbalance": "Maximum modeled partition workload / average workload"
        },
        "strategies": strategies
    }

    output = Path("results") / f"cost_models_{folder.name}_{args.platform}.json"
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(results, indent=2))

    print("\nBD-13 COST MODEL RESULTS")
    print("-" * 75)
    print(f"Platform: {args.platform}")
    print(f"Join output pairs: {total_join_pairs:,}")
    print(f"Heavy keys: {len(heavy_keys)}")
    print("-" * 75)
    print(f"{'Strategy':<14}{'Communication (bytes)':>23}"
          f"{'Computation proxy':>22}{'Imbalance':>14}")

    for name, result in strategies.items():
        print(
            f"{name:<14}"
            f"{result['estimated_communication_bytes']:>23,}"
            f"{result['computation_proxy']:>22,}"
            f"{result['estimated_imbalance_ratio']:>14.3f}"
        )

    print(f"\nSaved results to: {output}")


if __name__ == "__main__":
    main()

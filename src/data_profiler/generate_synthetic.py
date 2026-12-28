
import argparse
import csv
import json
import random
from collections import Counter
from pathlib import Path


def generate_table(name, rows, keys, weights, rng):
    sampled_keys = rng.choices(keys, weights=weights, k=rows)

    output = []
    for row_id, key in enumerate(sampled_keys):
        output.append({
            "row_id": row_id,
            "join_key": key,
            "value": rng.randint(1, 10000)
        })

    return output


def calculate_statistics(table):
    frequencies = Counter(row["join_key"] for row in table)
    total = len(table)

    top_key, top_count = frequencies.most_common(1)[0]

    return {
        "total_records": total,
        "distinct_keys": len(frequencies),
        "most_frequent_key": top_key,
        "most_frequent_key_count": top_count,
        "most_frequent_key_share": round(top_count / total, 6),
        "key_frequencies": dict(frequencies)
    }


def save_csv(table, filepath):
    with open(filepath, "w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["row_id", "join_key", "value"]
        )
        writer.writeheader()
        writer.writerows(table)


def main():
    parser = argparse.ArgumentParser(
        description="Generate synthetic datasets for BD-13."
    )

    parser.add_argument("--rows-a", type=int, default=100000)
    parser.add_argument("--rows-b", type=int, default=100000)
    parser.add_argument("--num-keys", type=int, default=1000)

    parser.add_argument(
        "--distribution",
        choices=["uniform", "moderate", "zipf"],
        default="uniform"
    )

    parser.add_argument("--zipf-exponent", type=float, default=1.2)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument(
        "--output-dir",
        default="data/generated"
    )

    args = parser.parse_args()

    if args.rows_a <= 0 or args.rows_b <= 0:
        parser.error("Row counts must be positive.")

    if args.num_keys <= 0:
        parser.error("Number of keys must be positive.")

    if args.zipf_exponent <= 0:
        parser.error("Zipf exponent must be positive.")

    rng = random.Random(args.seed)

    keys = [f"K{i:05d}" for i in range(args.num_keys)]

    if args.distribution == "uniform":
        weights = [1.0] * args.num_keys
    elif args.distribution == "moderate":
        weights = [
            1.0 / (rank ** 0.5)
            for rank in range(1, args.num_keys + 1)
        ]
    else:
        weights = [
            1.0 / (rank ** args.zipf_exponent)
            for rank in range(1, args.num_keys + 1)
        ]

    table_a = generate_table(
        "A", args.rows_a, keys, weights, rng
    )

    table_b = generate_table(
        "B", args.rows_b, keys, weights, rng
    )

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    save_csv(table_a, output_dir / "table_A.csv")
    save_csv(table_b, output_dir / "table_B.csv")

    stats_a = calculate_statistics(table_a)
    stats_b = calculate_statistics(table_b)

    frequencies_a = Counter(
        row["join_key"] for row in table_a
    )
    frequencies_b = Counter(
        row["join_key"] for row in table_b
    )

    expected_join_pairs = sum(
        count_a * frequencies_b.get(key, 0)
        for key, count_a in frequencies_a.items()
    )

    metadata = {
        "project": "BD-13",
        "distribution": args.distribution,
        "zipf_exponent": (
            args.zipf_exponent
            if args.distribution == "zipf"
            else None
        ),
        "seed": args.seed,
        "number_of_keys": args.num_keys,
        "table_A": stats_a,
        "table_B": stats_b,
        "inner_join_output_pairs": expected_join_pairs
    }

    with open(output_dir / "metadata.json", "w") as file:
        json.dump(metadata, file, indent=4)

    print("\nDataset generation completed!")
    print(f"Distribution: {args.distribution}")
    print(f"Table A records: {args.rows_a}")
    print(f"Table B records: {args.rows_b}")
    print(f"Distinct keys: {args.num_keys}")
    print(f"Expected inner join pairs: {expected_join_pairs}")
    print(f"Output directory: {output_dir}")


if __name__ == "__main__":
    main()

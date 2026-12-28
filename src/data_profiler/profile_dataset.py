
import argparse
import csv
import json
import math
from collections import Counter
from pathlib import Path


def profile_table(filepath):
    frequencies = Counter()
    total_records = 0

    with open(filepath, "r", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            frequencies[row["join_key"]] += 1
            total_records += 1

    if total_records == 0:
        raise ValueError(f"No records found in {filepath}")

    counts = list(frequencies.values())

    distinct_keys = len(counts)
    average = total_records / distinct_keys
    maximum = max(counts)

    variance = sum(
        (count - average) ** 2 for count in counts
    ) / distinct_keys

    std_dev = math.sqrt(variance)
    cv = std_dev / average if average else 0

    top_keys = frequencies.most_common(10)

    return {
        "file": filepath.name,
        "total_records": total_records,
        "distinct_keys": distinct_keys,
        "average_frequency": round(average, 4),
        "maximum_frequency": maximum,
        "maximum_to_average_ratio": round(
            maximum / average, 4
        ),
        "standard_deviation": round(std_dev, 4),
        "coefficient_of_variation": round(cv, 4),
        "most_frequent_key": top_keys[0][0],
        "top_10_keys": [
            {"key": key, "frequency": count}
            for key, count in top_keys
        ]
    }


def main():
    parser = argparse.ArgumentParser(
        description="Profile synthetic join datasets."
    )

    parser.add_argument(
        "--input-dir",
        default="data/generated"
    )

    args = parser.parse_args()

    input_dir = Path(args.input_dir)

    if not input_dir.exists():
        parser.error(f"Directory does not exist: {input_dir}")

    profiles = {}

    for table_name in ["table_A.csv", "table_B.csv"]:
        filepath = input_dir / table_name

        if not filepath.exists():
            parser.error(f"Missing file: {filepath}")

        profiles[table_name] = profile_table(filepath)

    print("\n========== DATASET PROFILE ==========")
    print(f"Directory: {input_dir}")

    for name, stats in profiles.items():
        print(f"\n--- {name} ---")
        print(f"Records: {stats['total_records']}")
        print(f"Distinct keys: {stats['distinct_keys']}")
        print(f"Average frequency: {stats['average_frequency']}")
        print(f"Maximum frequency: {stats['maximum_frequency']}")
        print(
            "Max-to-average ratio:",
            stats["maximum_to_average_ratio"]
        )
        print(
            "Coefficient of variation:",
            stats["coefficient_of_variation"]
        )
        print("Top 10 keys:")

        for item in stats["top_10_keys"]:
            print(f"  {item['key']}: {item['frequency']}")

    output_file = input_dir / "profile.json"

    with open(output_file, "w") as file:
        json.dump(profiles, file, indent=4)

    print(f"\nProfile saved to: {output_file}")


if __name__ == "__main__":
    main()

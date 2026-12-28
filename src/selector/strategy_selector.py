
import argparse
import json
from pathlib import Path


def select_strategy(data, max_imbalance, max_broadcast_bytes):
    strategies = data["strategies"]

    feasible = {}

    for name, metrics in strategies.items():
        if metrics["estimated_imbalance_ratio"] > max_imbalance:
            continue

        if (
            name == "BROADCAST"
            and metrics["estimated_communication_bytes"] > max_broadcast_bytes
        ):
            continue

        feasible[name] = metrics

    if feasible:
        selected = min(
            feasible,
            key=lambda name: (
                feasible[name]["estimated_communication_bytes"],
                feasible[name]["computation_proxy"]
            )
        )
        reason = "Lowest estimated communication among feasible strategies."
    else:
        selected = min(
            strategies,
            key=lambda name: (
                strategies[name]["estimated_imbalance_ratio"],
                strategies[name]["estimated_communication_bytes"]
            )
        )
        reason = "No strategy met all constraints; selected lowest predicted imbalance."

    return selected, reason, feasible


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--max-imbalance", type=float, default=1.5)
    parser.add_argument("--max-broadcast-bytes", type=int, default=1000000)
    args = parser.parse_args()

    with open(args.input) as file:
        data = json.load(file)

    selected, reason, feasible = select_strategy(
        data,
        args.max_imbalance,
        args.max_broadcast_bytes
    )

    print("\nBD-13 STRATEGY SELECTOR")
    print("-" * 55)
    print(f"Platform: {data['platform']}")
    print(f"Dataset: {data['dataset']}")
    print(f"Maximum allowed imbalance: {args.max_imbalance}")
    print(f"Maximum broadcast bytes: {args.max_broadcast_bytes:,}")
    print("-" * 55)

    print("Feasible strategies:")
    if feasible:
        for name in feasible:
            print(f"  {name}")
    else:
        print("  None")

    print("-" * 55)
    print(f"Selected strategy: {selected}")
    print(f"Reason: {reason}")
    print("-" * 55)


if __name__ == "__main__":
    main()

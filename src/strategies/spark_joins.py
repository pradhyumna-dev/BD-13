
import argparse
import bisect
import json
import os
import time
import shutil
from pathlib import Path

from pyspark.sql import SparkSession, Row, functions as F
from pyspark.sql.functions import broadcast


def load_table(spark, path):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(path)
    )


def join_tables(left, right):
    a = left.alias("a")
    b = right.alias("b")

    return (
        a.join(b, F.col("a.join_key") == F.col("b.join_key"), "inner")
        .select(
            F.col("a.join_key").alias("join_key"),
            F.col("a.row_id").alias("a_row_id"),
            F.col("a.value").alias("a_value"),
            F.col("b.row_id").alias("b_row_id"),
            F.col("b.value").alias("b_value"),
        )
    )


def join_salted_tables(left, right):
    a = left.alias("a")
    b = right.alias("b")

    return (
        a.join(
            b,
            (F.col("a.join_key") == F.col("b.join_key"))
            & (F.col("a.salt") == F.col("b.salt")),
            "inner"
        )
        .select(
            F.col("a.join_key").alias("join_key"),
            F.col("a.row_id").alias("a_row_id"),
            F.col("a.value").alias("a_value"),
            F.col("b.row_id").alias("b_row_id"),
            F.col("b.value").alias("b_value"),
        )
    )


def find_heavy_keys(left, right, threshold=2.0):
    """Identify keys whose frequency is unusually high in either table."""
    a_counts = left.groupBy("join_key").count().withColumnRenamed(
        "count", "count_a"
    )
    b_counts = right.groupBy("join_key").count().withColumnRenamed(
        "count", "count_b"
    )

    combined = (
        a_counts.join(b_counts, "join_key", "full")
        .fillna(0, subset=["count_a", "count_b"])
    )

    avg_a = left.count() / max(left.select("join_key").distinct().count(), 1)
    avg_b = right.count() / max(right.select("join_key").distinct().count(), 1)

    return combined.filter(
        (F.col("count_a") > threshold * avg_a)
        | (F.col("count_b") > threshold * avg_b)
    ).select("join_key")


def add_salt(left, right, heavy_keys, salt_buckets):
    """Salt heavy-key rows on the left and replicate matching right rows."""
    
    # Mark heavy keys using a left-semi join.
    heavy_left = left.join(heavy_keys, "join_key", "left_semi")
    normal_left = left.join(heavy_keys, "join_key", "left_anti")

    heavy_left = heavy_left.withColumn(
        "salt",
        F.pmod(F.xxhash64("row_id"), F.lit(salt_buckets))
    )
    normal_left = normal_left.withColumn("salt", F.lit(0))

    heavy_right = right.join(heavy_keys, "join_key", "left_semi")
    normal_right = right.join(heavy_keys, "join_key", "left_anti")

    heavy_right = (
        heavy_right
        .withColumn(
            "salt",
            F.explode(F.sequence(F.lit(0), F.lit(salt_buckets - 1)))
        )
    )
    normal_right = normal_right.withColumn("salt", F.lit(0))

    return (
        heavy_left.unionByName(normal_left),
        heavy_right.unionByName(normal_right)
    )


def broadcast_join(left, right):
    return join_tables(left, broadcast(right))


def salting_join(left, right, heavy_keys, salt_buckets):
    salted_left, salted_right = add_salt(
        left, right, heavy_keys, salt_buckets
    )
    return join_salted_tables(salted_left, salted_right)


def range_partition_join(left, right, partitions):
    # Collect distinct join keys to establish common range boundaries.
    keys = (
        left.select("join_key")
        .union(right.select("join_key"))
        .distinct()
        .orderBy("join_key")
        .rdd.map(lambda row: row[0])
        .collect()
    )

    boundaries = [
        keys[(i * len(keys)) // partitions]
        for i in range(1, partitions)
    ] if keys else []

    # Both tables use exactly the same range partition function.
    def range_partition(key):
        return bisect.bisect_right(boundaries, key)

    left_rdd = (
        left.select("join_key", "row_id", "value")
        .rdd.map(lambda row: (
            row["join_key"],
            (row["row_id"], row["value"])
        ))
        .partitionBy(partitions, range_partition)
    )

    right_rdd = (
        right.select("join_key", "row_id", "value")
        .rdd.map(lambda row: (
            row["join_key"],
            (row["row_id"], row["value"])
        ))
        .partitionBy(partitions, range_partition)
    )

    joined_rdd = left_rdd.join(right_rdd, numPartitions=partitions)

    result_rdd = joined_rdd.map(
        lambda item: Row(
            join_key=item[0],
            a_row_id=item[1][0][0],
            a_value=item[1][0][1],
            b_row_id=item[1][1][0],
            b_value=item[1][1][1]
        )
    )

    return left.sparkSession.createDataFrame(result_rdd)


def hybrid_join(left, right, heavy_keys, salt_buckets):
    # Process heavy keys with salting.
    heavy_left = left.join(heavy_keys, "join_key", "left_semi")
    heavy_right = right.join(heavy_keys, "join_key", "left_semi")

    salted_left, salted_right = add_salt(
        heavy_left, heavy_right, heavy_keys, salt_buckets
    )
    heavy_result = join_salted_tables(salted_left, salted_right)

    # Process all remaining keys with a regular join.
    normal_left = left.join(heavy_keys, "join_key", "left_anti")
    normal_right = right.join(heavy_keys, "join_key", "left_anti")
    normal_result = join_tables(normal_left, normal_right)

    return heavy_result.unionByName(normal_result)




def read_spark_event_metrics(event_dir, strategies):
    stage_groups = {}
    stage_metrics = {}

    for event_file in Path(event_dir).glob("*"):
        if not event_file.is_file():
            continue

        with event_file.open(errors="replace") as f:
            for line in f:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    continue

                if event.get("Event") == "SparkListenerJobStart":
                    props = event.get("Properties") or {}
                    group = props.get("spark.jobGroup.id")
                    if group:
                        stage_groups.setdefault(group, set()).update(
                            event.get("Stage IDs", [])
                        )

                elif event.get("Event") == "SparkListenerTaskEnd":
                    stage_id = event.get("Stage ID")
                    metrics = event.get("Task Metrics") or {}
                    if stage_id is None or not metrics:
                        continue

                    shuffle = metrics.get("Shuffle Write Metrics") or {}
                    values = stage_metrics.setdefault(stage_id, {
                        "shuffle_write_bytes": 0,
                        "memory_spilled_bytes": 0,
                        "disk_spilled_bytes": 0,
                        "executor_run_time_ms": 0
                    })

                    values["shuffle_write_bytes"] += shuffle.get(
                        "Shuffle Bytes Written", 0
                    )
                    values["memory_spilled_bytes"] += metrics.get(
                        "Memory Bytes Spilled", 0
                    )
                    values["disk_spilled_bytes"] += metrics.get(
                        "Disk Bytes Spilled", 0
                    )
                    values["executor_run_time_ms"] += metrics.get(
                        "Executor Run Time", 0
                    )

    results = {}
    for name in strategies:
        stage_ids = stage_groups.get(f"BD13_{name}", set())
        totals = {
            "shuffle_write_bytes": 0,
            "memory_spilled_bytes": 0,
            "disk_spilled_bytes": 0,
            "executor_run_time_ms": 0
        }

        for stage_id in stage_ids:
            values = stage_metrics.get(stage_id, {})
            for key in totals:
                totals[key] += values.get(key, 0)

        totals["stages_counted"] = len(stage_ids)
        results[name] = totals

    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", default="data/test_small")
    parser.add_argument("--partitions", type=int, default=4)
    parser.add_argument("--salt-buckets", type=int, default=8)
    parser.add_argument("--heavy-threshold", type=float, default=2.0)
    args = parser.parse_args()

    if args.partitions < 1 or args.salt_buckets < 1:
        parser.error("partitions and salt-buckets must be positive")

    dataset_name = Path(args.input_dir).name
    event_dir = Path("results/spark-events") / dataset_name

    if event_dir.exists():
        shutil.rmtree(event_dir)
    event_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BD-13-Skew-Join-Strategies")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", str(args.partitions))
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.eventLog.enabled", "true")
        .config("spark.eventLog.dir", "file://" + str(event_dir.resolve()))
        .config("spark.eventLog.compress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    left = load_table(spark, os.path.join(args.input_dir, "table_A.csv"))
    right = load_table(spark, os.path.join(args.input_dir, "table_B.csv"))

    heavy_keys = find_heavy_keys(left, right, args.heavy_threshold)
    heavy_key_count = heavy_keys.count()

    print("\nIdentified heavy keys:", heavy_key_count)

    strategies = {
        "BROADCAST": lambda: broadcast_join(left, right),
        "SALTING": lambda: salting_join(
            left, right, heavy_keys, args.salt_buckets
        ),
        "RANGE": lambda: range_partition_join(
            left, right, args.partitions
        ),
        "HYBRID": lambda: hybrid_join(
            left, right, heavy_keys, args.salt_buckets
        ),
    }

    measurements = {
        "platform": "spark",
        "spark_version": spark.version,
        "dataset": args.input_dir,
        "settings": {
            "partitions": args.partitions,
            "salt_buckets": args.salt_buckets,
            "heavy_threshold": args.heavy_threshold,
            "adaptive_execution": spark.conf.get(
                "spark.sql.adaptive.enabled"
            )
        },
        "heavy_key_count": heavy_key_count,
        "strategies": {}
    }

    spark.sparkContext.setJobGroup(
        "BD13_STANDARD", "BD-13 standard join"
    )
    start = time.perf_counter()
    expected_count = join_tables(left, right).count()
    baseline_time = time.perf_counter() - start

    measurements["standard_join"] = {
        "output_records": expected_count,
        "execution_time_seconds": round(baseline_time, 4)
    }

    print(f"\nStandard join count: {expected_count:,}")
    print(f"Standard join time: {baseline_time:.2f} seconds")

    print("\n--- Strategy Results ---")

    for name, build_join in strategies.items():
        spark.sparkContext.setJobGroup(
            f"BD13_{name}", f"BD-13 {name} join"
        )
        start = time.perf_counter()
        result = build_join()
        actual_count = result.count()
        elapsed = time.perf_counter() - start

        status = actual_count == expected_count
        plan = result._jdf.queryExecution().executedPlan().toString()

        measurements["strategies"][name] = {
            "output_records": actual_count,
            "execution_time_seconds": round(elapsed, 4),
            "correctness": status,
            "physical_plan": plan,
            "shuffle_bytes": None,
            "spilled_bytes": None,
            "shuffle_metrics_status": "Not collected yet"
        }

        print(
            f"{name}: count={actual_count:,}, "
            f"time={elapsed:.2f}s, "
            f"correctness={'PASS' if status else 'FAIL'}"
        )

    output_dir = Path("results/measurements")
    output_dir.mkdir(parents=True, exist_ok=True)
    dataset_name = Path(args.input_dir).name
    output_path = output_dir / f"{dataset_name}_spark.json"

    output_path.write_text(json.dumps(measurements, indent=2))

    spark.stop()

    event_metrics = read_spark_event_metrics(
        event_dir, list(strategies.keys())
    )

    for name, metrics in event_metrics.items():
        measurements["strategies"][name].update(metrics)
        measurements["strategies"][name]["shuffle_metrics_status"] = (
            "Collected from Spark event log"
        )

    output_path.write_text(json.dumps(measurements, indent=2))

    print(f"\nSpark event logs: {event_dir}")
    print(f"Saved Spark measurements with metrics: {output_path}")

    for name, metrics in event_metrics.items():
        print(
            f"{name}: shuffle={metrics['shuffle_write_bytes']:,} bytes, "
            f"memory spill={metrics['memory_spilled_bytes']:,} bytes, "
            f"disk spill={metrics['disk_spilled_bytes']:,} bytes, "
            f"stages={metrics['stages_counted']}"
        )


if __name__ == "__main__":
    main()

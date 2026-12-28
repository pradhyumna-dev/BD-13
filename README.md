# BD-13: Analytical Cost Models and Selector for Skew-Join Strategies

A Big Data research project for modeling, analyzing, and mitigating join key skew across **Apache Hadoop 3.3.6** and **Apache Spark 3.5.8**.

The repository implements four join strategies (**Broadcast**, **Salting**, **Range-Partition**, and **Hybrid**), three analytical cost models (**Communication Cost**, **Computation Cost**, and **Workload Imbalance Cost**), a constraint-based **Strategy Selector**, synthetic data generation and profiling utilities, and repeated benchmarking/validation harnesses.

> **Status & Scope Note:** Core algorithms, analytical cost models, strategy selection, synthetic benchmarks (`test_moderate`, `test_zipf`), and an additional bounded real-world NYC Yellow Taxi batch experiment (`nyc_sample_10k`) are complete in a local environment. Official scope items still pending include **TPC-H**, **static daily-partitioned click logs**, **Spark AQE** and **Hadoop default reduce-side join** baselines, formal automated test suites, and distributed cluster validation. See [HANDOVER.md](HANDOVER.md) for full scope governance and pending work.

---

## 1. Research Objective

Join skew degrades distributed execution by overloading partitions assigned to heavy-hitter keys, causing stragglers and uneven memory/shuffle pressure. Conversely, explicit skew-handling strategies introduce replication, extra shuffles, or sampling overhead that can underperform simpler joins on small or moderately sized relations.

**BD-13** investigates:
1. **Analytical Cost Modeling:** Formulating logical **Communication Cost**, **Computation Cost**, and **Workload Imbalance Cost** models for Hadoop MapReduce and Spark.
2. **Automated Strategy Selection:** Selecting the lowest-cost feasible strategy among **Broadcast**, **Salting**, **Range-Partition**, and **Hybrid** using profiled dataset statistics and imbalance/broadcast constraints.
3. **Empirical Validation:** Verifying join correctness, comparing wall-clock/execution runtimes and shuffle counters across repeated runs, and measuring selector regret.

---

## 2. Implemented Join Strategies

All strategies execute an inner equijoin on `join_key` over CSV relations `(row_id, join_key, value)`.

| Strategy | Hadoop 3.3.6 ([`SkewJoin.java`](src/hadoop/java/SkewJoin.java)) | Apache Spark 3.5.8 ([`spark_joins.py`](src/strategies/spark_joins.py)) |
| :--- | :--- | :--- |
| **Broadcast (`BROADCAST`)** | Map-only job (`BroadcastMapper`, `numReduceTasks = 0`) loading `table_B.csv` from Distributed Cache into an in-memory map. | `F.broadcast(right)` producing `BroadcastHashJoin` (auto-broadcast and AQE otherwise disabled). |
| **Salting (`SALTING`)** | Salts all `table_A` rows (`Math.floorMod(row_id.hashCode(), saltCount)`) and replicates all `table_B` rows across all salt buckets. | Dynamically identifies heavy keys (`find_heavy_keys`, default threshold `2.0`), salts heavy `table_A` rows (`xxhash64(row_id)`), and explodes heavy `table_B` rows across buckets. |
| **Range-Partition (`RANGE`)** | Uses `RangePartitioner` (`min(reducers - 1, number * reducers / maxKeys)`). Fixed to strip `'K'` only when present and parse numeric keys directly; `range_max_keys` is auto-derived (`max(keys) + 1`). | Collects sorted distinct keys, derives split boundaries (`bisect_right`), and joins RDDs partitioned into `partitions` range buckets. |
| **Hybrid (`HYBRID`)** | Salts and replicates only keys supplied via `bd13.heavy.keys` (`benchmark_hadoop.py` passes top-8 `table_A.csv` keys); non-heavy keys use `salt = 0`. | Splits both tables into heavy (`left_semi`) and non-heavy (`left_anti`) subsets, applying salting only to heavy keys and standard join to normal keys. |

*Baseline note:* A Spark standard non-AQE join (`BD13_STANDARD`) is implemented and benchmarked inside [`src/strategies/spark_joins.py`](src/strategies/spark_joins.py).

---

## 3. Analytical Cost Models & Selector

Implemented in [`src/cost_models/cost_models.py`](src/cost_models/cost_models.py) and [`src/selector/strategy_selector.py`](src/selector/strategy_selector.py) (background metrics in [`docs/cost_model_research.md`](docs/cost_model_research.md)):

- **Communication Cost (`estimated_communication_bytes`):** Logical CSV payload bytes transferred (`workers * bytes_b` for `BROADCAST`; `bytes_a + salt_buckets * bytes_b` for Hadoop `SALTING`; `bytes_a + bytes_b + (salt_buckets - 1) * heavy_b_bytes` for Spark `SALTING` and both-platform `HYBRID`; `bytes_a + bytes_b` for `RANGE`).
- **Computation Cost (`computation_proxy`):** `records_a + records_b + replicated_b_records + join_output_pairs`.
- **Workload Imbalance Cost (`estimated_imbalance_ratio`):** `max(partition_workloads) / mean(partition_workloads)` modeled across `partitions` using `java_hash` for hashed/salted keys, `row_id` hashing for `BROADCAST`, and `key_number * partitions // range_max_keys` for `RANGE` (with `range_max_keys` auto-derived from the dataset).
- **Strategy Selector:** Filters strategies exceeding `max_imbalance` (default `1.5`) or `max_broadcast_bytes` (default `1,000,000` bytes for `BROADCAST`), selects minimum `(estimated_communication_bytes, computation_proxy)` among feasible strategies, and falls back to minimum `(estimated_imbalance_ratio, estimated_communication_bytes)` if none are feasible.

---

## 4. Environments & Repository Structure

- **Environments:** **Hadoop 3.3.6** (local HDFS/YARN MapReduce; runnable JAR at [`src/hadoop/jars/bd13-skew-joins.jar`](src/hadoop/jars/bd13-skew-joins.jar)), **Apache Spark 3.5.8** (`local[*]`, AQE disabled, event logging enabled), and **Python 3**.

```text
BD-13/
├── README.md                                  # Concise project overview and summary results
├── HANDOVER.md                                # Official scope, governance, status, and handover notes
├── .gitignore                                 # Ignores __pycache__, .pyc, .class, temp logs/caches
├── docs/
│   └── cost_model_research.md                 # Analytical modeling definitions and validation plan
├── src/
│   ├── data_profiler/
│   │   ├── generate_synthetic.py              # Synthetic CSV generator (uniform, moderate, zipf)
│   │   └── profile_dataset.py                 # Key frequency, CV, max/avg ratio profiler
│   ├── cost_models/cost_models.py             # Analytical communication, computation, imbalance models
│   ├── selector/strategy_selector.py          # Constraint-based strategy selector
│   ├── hadoop/
│   │   ├── java/SkewJoin.java                 # MapReduce implementations (Broadcast, Salting, Range, Hybrid)
│   │   ├── classes/                           # Compiled Java .class files
│   │   └── jars/bd13-skew-joins.jar           # Runnable Hadoop JAR
│   ├── strategies/spark_joins.py              # Spark 3.5.8 strategies, standard join, event-log metrics
│   └── evaluation/
│       ├── benchmark_hadoop.py                # Repeated Hadoop runner (1 warm-up + N measured runs)
│       ├── benchmark_hadoop_range_only.py     # Corrected Hadoop RANGE repeated runner
│       ├── benchmark_spark.py                 # Repeated Spark runner (1 warm-up + N measured runs)
│       ├── collect_results.py                 # Single-run Hadoop counter collector
│       └── validate_models.py                 # Model vs. benchmark comparison script
├── data/
│   ├── test_moderate/                         # Moderate skew synthetic data (5k x 5k, 100 keys)
│   ├── test_zipf/                             # Zipf skew synthetic data (5k x 5k, alpha=1.2)
│   ├── test_small/                            # Uniform synthetic data (5k x 5k)
│   ├── generated/                             # Larger generated datasets (100k x 100k)
│   └── real_world/nyc_taxi/
│       ├── raw/yellow_tripdata_2024-01.parquet
│       └── processed/nyc_sample_10k/          # Bounded historical batch sample (10k x 10k)
└── results/
    ├── cost_models_*.json                     # Analytical model outputs
    ├── measurements/                          # Single-run measurement JSONs
    ├── spark-events/                          # Spark event logs
    └── evaluation/
        ├── experimental_analysis.md           # Detailed experimental analysis & tables
        ├── consolidated_validation.csv        # Consolidated validation records
        ├── *_validation.json                  # Per-platform/dataset validation reports
        ├── repeated_runs/                     # Spark repeated benchmark runs & summaries
        ├── repeated_hadoop/                   # Hadoop repeated benchmark runs & summaries
        └── range_corrected/                   # Corrected Hadoop RANGE runs & wall-clock comparisons
```

---

## 5. Datasets

- **Moderate (`data/test_moderate/`):** `5,000 × 5,000` rows, `100` `K`-prefixed keys (`1 / rank^0.5`, seed `42`, `8` heavy keys, `371,380` expected join rows).
- **Zipf (`data/test_zipf/`):** `5,000 × 5,000` rows, `100` `K`-prefixed keys (`1 / rank^1.2`, seed `42`, `9` heavy keys, `2,676,225` expected join rows).
- **NYC Taxi Sample (`data/real_world/nyc_taxi/processed/nyc_sample_10k/`):** Bounded `10,000 × 10,000` independent random sample (`seed = 42`) from historical January 2024 NYC Yellow Taxi Trip Records Parquet (`2,964,624` records). Table A uses `PULocationID` (`150` keys), Table B uses `DOLocationID` (`199` keys, `137` common), value is `trip_distance`, and expected join output is `2,266,944` rows. This is **historical batch data** (not real-time streaming); the full self-join was not executed because its estimated output is approximately **197.2 billion records**.
- Additional unbenchmarked synthetic data exists in [`data/test_small/`](data/test_small/) (`5k × 5k` uniform) and [`data/generated/`](data/generated/) (`100k × 100k` uniform, moderate, and zipf).

---

## 6. Installation & Execution

Requires Java JDK, **Hadoop 3.3.6** (`hadoop`, `hdfs`, local HDFS/YARN running for MapReduce), **Spark 3.5.8** / **PySpark**, and **Python 3**.

```bash
# 1. Build Hadoop JAR (optional; prebuilt JAR is included)
mkdir -p src/hadoop/classes src/hadoop/jars
javac -cp "$(hadoop classpath)" -d src/hadoop/classes src/hadoop/java/SkewJoin.java
jar -cvf src/hadoop/jars/bd13-skew-joins.jar -C src/hadoop/classes .

# 2. Generate and profile synthetic data
python3 src/data_profiler/generate_synthetic.py --rows-a 5000 --rows-b 5000 --num-keys 100 --distribution zipf --zipf-exponent 1.2 --seed 42 --output-dir data/test_zipf
python3 src/data_profiler/profile_dataset.py --input-dir data/test_zipf

# 3. Run analytical cost models (range_max_keys auto-derived) and strategy selector
python3 src/cost_models/cost_models.py --input-dir data/test_moderate --platform hadoop --partitions 4 --salt-buckets 4 --heavy-threshold 2.0 --workers 4
python3 src/selector/strategy_selector.py --input results/cost_models_test_moderate_hadoop_range_corrected.json --max-imbalance 1.5 --max-broadcast-bytes 1000000

# 4. Run repeated Spark benchmark (1 warm-up + 5 measured runs)
python3 src/evaluation/benchmark_spark.py --input-dir data/test_moderate --runs 5 --partitions 4 --salt-buckets 4

# 5. Stage data in HDFS and run repeated Hadoop benchmark (or corrected RANGE-only benchmark)
hdfs dfs -mkdir -p /bd13/moderate/A /bd13/moderate/B
hdfs dfs -put -f data/test_moderate/table_A.csv /bd13/moderate/A/
hdfs dfs -put -f data/test_moderate/table_B.csv /bd13/moderate/B/
python3 src/evaluation/benchmark_hadoop.py --input-dir data/test_moderate --hdfs-base /bd13/moderate --runs 5 --reducers 4 --salt-buckets 4
python3 -m src.evaluation.benchmark_hadoop_range_only --input-dir data/test_moderate --hdfs-base /bd13/moderate --runs 5 --reducers 4

# 6. Validate analytical cost models against repeated summaries
python3 src/evaluation/validate_models.py --cost-model results/cost_models_test_moderate_spark_range_corrected.json --evaluation-dir results/evaluation --max-imbalance 1.5
```

---

## 7. Benchmarking, Validation & Summary Results

Every benchmark executed **1 warm-up run** (excluded) followed by **5 measured runs** (`4` partitions/reducers, `4` salt buckets, `heavy_threshold = 2.0`), with exact output record-count verification in every run. Detailed per-run statistics and historical records are in [`results/evaluation/experimental_analysis.md`](results/evaluation/experimental_analysis.md) and [`results/evaluation/consolidated_validation.csv`](results/evaluation/consolidated_validation.csv).

### 7.1 Final Corrected Hadoop Results (Mean Wall-Clock Seconds)

Final Hadoop comparisons use Python wall-clock seconds consistently across all strategies from [`results/evaluation/range_corrected/test_moderate/final_wall_time_comparison.json`](results/evaluation/range_corrected/test_moderate/final_wall_time_comparison.json) and [`results/evaluation/range_corrected/nyc_sample_10k/final_wall_time_comparison.json`](results/evaluation/range_corrected/nyc_sample_10k/final_wall_time_comparison.json).

**Synthetic Moderate (`test_moderate` — expected output: `371,380` records, all correct):**

| Strategy | Mean (s) | Median (s) | Std dev (s) | Shuffle bytes | Spilled records |
|---|---:|---:|---:|---:|---:|
| BROADCAST | 17.674 | 17.405 | 0.555 | Not reported | 0 |
| SALTING | 30.782 | 30.462 | 0.990 | 566,636 | 50,000 |
| RANGE | 25.245 | 25.180 | 1.328 | 226,712 | 20,000 |
| HYBRID | 31.481 | 31.348 | 0.865 | 305,996 | 27,002 |

**NYC Taxi Sample (`nyc_sample_10k` — expected output: `2,266,944` records, all correct):**

| Strategy | Mean (s) | Median (s) | Std dev (s) | Shuffle bytes | Spilled records |
|---|---:|---:|---:|---:|---:|
| BROADCAST | 14.965 | 15.110 | 0.361 | Not reported | 0 |
| SALTING | 26.750 | 26.298 | 1.215 | 972,114 | 100,000 |
| RANGE | 29.878 | 28.401 | 4.270 | 389,232 | 40,000 |
| HYBRID | 26.711 | 26.750 | 0.516 | 538,587 | 55,228 |

- *RangePartitioner note:* The Hadoop `RANGE` fix preserves `'K'` stripping for `K`-prefixed keys (so earlier synthetic Moderate/Zipf `RANGE` runs were valid for `K`-prefixed keys) while fixing numeric parsing for NYC Taxi IDs and auto-deriving `range_max_keys`. All 5 corrected NYC `RANGE` runs (including one high wall-clock run at `37.325` s) are retained.
- *Zipf note:* Synthetic Zipf (`test_zipf`) was **not** rebenchmarked after the fix; its historical results are preserved in [`results/evaluation/experimental_analysis.md`](results/evaluation/experimental_analysis.md).

### 7.2 Apache Spark 3.5.8 Summary (Unchanged)

| Dataset | BROADCAST Med / Mean (s) | SALTING Med / Mean (s) | RANGE Med / Mean (s) | HYBRID Med / Mean (s) | Standard Join Med (s) |
|---|---:|---:|---:|---:|---:|
| Moderate | 0.4349 / 0.4318 | 1.9120 / 1.8911 | 3.5321 / 3.5195 | 1.9709 / 1.9723 | 0.7029 |
| Zipf | 0.4785 / 0.4769 | 1.9185 / 1.9707 | 8.8094 / 8.8175 | 2.0553 / 2.0761 | 0.8344 |
| NYC Taxi 10k | 0.4860 / 0.4852 | 2.0286 / 2.0391 | 5.7432 / 5.8417 | 2.1214 / 2.1605 | 0.7996 |

- All Spark measured runs passed correctness checks (`memory_spilled_bytes = 0`, `disk_spilled_bytes = 0`). Spark's reported `59`-byte `BROADCAST` shuffle counter reflects task instrumentation overhead, not total broadcast volume.

### 7.3 Cost Model & Selector Summary

- The selector chose `BROADCAST` with **0.0% runtime regret** on all three Spark benchmarks (`workers=1`), corrected NYC Taxi Hadoop (`workers=4`), and historical Zipf Hadoop (`workers=1`).
- On corrected Moderate Hadoop with `workers=4` ([`cost_models_test_moderate_hadoop_range_corrected.json`](results/cost_models_test_moderate_hadoop_range_corrected.json)), `RANGE` is excluded (`imbalance = 2.9305 > 1.5`) and `BROADCAST` (`313,232` bytes) exceeds `HYBRID` (`213,103` bytes), causing the selector to choose `HYBRID` (`80.1045%` regret against single-host local `BROADCAST`); under `workers=1` matching a single local node ([`cost_models_hadoop.json`](results/cost_models_hadoop.json)), `BROADCAST` is selected with `0.0%` regret.

---

## 8. Limitations & Future Work

- **Local Single-Node Environment & Bounded Scale:** Benchmarks ran locally on small inputs (`5k`–`10k` rows); `BROADCAST` fit easily in memory, and full NYC Taxi execution (~197.2 billion output records) was infeasible locally.
- **Metric Boundaries:** Logical payload estimates (`cost_models.py`) are not equivalent to physical shuffle bytes (no communication MAPE reported), and imbalance ratios are analytical predictions rather than measured per-partition task telemetry.
- **Hadoop `HYBRID` Key Count Difference:** On `nyc_sample_10k`, `benchmark_hadoop.py` supplied `8` explicit heavy keys (`table_A.csv` top-8) while `cost_models.py` identified `37` heavy keys (`heavy_threshold = 2.0`).
- **Pending Official Scope:** **TPC-H**, **static daily-partitioned click logs**, **Spark AQE**, **Hadoop default reduce-side join**, formal derivations in `docs/cost_model_research.md`, automated tests, and multi-node cluster experiments remain future work.

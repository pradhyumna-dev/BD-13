# HANDOVER — BD-13: Analytical Cost Models and Selector for Skew-Join Strategies

**Project Code:** BD-13  
**Project Title:** Analytical Cost Models and Selector for Skew-Join Strategies  
**Status:** Core Implementation and Local Synthetic + NYC Taxi Benchmarks Complete; Official Scope Partially Complete

---

## 1. Official Project Scope (Preserved)

All work in this repository remains bounded by the official BD-13 project scope. No official scope items may be added, removed, or silently replaced without explicit approval.

### 1.1 Join Strategies (4)
1. **Broadcast Join**
2. **Salting**
3. **Range-Partition Join**
4. **Hybrid Join**

### 1.2 Closed-Form Analytical Cost Models (3)
1. **Communication Cost**
2. **Computation Cost**
3. **Workload Imbalance Cost**

### 1.3 Execution Platforms (2)
1. **Hadoop 3.3** *(implemented and benchmarked on Hadoop 3.3.6)*
2. **Apache Spark 3.5** *(implemented and benchmarked on Apache Spark 3.5.8)*

### 1.4 Datasets (3)
1. **Zipf-skewed synthetic tables**
2. **TPC-H** *(pending)*
3. **Daily-partitioned click logs** *(static data only; pending)*

> **Additional Real-World Validation Experiment (`nyc_sample_10k`):** An additional bounded experiment using historical January 2024 NYC Yellow Taxi trip records (`data/real_world/nyc_taxi/processed/nyc_sample_10k/`) was executed as supplemental real-world **batch** validation (not real-time streaming). It does **not** replace **TPC-H** or **daily-partitioned click logs (static data only)** in the approved official dataset scope.

### 1.5 Evaluation Metrics (5)
1. **Model Prediction Error**
2. **Selector Accuracy**
3. **Join Time**
4. **Imbalance Ratio**
5. **Shuffle Bytes**

### 1.6 Baselines (4)
1. **Default joins** *(Spark non-AQE standard join evaluated in `src/strategies/spark_joins.py`; Hadoop default join pending)*
2. **Adaptive Query Execution (AQE)** *(pending; explicitly disabled in current Spark runs)*
3. **Broadcast Join**
4. **Salting**

---

## 2. Governance Rules

1. **No Invented Experimental Results:** Never fabricate metrics, timings, errors, or shuffle volumes. Every file in `results/` must originate from actual reproducible runs.
2. **No Invented Mathematical Equations:** Do not claim formal derivations are finalized unless documented and verified in `docs/`.
3. **Strict Scope Adherence:** Preserve all official strategies, models, platforms, approved datasets (**Zipf-skewed synthetic tables**, **TPC-H**, **static daily-partitioned click logs**), evaluation metrics, and baselines.
4. **Preservation of Experimental Evidence:** Historical measurements (including pre-fix Hadoop runs and raw Spark/Hadoop logs) are preserved alongside corrected `range_corrected` comparisons.

---

## 3. Current Workspace Layout

| Path | Responsibility & Status |
| :--- | :--- |
| `README.md` | Concise project overview, architecture, usage, and summary experimental results |
| `HANDOVER.md` | Official scope, governance rules, detailed completion status, limitations, and next steps |
| `.gitignore` | Ignores `__pycache__/`, `*.pyc`, compiled `.class` files (`src/hadoop/classes/`), and temporary logs/caches while preserving `results/` logs, datasets, and `src/hadoop/jars/bd13-skew-joins.jar` |
| `docs/cost_model_research.md` | Analytical cost-model background, platform metric definitions, and validation plan |
| `src/data_profiler/` | `generate_synthetic.py`, `profile_dataset.py` |
| `src/cost_models/` | `cost_models.py` (auto-derives `range_max_keys = max(keys) + 1`, handles `'K'`-prefixed and numeric keys) |
| `src/selector/` | `strategy_selector.py` |
| `src/hadoop/` | `java/SkewJoin.java` (with fixed `RangePartitioner`), `classes/`, and `jars/bd13-skew-joins.jar` |
| `src/strategies/` | `spark_joins.py` (4 Spark join strategies, `BD13_STANDARD` baseline, Spark event-log parser) |
| `src/evaluation/` | `benchmark_hadoop.py`, `benchmark_hadoop_range_only.py`, `benchmark_spark.py`, `collect_results.py`, `validate_models.py` |
| `data/` | `test_moderate/`, `test_zipf/`, `test_small/`, `generated/` (`100k`), `real_world/nyc_taxi/` (`raw/yellow_tripdata_2024-01.parquet` & `processed/nyc_sample_10k/`) |
| `results/` | `cost_models_*.json`, `measurements/`, `spark-events/`, and `evaluation/` (`experimental_analysis.md`, `consolidated_validation.csv`, `*_validation.json`, `repeated_runs/`, `repeated_hadoop/`, `range_corrected/`) |

---

## 4. Implementation and Experiment Status

### 4.1 Completed Implementation
- Synthetic data generator and profiler (`generate_synthetic.py`, `profile_dataset.py`).
- Analytical cost models (`cost_models.py`) and constraint-based selector (`strategy_selector.py`).
- Hadoop 3.3.6 MapReduce implementations (`SkewJoin.java` compiled into `bd13-skew-joins.jar`), including fixed `RangePartitioner` (`startsWith("K")` prefix stripping, direct numeric parsing for non-`K` keys) and auto-derived `range_max_keys` in `cost_models.py`, `benchmark_hadoop.py`, and `benchmark_hadoop_range_only.py`.
- Spark 3.5.8 implementations (`spark_joins.py`) for all 4 strategies, `BD13_STANDARD` baseline, and event-log collection.
- Repeated benchmark harnesses (`benchmark_spark.py`, `benchmark_hadoop.py`, `benchmark_hadoop_range_only.py`) and model validation (`validate_models.py`).

### 4.2 Completed Experiments
- **Synthetic Moderate (`test_moderate`) & Zipf (`test_zipf`) on Spark 3.5.8:** `1` warm-up + `5` measured runs per strategy plus `BD13_STANDARD` baseline; `100%` correctness; `BROADCAST` fastest and selected (`0.0%` regret).
- **Additional NYC Taxi Sample (`nyc_sample_10k`) on Spark 3.5.8:** Bounded `10k × 10k` historical batch sample (`2,266,944` output rows); `1` warm-up + `5` measured runs plus `BD13_STANDARD` baseline; `100%` correctness; `BROADCAST` fastest and selected (`0.0%` regret).
- **Corrected Hadoop 3.3.6 Wall-Clock Benchmarks (`test_moderate` and `nyc_sample_10k`):**
  - Re-ran corrected `RANGE` via `benchmark_hadoop_range_only.py` (`range_max_keys = 100` for Moderate, `266` for NYC Taxi) and consolidated consistent wall-clock comparisons in `results/evaluation/range_corrected/*/final_wall_time_comparison.json`.
  - All `5` measured runs per strategy passed correctness (`371,380` Moderate; `2,266,944` NYC Taxi).
  - On NYC Taxi, all `5` corrected `RANGE` runs are retained (including the high `37.325` s wall-clock run). `BROADCAST` achieved the lowest wall-clock median (`15.110` s) and was selected (`0.0%` regret).
  - On Moderate, `BROADCAST` achieved the lowest wall-clock median (`17.405` s), followed by corrected `RANGE` (`25.180` s), `SALTING` (`30.462` s), and `HYBRID` (`31.348` s). Under `cost_models_test_moderate_hadoop_range_corrected.json` (`workers = 4`), `HYBRID` (`213,103` bytes) was predicted below `BROADCAST` (`313,232` bytes), yielding `80.1045%` local regret; under `workers = 1` (`cost_models_hadoop.json`), `BROADCAST` is selected with `0.0%` regret.
- **Historical Synthetic Zipf (`test_zipf`) on Hadoop 3.3.6:** Preserved in `results/evaluation/repeated_hadoop/test_zipf/summary.json` (K-prefixed keys were unaffected by the `substring(1)` numeric-key bug, and `test_zipf` was **not** rebenchmarked post-fix).

### 4.3 Partially Completed Work
- **Formal Cost-Model Derivations (`docs/cost_model_research.md`):** Parameters and validation definitions are documented and executable formulas exist in `cost_models.py`, while formal derivation sections remain marked pending.
- **Baselines:** `BROADCAST`, `SALTING`, and non-AQE Spark standard join (`BD13_STANDARD`) are benchmarked; **Spark AQE** and **Hadoop default reduce-side join** are not yet benchmarked.
- **Evaluation Metrics:** Runtime, shuffle bytes, and selector regret on tested cases are reported; communication MAPE is omitted (logical vs. physical mismatch) and partition-level imbalance was only analytically predicted, not empirically measured.
- **Larger Synthetic Datasets (`data/generated/`):** `100k × 100k` datasets exist and are profiled, but not yet benchmarked.

### 4.4 Pending Work
- **Approved Datasets:** **TPC-H** and **daily-partitioned click logs (static data only)** preparation and experiments.
- **Missing Baselines:** **Spark AQE** (`spark.sql.adaptive.enabled = true`) and **Hadoop default reduce-side join**.
- **Automated Test Suite & Configs:** Unit/integration tests for models, selector, profiler, and strategies; declarative experiment configs if desired.
- **Scale & Telemetry:** Multi-node / large-scale experiments exceeding broadcast memory thresholds and partition-level record/CPU telemetry.

---

## 5. Known Limitations

1. **Local Execution Environment:** All experiments ran on a single machine (Spark `local[*]` and local single-node YARN/HDFS), not a distributed multi-node cluster.
2. **Bounded NYC Taxi Sample & Full Join Size:** Only `10,000` records per relation were sampled from the `2,964,624`-record January 2024 Parquet source (historical batch data, not streaming). The full NYC Taxi join was not executed because its estimated output cardinality is approximately **197.2 billion records**.
3. **Hadoop Wall-Clock vs. Hadoop-Reported Timing:** Final Hadoop comparisons for `test_moderate` and `nyc_sample_10k` use Python `wall_time_seconds` consistently without mixing Hadoop `Execution time (ms)` (notably, NYC `RANGE` run 4 logged `631691` ms in Java while `perf_counter()` measured `29.399` s wall-clock, and run 5 measured `37.325` s wall-clock — all 5 runs are retained).
4. **Logical vs. Physical Shuffle Measurements:** `cost_models.py` computes logical CSV payload transfer estimates, not physical shuffle bytes (`Reduce shuffle bytes` / `Shuffle Bytes Written`).
5. **No Measured Partition-Level Workloads:** Imbalance ratios remain analytical predictions; actual per-partition/per-task workloads were not collected.
6. **Limited Generalization & `workers` Sensitivity:** `0%` selector regret applies only to the tested local configurations where `BROADCAST` was selected and fastest; on `test_moderate` Hadoop with `workers = 4` (`cost_models_test_moderate_hadoop_range_corrected.json`), the selector picks `HYBRID` (`80.1045%` regret on single-node hardware), highlighting sensitivity of broadcast replication cost to the `workers` parameter.
7. **Hadoop `HYBRID` Heavy-Key Configuration Difference:** On `nyc_sample_10k`, `benchmark_hadoop.py` supplied `8` explicit heavy keys (`table_A.csv` top-8) while `cost_models.py` (`heavy_threshold = 2.0`) identified `37` heavy keys.
8. **Spark 59-Byte `BROADCAST` Shuffle Counter:** Reflects task instrumentation shuffle-write bytes only and must not be interpreted as total broadcast transfer volume.

---

## 6. Recommended Next Steps

1. Prepare bounded **TPC-H** and **static daily-partitioned click log** datasets and benchmark them on Hadoop and Spark.
2. Implement **Spark AQE** and **Hadoop default reduce-side join** baselines.
3. Add unit and integration tests covering `cost_models.py`, `strategy_selector.py`, and join correctness invariants.
4. Benchmark larger tables (e.g., `data/generated/`) and multi-node clusters where `BROADCAST` is infeasible or outperformed by `HYBRID`/`SALTING`, and collect actual partition-level workload metrics.
5. Align `benchmark_hadoop.py` heavy-key threshold logic with `cost_models.py` (instead of fixed top-8 keys) and finalize closed-form mathematical derivations in `docs/cost_model_research.md`.

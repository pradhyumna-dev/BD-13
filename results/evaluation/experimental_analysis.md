# BD-13: Experimental Results and Analysis

## 1. Experimental Setup

The four implemented join strategies (**BROADCAST**, **SALTING**, **RANGE**, and **HYBRID**) were evaluated on Apache Spark **3.5.8** (`local[*]`, AQE disabled) and Hadoop **3.3.6** MapReduce (local YARN/HDFS, 4 reducers/partitions, 4 salt buckets, heavy-key threshold `2.0`).

Three datasets were evaluated:

- **Synthetic Moderate (`data/test_moderate`)**: 5,000 × 5,000 records, 100 `K`-prefixed keys (`1 / rank^0.5`, seed `42`, expected join output `371,380` records).
- **Synthetic Zipf (`data/test_zipf`)**: 5,000 × 5,000 records, 100 `K`-prefixed keys (`1 / rank^1.2`, seed `42`, expected join output `2,676,225` records).
- **NYC Taxi Sample (`data/real_world/nyc_taxi/processed/nyc_sample_10k`)**: Bounded 10,000 × 10,000 independent random sample (`seed = 42`) from historical January 2024 NYC Yellow Taxi Trip Records Parquet (`2,964,624` records). Table A is keyed by `PULocationID` (150 distinct keys), Table B is keyed by `DOLocationID` (199 distinct keys, 137 common keys), value is `trip_distance`, and expected join output is `2,266,944` records. This is historical real-world **batch** data, not live streaming data. The full NYC Taxi self-join was not executed because its estimated join output is approximately **197.2 billion records**.

Each strategy executed **1 warm-up run** (excluded) followed by **5 measured runs**. Correctness was verified in every measured run by checking exact output record counts against the expected join cardinality.

---

## 2. RangePartitioner Fix and Timing Basis

### 2.1 Hadoop RangePartitioner Correction
In the initial Hadoop implementation (`src/hadoop/java/SkewJoin.java`), `RangePartitioner` parsed numeric key identifiers using `Integer.parseInt(joinKey.substring(1))` with a hardcoded `bd13.range.max.keys = 100` in `benchmark_hadoop.py`:

- For **Synthetic Moderate** and **Synthetic Zipf**, keys follow the format `K00000`–`K00099`, so stripping the leading `'K'` produced valid integers `0..99` within `maxKeys = 100`. Those earlier synthetic `RANGE` results were therefore **not** invalidated by the digit-stripping bug.
- For **NYC Taxi (`nyc_sample_10k`)**, keys are purely numeric zone IDs (`1..265`). Calling `substring(1)` dropped the first digit (e.g., `"161"` became `"61"`, single-digit keys fell back to `hashCode()`), causing invalid range assignments.

The corrected implementation:
1. Strips `'K'` only when `joinKey.startsWith("K")`, parsing purely numeric keys directly without dropping their first digit.
2. Automatically derives `range_max_keys = max(keys) + 1` from the input tables (`100` for `test_moderate`, `266` for `nyc_sample_10k`) in both `src/cost_models/cost_models.py` and `src/evaluation/benchmark_hadoop.py` / `src/evaluation/benchmark_hadoop_range_only.py`.

The earlier pre-fix NYC `RANGE` runs (`23.959` s mean / `23.994` s median Hadoop-reported time in `repeated_hadoop/nyc_sample_10k/summary.json`) are obsolete and retained only as historical evidence. Synthetic **Zipf** (`test_zipf`) was **not** rebenchmarked after the fix; its historical results are preserved separately below.

### 2.2 Consistent Wall-Clock Timing for Hadoop Comparisons
For the final Hadoop comparisons on **Moderate** and **NYC Taxi (`nyc_sample_10k`)**, all strategies are reported using **wall-clock seconds** (`time.perf_counter()` from `repeated_hadoop/*/summary.json` for `BROADCAST`, `SALTING`, `HYBRID`, and from `range_corrected/*/summary_20261223_190*.json` for corrected `RANGE`), recorded in:
- `results/evaluation/range_corrected/test_moderate/final_wall_time_comparison.json`
- `results/evaluation/range_corrected/nyc_sample_10k/final_wall_time_comparison.json`

Hadoop-reported `Execution time (ms)` (`System.currentTimeMillis()`) and Python wall-clock timings are never mixed in the same comparison table. In particular, corrected NYC `RANGE` run 4 logged an anomalous Hadoop-reported `Execution time (ms): 631691` while its measured wall-clock duration was `29.399` s, and run 5 recorded an unusually high wall-clock duration of `37.325` s. All five measured runs are retained in the reported mean, median, and standard deviation without filtering outliers.

---

## 3. Final Hadoop Results (Wall-Clock Seconds)

### 3.1 Synthetic Moderate (`test_moderate`) — Final Wall-Clock Comparison

Source: `results/evaluation/range_corrected/test_moderate/final_wall_time_comparison.json` and `summary_20261223_190225.json`.  
Expected output: **371,380** records. All strategies passed correctness in all 5 measured runs.

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Shuffle bytes | Spilled records |
|---|---:|---:|---:|---:|---:|
| BROADCAST | 17.674 | 17.405 | 0.555 | Not reported | 0 |
| SALTING | 30.782 | 30.462 | 0.990 | 566,636 | 50,000 |
| RANGE | 25.245 | 25.180 | 1.328 | 226,712 | 20,000 |
| HYBRID | 31.481 | 31.348 | 0.865 | 305,996 | 27,002 |

*(Exact values in JSON: `BROADCAST` mean `17.674237`, median `17.405302`, std `0.554746`; `SALTING` mean `30.781793`, median `30.461631`, std `0.989844`; `RANGE` mean `25.244672`, median `25.179919`, std `1.327714`; `HYBRID` mean `31.481247`, median `31.347739`, std `0.864648`.)*

### 3.2 NYC Taxi Sample (`nyc_sample_10k`) — Final Wall-Clock Comparison

Source: `results/evaluation/range_corrected/nyc_sample_10k/final_wall_time_comparison.json` and `summary_20261223_190500.json`.  
Expected output: **2,266,944** records. All strategies passed correctness in all 5 measured runs.

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Shuffle bytes | Spilled records |
|---|---:|---:|---:|---:|---:|
| BROADCAST | 14.965 | 15.110 | 0.361 | Not reported | 0 |
| SALTING | 26.750 | 26.298 | 1.215 | 972,114 | 100,000 |
| RANGE | 29.878 | 28.401 | 4.270 | 389,232 | 40,000 |
| HYBRID | 26.711 | 26.750 | 0.516 | 538,587 | 55,228 |

*(Exact values in JSON: `BROADCAST` mean `14.965374`, median `15.110492`, std `0.360939`; `SALTING` mean `26.749842`, median `26.298006`, std `1.215094`; `RANGE` mean `29.878028`, median `28.400766`, std `4.270293`; `HYBRID` mean `26.711039`, median `26.749847`, std `0.516156`. NYC `RANGE` wall-clock runs: `28.401`, `27.183`, `27.082`, `29.399`, `37.325` seconds.)*

### 3.3 Historical Synthetic Zipf (`test_zipf`) — Not Rebenchmarked Post-Fix

Synthetic `test_zipf` was **not** rebenchmarked after the `RangePartitioner` fix because its `K00000`–`K00099` keys already worked with `substring(1)` and `range_max_keys = 100`. Its historical measurements from `results/evaluation/repeated_hadoop/test_zipf/summary.json` (expected output `2,676,225` records, all runs correct) are preserved below with both timing metrics kept distinct:

| Strategy | Hadoop Exec Mean / Median / Std (s) | Wall-Clock Mean / Median / Std (s) | Shuffle bytes | Spilled records |
|---|---:|---:|---:|---:|
| BROADCAST | 17.837 / 17.978 / 0.568 | 20.002 / 20.136 / 0.539 | Not reported | 0 |
| SALTING | 31.150 / 31.165 / 0.850 | 33.363 / 33.400 / 0.845 | 566,636 | 50,000 |
| RANGE | 30.342 / 30.365 / 0.709 | 32.517 / 32.499 / 0.746 | 226,712 | 20,000 |
| HYBRID | 30.263 / 30.395 / 0.843 | 32.411 / 32.571 / 0.877 | 447,590 | 39,488 |

---

## 4. Apache Spark 3.5.8 Results (Unchanged)

All Spark measurements are unchanged from `results/evaluation/repeated_runs/*/summary.json` (`1` warm-up + `5` measured runs; all strategies correct in all runs; `memory_spilled_bytes = 0` and `disk_spilled_bytes = 0` in all runs).

### 4.1 Synthetic Moderate (`test_moderate`)

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Observed shuffle write bytes |
|---|---:|---:|---:|---:|
| BROADCAST | 0.4318 | 0.4349 | 0.0298 | 59 |
| SALTING | 1.8911 | 1.9120 | 0.0453 | 93,206 |
| RANGE | 3.5195 | 3.5321 | 0.1117 | 182,803 |
| HYBRID | 1.9723 | 1.9709 | 0.0739 | 88,488 |

- Spark standard join baseline (`BD13_STANDARD`, non-AQE): mean `0.6906` s, median `0.7029` s (`BROADCAST` median is ~38.1% faster).

### 4.2 Synthetic Zipf (`test_zipf`)

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Observed shuffle write bytes |
|---|---:|---:|---:|---:|
| BROADCAST | 0.4769 | 0.4785 | 0.0129 | 59 |
| SALTING | 1.9707 | 1.9185 | 0.1858 | 85,167 |
| RANGE | 8.8175 | 8.8094 | 0.4484 | 176,126 |
| HYBRID | 2.0761 | 2.0553 | 0.2818 | 81,110 |

- Spark standard join baseline (`BD13_STANDARD`, non-AQE): mean `0.8382` s, median `0.8344` s (`BROADCAST` median is ~42.7% faster).

### 4.3 NYC Taxi Sample (`nyc_sample_10k`)

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Observed shuffle write bytes |
|---|---:|---:|---:|---:|
| BROADCAST | 0.4852 | 0.4860 | 0.0479 | 59 |
| SALTING | 2.0391 | 2.0286 | 0.0325 | 190,891 |
| RANGE | 5.8417 | 5.7432 | 0.2715 | 333,565 |
| HYBRID | 2.1605 | 2.1214 | 0.1974 | 185,252 |

- Spark standard join baseline (`BD13_STANDARD`, non-AQE): mean `0.7902` s, median `0.7996` s (`BROADCAST` median is faster).
- **Counter Caveat:** The reported `59`-byte Spark `BROADCAST` shuffle counter reflects task instrumentation shuffle-write bytes only and must **not** be interpreted as the total broadcast transfer volume.

---

### 4.4 TPC-H SF 0.01

The TPC-H SF 0.01 dataset was evaluated on both Hadoop 3.3.6 and Spark 3.5.8.
Each strategy used one warm-up run followed by five measured runs.

The processed dataset contains 15,000 Orders records and 60,175 Lineitem
records, with 15,000 common join keys. No heavy keys were detected at the
configured heavy-key threshold of 2.0. Therefore, this experiment evaluates
a bounded TPC-H workload without significant detected key skew; it should
not be interpreted as a large-scale skew stress test.

| Platform | Strategy | Mean (s) | Median (s) | Std. Dev. (s) |
|---|---|---:|---:|---:|
| HADOOP | BROADCAST | 14.6775 | 15.0166 | 0.5466 |
| HADOOP | SALTING | 27.1461 | 27.2346 | 0.8776 |
| HADOOP | RANGE | 25.8579 | 26.1729 | 0.4858 |
| HADOOP | HYBRID | 26.3981 | 26.2211 | 0.8192 |
| SPARK | BROADCAST | 0.6098 | 0.6235 | 0.0358 |
| SPARK | SALTING | 2.1899 | 2.1964 | 0.1252 |
| SPARK | RANGE | 3.8472 | 3.8790 | 0.1560 |
| SPARK | HYBRID | 2.1558 | 2.1110 | 0.1322 |

All four strategies produced the expected 60,175 output records in every
Hadoop and Spark measured run.

### HADOOP

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Observed shuffle bytes |
|---|---:|---:|---:|---:|
| BROADCAST | 14.6775 | 15.0166 | 0.5466 | N/A |
| SALTING | 27.1461 | 27.2346 | 0.8776 | 7,854,894 |
| RANGE | 25.8579 | 26.1729 | 0.4858 | 2,317,443 |
| HYBRID | 26.3981 | 26.2211 | 0.8192 | 2,317,443 |

- Selector choice: **BROADCAST**.
- Fastest observed: **BROADCAST**.
- Selector agreement: **Yes**.
- Runtime regret: **0.00%**.

### SPARK

| Strategy | Mean (s) | Median (s) | Std. Dev. (s) | Observed shuffle bytes |
|---|---:|---:|---:|---:|
| BROADCAST | 0.6098 | 0.6235 | 0.0358 | 59 |
| SALTING | 2.1899 | 2.1964 | 0.1252 | 771,593 |
| RANGE | 3.8472 | 3.8790 | 0.1560 | 2,073,285 |
| HYBRID | 2.1558 | 2.1110 | 0.1322 | 531,313 |

- Selector choice: **BROADCAST**.
- Fastest observed: **BROADCAST**.
- Selector agreement: **Yes**.
- Runtime regret: **0.00%**.
**Interpretation and measurement caveats**

- BROADCAST was the fastest observed strategy on both platforms.
- Both selectors chose BROADCAST, giving 0.00% median-runtime regret.
- Hadoop BROADCAST shuffle bytes were not measured and are reported as N/A.
- Spark's 59-byte BROADCAST shuffle counter is instrumentation overhead,
  not the total broadcast transfer volume.
- Logical communication predictions and physical shuffle counters are
  different quantities and are not directly compared.
- Results apply to this bounded dataset and local execution environment.

## 5. Runtime Analysis

1. **BROADCAST Dominance at Bounded Scale:** `BROADCAST` achieved the lowest mean and median runtime across all datasets and platforms because `table_B` (`78,308` bytes synthetic; `124,294` bytes NYC 10k sample) easily fits in worker memory, avoiding reduce-side shuffle and sort phases.
2. **Corrected Hadoop RANGE Performance:** With `range_max_keys` properly set (`100` for `test_moderate`, `266` for `nyc_sample_10k`) and numeric-key parsing fixed:
   - On **Moderate**, corrected `RANGE` (`25.180` s median wall-clock) ran faster than `SALTING` (`30.462` s) and `HYBRID` (`31.348` s), as it avoids record replication and handles keys `K00000`–`K00099` with only `226,712` shuffle bytes.
   - On **NYC Taxi (`nyc_sample_10k`)**, corrected `RANGE` (`28.401` s median, `29.878` s mean) remained slower than `SALTING` (`26.298` s median) and `HYBRID` (`26.750` s median) because Taxi zone IDs cluster heavily in Manhattan midtown/airport zones (upper range buckets 132–265), producing severe partition skew (modeled imbalance `1.6738`) plus one `37.325` s tail run.
3. **Spark RANGE Bottleneck:** On Spark, `range_partition_join` uses Python RDD serialization, driver key collection, and `partitionBy` rather than Catalyst whole-stage codegen, making it substantially slower than DataFrame joins (`3.5321` s on Moderate, `8.8094` s on Zipf, `5.7432` s on NYC).
4. **SALTING & HYBRID Trade-off:** On these bounded tables, explicit heavy-key discovery (`Spark`), salting, and replication overhead outweighed skew mitigation gains relative to `BROADCAST`.

---

## 6. Cost Model and Strategy Selector Evaluation

Analytical model predictions (`cost_models.py`, logical CSV payload estimates and modeled partition workload imbalance) vs. observed fastest strategies (`max_imbalance = 1.5`, `max_broadcast_bytes = 1,000,000`):

| Platform | Dataset | Cost Model Source | Workers | Selected Strategy | Fastest Observed | Agreement | Runtime Regret |
|---|---|---|---:|---|---|---|---:|
| Spark | Moderate | `cost_models_test_moderate_spark_range_corrected.json` | 1 | BROADCAST | BROADCAST | Yes | 0.0% |
| Spark | Zipf | `cost_models_test_zipf_spark.json` | 1 | BROADCAST | BROADCAST | Yes | 0.0% |
| Spark | NYC 10k | `cost_models_nyc_sample_10k_spark_range_corrected.json` | 1 | BROADCAST | BROADCAST | Yes | 0.0% |
| Hadoop | NYC 10k | `cost_models_nyc_sample_10k_hadoop_range_corrected.json` | 4 | BROADCAST | BROADCAST | Yes | 0.0% |
| Hadoop | Zipf *(historical)* | `cost_models_test_zipf_hadoop.json` | 1 | BROADCAST | BROADCAST | Yes | 0.0% |
| Hadoop | Moderate | `cost_models_test_moderate_hadoop_range_corrected.json` | 4 | HYBRID | BROADCAST | No | 80.1045% |
| Spark | TPC-H SF 0.01 | `cost_models_sf_0.01_spark.json` | 1 | BROADCAST | BROADCAST | Yes | 0.0% |
| Hadoop | TPC-H SF 0.01 | `cost_models_sf_0.01_hadoop.json` | 4 | BROADCAST | BROADCAST | Yes | 0.0% |

### Detailed Model Observations
- **NYC Taxi (`nyc_sample_10k`)**: The cost model identified **37** heavy keys. With `range_max_keys = 266`, `RANGE`'s predicted imbalance ratio improved from the obsolete `3.8744` (`range_max_keys = 1000`) to **`1.6738`**, which still exceeded `max_imbalance = 1.5` and remained excluded. On both Hadoop (`workers=4`: `BROADCAST = 497,176` < `HYBRID = 548,197`) and Spark (`workers=1`: `BROADCAST = 124,294` < `HYBRID = 548,197`), `BROADCAST` was selected with **0.0%** runtime regret.
- **Hadoop Moderate (`test_moderate`) Sensitivity to `workers` Parameter**: In `cost_models_test_moderate_hadoop_range_corrected.json`, `RANGE` (`imb = 2.9305 > 1.5`) is excluded. Because the file was generated with `workers = 4` (matching 4 Hadoop reducers), `BROADCAST` communication is modeled as `4 × 78,308 = 313,232` bytes, exceeding `HYBRID` (`213,103` bytes), so `strategy_selector.py` selects **`HYBRID`** (`31.348` s vs `BROADCAST` `17.405` s -> **`80.1045%` regret** on the single-machine local environment). When parameterized with `workers = 1` matching the single physical host (`results/cost_models_hadoop.json`), `BROADCAST` (`78,308` bytes) is selected with **0.0%** regret.
- **No Unmeasured Model Accuracy Claims:** Logical communication estimates (`bytes_a`, `bytes_b` payload formula) and physical shuffle bytes (`Reduce shuffle bytes` / `Shuffle Bytes Written`) measure different quantities and are reported separately without communication MAPE. Partition-level runtime loads were not measured; imbalance ratios are analytical predictions only.

---

## 7. Limitations

- **Local Single-Machine Execution:** All experiments ran locally (`local[*]` Spark and single-node YARN/HDFS), not on a multi-node cluster; network transfer contention is absent and `workers = 4` on a single host can overestimate local Distributed Cache broadcast cost.
- **Bounded Dataset Scale:** Evaluated input relations range from `5,000` to `60,175` rows and fit within the available local environment. The TPC-H experiment uses SF 0.01 and does not establish performance at larger scale. The full January 2024 NYC Taxi self-join (~**197.2 billion** estimated output records) was not feasible locally.
- **Hadoop `HYBRID` Heavy-Key Difference on NYC:** `benchmark_hadoop.py` supplied **8** explicit heavy keys (`table_A.csv` top-8), whereas `cost_models.py` (`heavy_threshold = 2.0`) identified **37** heavy keys.
- **Spark `BROADCAST` Counter Caveat:** Reported `59`-byte Spark shuffle counter is instrumentation overhead, not broadcast transfer volume.
- **Remaining Evaluation Scope:** Static daily-partitioned click logs, Spark AQE, Hadoop default reduce-side join, and a post-fix Hadoop Zipf rebenchmark remain outstanding. TPC-H SF 0.01 has now been evaluated on both platforms, but is a bounded dataset without detected heavy keys.

---

## 8. Conclusion

Across the evaluated bounded synthetic, NYC Taxi, and TPC-H SF 0.01
workloads, BROADCAST was consistently the fastest observed strategy in
the completed platform comparisons. The selector agreed with the fastest
measured strategy with 0.0% regret on both TPC-H platforms and the other
reported agreement cases. The TPC-H evaluation extends the experiments
to a real benchmark schema on Hadoop 3.3.6 and Spark 3.5.8, while its
small scale and absence of detected heavy keys limit conclusions about
large-scale skew behavior.

The corrected Hadoop RangePartitioner and range-key handling improved
the reliability of the range-join implementation. The experiments also
demonstrate that worker-count assumptions can affect analytical selector
decisions on a single-machine environment. Future work should evaluate
larger datasets, multi-node clusters, static daily-partitioned click logs,
Spark AQE, and Hadoop default reduce-side joins.

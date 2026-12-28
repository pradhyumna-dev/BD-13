# BD-13: Analytical Cost Model Research

## 1. Research Objective

The objective of this research is to develop and validate three closed-form analytical cost models for skewed distributed joins across Hadoop 3.3 and Apache Spark 3.5.

The three models estimate:

1. **Communication Cost:** Data transfer required during join execution, including shuffle, broadcast and replication.
2. **Computation Cost:** Processing work required to scan, join and produce the output records.
3. **Workload Imbalance Cost:** Uneven distribution of processing work across partitions and its effect on straggler tasks.

The models are used by a strategy selector to compare four join strategies:

- Broadcast Join
- Salting
- Range-Partition Join
- Hybrid Join

The objective is to select a suitable strategy using dataset characteristics, key-frequency distribution, estimated costs and workload imbalance.

---

## 2. Communication Cost Model

### Research Background

Communication cost represents the data-transfer overhead involved in executing a distributed join.

In Hadoop MapReduce, communication primarily occurs during the mapper-to-reducer shuffle phase. In Apache Spark, communication occurs through shuffle exchanges and broadcast operations.

Skewed key distributions can increase communication overhead because some partitions may receive significantly more records than others. Strategies such as salting and hybrid processing may also introduce additional replication.

Therefore, the model considers shuffle data, broadcast data and additional replicated records separately.

### Parameters

| Parameter | Description |
|---|---|
| \(S_A, S_B\) | Input sizes of relations A and B |
| \(R_A, R_B\) | Number of records in relations A and B |
| \(P\) | Number of partitions |
| \(N\) | Number of worker nodes |
| \(H\) | Set of identified heavy keys |
| \(B_w\) | Available network bandwidth |
| \(R\) | Data replication factor |
| \(B_{shuffle}\) | Estimated shuffle data volume |
| \(B_{broadcast}\) | Estimated broadcast data volume |
| \(B_{rep}\) | Additional data volume caused by replication |

### Proposed Derivation

The total communication volume is represented as:

\[
C_{comm}=B_{shuffle}+B_{broadcast}+B_{rep}
\]

The corresponding communication-time estimate is:

\[
T_{comm}=\frac{B_{remote}}{B_w}
\]

where \(B_{remote}\) represents the estimated data transferred between different machines.

The communication volume is strategy-dependent:

- **Broadcast Join:** Communication is mainly associated with distributing the smaller relation to participating workers.
- **Salting:** Communication includes normal redistribution and additional records replicated for salted heavy keys.
- **Range-Partition Join:** Communication is associated with redistributing both relations according to their assigned key ranges.
- **Hybrid Join:** Communication includes normal-key redistribution and additional data transfer for separately processed heavy keys.

These expressions provide the analytical structure. Actual communication volume depends on partition placement, execution framework and implementation details.

### Platform-Specific Considerations

**Hadoop 3.3**
- Mapper output and partitioning determine intermediate data distribution.
- Reducers fetch intermediate data during the shuffle phase.
- Local and remote transfers should be distinguished where measurable.
- Broadcast-style processing requires accounting for data distribution to participating workers.

**Apache Spark 3.5**
- Shuffle exchanges contribute to communication overhead.
- Broadcast joins distribute the smaller relation to executors.
- Adaptive Query Execution (AQE) can modify execution plans using runtime information.
- Shuffle and broadcast metrics must be interpreted separately.

### Assumptions and Limitations

- Shuffle bytes and actual network-transferred bytes are not identical.
- Local transfers do not contribute to inter-machine network traffic.
- Broadcast replication depends on the number of participating workers and the implementation.
- Communication estimates assume a measurable or estimated network bandwidth.
- Network contention and protocol overhead are not fully represented by the basic bandwidth-based expression.

### Measurement and Validation

**Hadoop 3.3**
- Collect `REDUCE_SHUFFLE_BYTES` from MapReduce job counters.
- Record mapper output and reducer shuffle information.
- Distinguish local processing from remote transfers where measurable.

**Apache Spark 3.5**
- Collect `shuffleWriteMetrics.bytesWritten`.
- Collect `shuffleReadMetrics.totalBytesRead`.
- Collect `shuffleReadMetrics.remoteBytesRead`.
- Record memory and disk spill metrics.
- Record broadcast data size separately.

**Measurement Definitions**

- Shuffle Write Bytes: Intermediate data written for shuffle.
- Shuffle Read Bytes: Intermediate data read during shuffle, including local and remote reads.
- Remote Network Bytes: Data transferred between different machines.

**Validation Approach**

Compare analytical communication-cost predictions against measured execution metrics for each strategy and platform.

Shuffle write and read metrics must not simply be added together and treated as actual network traffic because they represent different stages of the same data movement.

---

## 3. Computation Cost Model

### Research Background

Computation cost represents the processing work required to execute a distributed join.

It depends on the number of input records, join output cardinality, key-frequency distribution and additional processing caused by replication.

Skew can increase computation cost because frequently occurring keys may generate a large number of matching record pairs. This can create processing hotspots even when the input relations are relatively small.

The model therefore considers input processing, join output generation, replication and spill-related overhead.

### Parameters

| Parameter | Description |
|---|---|
| \(R_A, R_B\) | Input record counts |
| \(J\) | Join output cardinality |
| \(f_A(k)\) | Frequency of key \(k\) in relation A |
| \(f_B(k)\) | Frequency of key \(k\) in relation B |
| \(P\) | Number of partitions |
| \(N\) | Number of worker nodes |
| \(R_{extra}\) | Additional records introduced by replication |
| \(c_{scan}\) | Average cost of processing an input record |
| \(c_{join}\) | Average cost associated with join processing |
| \(c_{rep}\) | Additional processing cost per replicated record |
| \(V_{spill}\) | Spill volume caused by memory pressure |

### Proposed Derivation

For an equi-join, the output cardinality can be estimated using key frequencies:

\[
J=\sum_{k} f_A(k)\times f_B(k)
\]

This expression shows why frequently occurring keys can significantly increase join-processing work.

A general computation-work model is:

\[
C_{comp} =
c_{scan}(R_A+R_B)
+c_{join}J
+c_{rep}R_{extra}
+c_{spill}V_{spill}
\]

The terms represent:

- Input scanning and record processing.
- Processing required to generate matching join pairs.
- Additional work caused by record replication.
- Additional overhead associated with spilling intermediate data.

The coefficients represent average processing costs and may differ between Hadoop and Spark.

This model estimates computation work rather than directly predicting total wall-clock execution time. Actual execution time also depends on parallelism, communication and workload imbalance.

### Platform-Specific Considerations

**Hadoop 3.3**
- Map processing contributes to input-processing work.
- Shuffle and sort involve additional processing.
- Reduce tasks perform join processing and generate output records.
- CPU usage, garbage collection and spill records provide supporting measurements.

**Apache Spark 3.5**
- Task execution contributes to processing work.
- Join execution involves scanning, matching and output generation.
- Executor CPU time provides a measure of CPU consumption.
- Memory and disk spill indicate additional execution overhead.
- AQE may change the execution strategy using runtime statistics.

### Assumptions and Limitations

- CPU time and total execution time are different measurements.
- Join output cardinality is an important contributor to processing work.
- Replicated records introduce additional processing.
- Spill overhead depends on available memory and execution conditions.
- Shuffle time is treated as communication overhead rather than pure computation cost.
- The processing coefficients require platform-specific calibration.

### Measurement and Validation

**Hadoop 3.3**
- `CPU_MILLISECONDS`
- `GC_TIME_MILLIS`
- `SPILLED_RECORDS`
- `REDUCE_INPUT_RECORDS`
- `REDUCE_OUTPUT_RECORDS`

**Apache Spark 3.5**
- `executorCpuTime`
- `executorRunTime`
- Peak execution memory
- Memory and disk spill
- Task duration and records processed

**Validation Approach**

Compare predicted computation costs with measured execution metrics for each strategy and platform.

Use CPU time, execution time, spill and processing workload together rather than relying on a single metric.

---

## 4. Workload Imbalance Cost Model

### Research Background

Workload imbalance occurs when processing work is distributed unevenly across workers or partitions.

In skewed joins, heavy keys can cause certain partitions to receive significantly more records and join-processing work than others.

This can create straggler tasks, where some workers finish much later than the others. Consequently, the overall execution time may be determined by the most heavily loaded partition rather than the average partition.

### Parameters

| Parameter | Description |
|---|---|
| \(P\) | Number of partitions |
| \(W_i\) | Estimated processing workload of partition \(i\) |
| \(W_{max}\) | Maximum partition workload |
| \(W_{avg}\) | Average partition workload |
| \(\sigma_W\) | Standard deviation of partition workloads |
| \(H\) | Set of identified heavy keys |
| \(f_A(k), f_B(k)\) | Key frequencies in both relations |

### Proposed Derivation

The estimated workload associated with a join key can be represented as:

\[
w(k)=f_A(k)+f_B(k)+f_A(k)f_B(k)
\]

The first two terms represent input processing, while the final term represents the number of matching record pairs generated by the key.

The workload of a partition is estimated by summing the workload of the keys assigned to it:

\[
W_i=\sum_{k\in P_i}w(k)
\]

where \(P_i\) represents the keys assigned to partition \(i\).

The maximum-to-average workload ratio is:

\[
I_{max}=\frac{W_{max}}{W_{avg}}
\]

where:

\[
W_{avg}=\frac{1}{P}\sum_{i=1}^{P}W_i
\]

A ratio close to 1 indicates a more balanced workload. A larger ratio indicates that at least one partition has significantly more work than the average.

The coefficient of variation provides an additional measure:

\[
CV=\frac{\sigma_W}{W_{avg}}
\]

Using both measures helps identify different forms of workload imbalance. The maximum-to-average ratio captures the most heavily loaded partition, while the coefficient of variation measures overall workload dispersion.

### Platform-Specific Considerations

**Hadoop 3.3**
- Per-reducer input and output records help identify uneven partitioning.
- Reducer execution time indicates the presence of straggler tasks.
- CPU usage and spill records provide additional workload information.

**Apache Spark 3.5**
- Per-task duration helps identify slow partitions.
- Records processed per task indicate differences in partition workload.
- Executor CPU time and spill metrics provide additional evidence.
- AQE may modify partition distribution and reduce certain forms of skew.

### Assumptions and Limitations

- Workload must be defined consistently across both platforms.
- Record count alone does not always represent actual processing effort.
- Join output cardinality must be considered because heavy keys can generate many matching pairs.
- Partitioning and task execution differ between Hadoop and Spark.
- Equal partition sizes do not necessarily indicate equal processing workloads.
- The estimated workload is an analytical approximation and may not capture every execution-level overhead.

### Measurement and Validation

**Hadoop 3.3**
- Per-reducer input records.
- Per-reducer output records.
- Per-task execution time.
- Per-task CPU time, where available.
- Spill records.

**Apache Spark 3.5**
- Task duration distribution.
- Records processed per task.
- Executor CPU time.
- Maximum and median task duration.
- Memory and disk spill.

**Validation Approach**

Compare workload distribution across partitions for all four join strategies.

Investigate whether lower workload imbalance corresponds to reduced overall join execution time.

---

## 5. Strategy-wise Cost Analysis

### 5.1 Broadcast Join

Broadcast Join distributes the smaller relation to participating workers so that the larger relation can be joined locally without requiring a full repartitioning of both relations.

Its communication cost is primarily associated with distributing the smaller relation.

An approximate broadcast communication volume is:

\[
B_{broadcast}\approx R\times S_{min}
\]

where \(S_{min}\) is the size of the smaller relation and \(R\) represents the effective replication factor.

The strategy reduces shuffle requirements but introduces replication and memory requirements at participating workers.

### 5.2 Salting

Salting distributes records associated with heavy keys across multiple salted partitions.

The technique reduces concentration of heavy-key processing but may require replicating matching-side records.

Its communication cost includes:

- Normal redistribution of records.
- Additional records introduced by salting.
- Replication overhead for matching heavy-key records.

The number of salt buckets affects both distribution and replication overhead. Increasing the number of buckets can reduce concentration but may increase communication and processing work.

### 5.3 Range-Partition Join

Range-Partition Join redistributes records according to key ranges rather than assigning partitions using only hash-based distribution.

Communication cost arises from redistributing records from both relations.

The effectiveness of the strategy depends on range boundaries and the distribution of join keys.

Range partitioning can improve distribution when keys are spread across ranges. However, identical heavy keys may remain concentrated in the same partition unless additional skew-handling mechanisms are introduced.

### 5.4 Hybrid Join

Hybrid Join combines normal partition-based processing with separate handling of identified heavy keys.

Normal keys are processed through the regular partitioning approach, while heavy keys receive additional skew-handling treatment.

Its communication cost includes:

- Redistribution of normal-key records.
- Additional data transfer for heavy-key processing.
- Replication overhead introduced by the selected heavy-key handling method.

The effectiveness of the strategy depends on accurate heavy-key identification and the balance between normal redistribution and additional replication.

### 5.5 Cross-Platform Considerations

**Hadoop 3.3**
- MapReduce mapper output and reducer shuffle determine much of the communication overhead.
- Reducer input distribution helps evaluate workload balance.
- Job counters provide execution measurements.

**Apache Spark 3.5**
- Shuffle exchanges and broadcast operations determine communication behaviour.
- Task-level metrics help evaluate workload distribution.
- AQE can modify join execution decisions using runtime statistics.

The same analytical models are used for both platforms, but platform-specific measurements and processing characteristics must be considered during validation.

---

## 6. Model Validation Plan

### 6.1 Prediction Versus Measured Execution

The analytical models are evaluated by comparing their predictions with execution measurements obtained from Hadoop 3.3 and Apache Spark 3.5.

Validation considers:

- Communication volume and shuffle measurements.
- Computation-related processing metrics.
- Partition-level workload distribution.
- Execution time for each join strategy.

The experiments use synthetic datasets with different key distributions and available real-world or benchmark datasets.

### 6.2 Model Prediction Error

Prediction error is calculated by comparing predicted values with measured values:

\[
APE=\frac{|C_{predicted}-C_{measured}|}
{C_{measured}}\times100
\]

For multiple experimental observations, Mean Absolute Percentage Error (MAPE) can be used:

\[
MAPE=\frac{100}{n}
\sum_{i=1}^{n}
\left|
\frac{C_{predicted,i}-C_{measured,i}}
{C_{measured,i}}
\right|
\]

Percentage error is calculated only for observations with non-zero measured values.

The measured metric must correspond to the quantity being predicted. For example, predicted communication volume should be compared with an appropriate communication measurement rather than directly with total execution time.

### 6.3 Selector Validation

The selector recommends a join strategy using the estimated cost and workload imbalance.

Its selection is evaluated against the fastest strategy observed in the corresponding benchmark.

Selector accuracy is:

\[
Accuracy=
\frac{\text{Correct Strategy Selections}}
{\text{Total Evaluations}}\times100
\]

Execution-time regret can additionally be calculated as:

\[
Regret=
\frac{T_{selected}-T_{best}}
{T_{best}}\times100
\]

where \(T_{selected}\) is the measured execution time of the selected strategy and \(T_{best}\) is the lowest measured execution time among the evaluated strategies.

### 6.4 Validation Experiments

The validation covers:

- Uniform, moderate-skew and Zipf-skewed synthetic datasets.
- TPC-H SF0.01 benchmark data.
- Available NYC Taxi sample data.
- All four join strategies.
- Hadoop 3.3 and Apache Spark 3.5.
- Repeated benchmark runs to account for execution variability.

The experiments use the available single-machine environment. Therefore, results are interpreted within that execution environment and are not treated as proof of performance on a large multi-node cluster.

---

## 7. References

1. Phan, T. et al. (2022). "Comparative Analysis of Skew-Join Strategies for Large-Scale Datasets with MapReduce and Spark." *Applied Sciences*, 12(13), 6554. https://doi.org/10.3390/app12136554

2. Dean, J., and Ghemawat, S. (2004). "MapReduce: Simplified Data Processing on Large Clusters." *Proceedings of the 6th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*.

3. Apache Software Foundation. *Apache Hadoop 3.3 Documentation: MapReduce Tutorial and Job Counters.*

4. Apache Software Foundation. *Apache Spark 3.5 Documentation: SQL Performance Tuning and Monitoring.*


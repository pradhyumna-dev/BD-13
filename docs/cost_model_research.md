
# BD-13: Analytical Cost Model Research

## 1. Research Objective

Derive and validate three closed-form analytical cost models for skewed distributed joins across Hadoop 3.3 and Apache Spark 3.5.

## 2. Communication Cost Model

- Research background:
- Parameters:
- Platform-specific considerations:
- Proposed derivation:
- Assumptions and limitations:

### Measurement and Validation

#### Hadoop 3.3
- Collect REDUCE_SHUFFLE_BYTES from MapReduce job counters.
- Record mapper output and reducer shuffle information.
- Distinguish local processing from remote transfers where measurable.

#### Apache Spark 3.5
- Collect shuffleWriteMetrics.bytesWritten.
- Collect shuffleReadMetrics.totalBytesRead.
- Collect shuffleReadMetrics.remoteBytesRead.
- Record memory and disk spill metrics.
- Record broadcast data size separately.

#### Measurement Definitions
- Shuffle Write Bytes: Intermediate data written for shuffle.
- Shuffle Read Bytes: Intermediate data read during shuffle, including local and remote reads.
- Remote Network Bytes: Data transferred between different machines.

#### Validation Approach
Compare analytical communication-cost predictions against measured execution metrics for each strategy and platform.

Do not assume shuffle bytes and network bytes are identical.

### Research background

Communication cost represents the overhead caused by transferring data between distributed workers during join execution.

In Hadoop MapReduce, communication primarily occurs during the mapper-to-reducer shuffle phase.

In Apache Spark, communication can occur through shuffle exchanges or broadcast operations.

### Parameters

- Input table sizes (S_A, S_B)
- Number of partitions (P)
- Number of worker nodes (N)
- Heavy-key data distribution (H)
- Network bandwidth (B_w)
- Broadcast replication factor (R)

### Platform-specific considerations

- Hadoop: Mapper output, partitioning, shuffle transfer and reducer fetch.
- Spark: Shuffle exchange, broadcast distribution and adaptive query execution.

### Proposed derivation

Pending research and mathematical derivation.

### Assumptions and limitations

- Distinguish total shuffle bytes from actual network-transferred bytes.
- Account for local versus remote transfers.
- Account for data replication in broadcast joins.
- Consider the impact of skew on data distribution.

## 3. Computation Cost Model


## 3. Computation Cost Model

### Research background

Computation cost represents the processing work required to execute a distributed join.

It depends on input records, join output size, key frequency distribution, record replication and the processing workload assigned to each worker.

Skew can cause certain workers to perform significantly more processing than others, increasing overall execution time.

### Parameters

- Input record counts (R_A, R_B)
- Join output cardinality (J)
- Key frequency distribution
- Number of partitions (P)
- Number of worker nodes (N)
- Record replication factor
- Processing cost per record
- Memory and spill overhead

### Platform-specific considerations

- Hadoop: Map, shuffle, sort and reduce processing.
- Spark: Task execution, join processing, CPU time, memory usage and spill overhead.
- AQE may change Spark's execution strategy based on runtime information.

### Proposed derivation

Pending research and mathematical derivation.

### Assumptions and limitations

- Distinguish CPU time from total execution time.
- Account for additional processing caused by record replication.
- Consider the effect of join output cardinality.
- Consider processing imbalance caused by heavy keys.
- Avoid treating shuffle time as pure computation time.

### Measurement and Validation

#### Hadoop 3.3
- CPU_MILLISECONDS
- GC_TIME_MILLIS
- SPILLED_RECORDS
- REDUCE_INPUT_RECORDS
- REDUCE_OUTPUT_RECORDS

#### Apache Spark 3.5
- executorCpuTime
- executorRunTime
- Peak execution memory
- Memory and disk spill
- Task duration and records processed

#### Validation Approach
Compare predicted computation costs with measured execution metrics for each strategy and platform.

Use CPU time, execution time, spill and processing workload together rather than relying on a single metric.


## 4. Workload Imbalance Cost Model


## 4. Workload Imbalance Cost Model

### Research background

Workload imbalance occurs when processing work is distributed unevenly across workers or partitions.

In skewed joins, heavy keys can cause certain partitions to receive significantly more records and join-processing work than others.

This can create straggler tasks, where some workers finish much later than the others.

### Parameters

- Number of partitions (P)
- Workload assigned to each partition (W_i)
- Maximum partition workload
- Average partition workload
- Standard deviation of partition workload
- Key frequency distribution
- Heavy-key concentration

### Platform-specific considerations

- Hadoop: Per-reducer input/output records, task duration and CPU usage.
- Spark: Per-task duration, records processed, executor CPU time and spill metrics.
- AQE may modify partition distribution and reduce certain forms of skew.

### Proposed derivation

Investigate maximum-to-average workload ratio as a candidate imbalance metric:

Maximum-to-Average Ratio =
Maximum Partition Workload / Average Partition Workload

Also investigate standard deviation and coefficient of variation.

Final mathematical formulation is pending research and validation.

### Assumptions and limitations

- Define workload consistently across both platforms.
- Distinguish record count from actual processing effort.
- Consider join output cardinality.
- Account for differences in task execution and partitioning.
- Avoid assuming that equal partition sizes always mean equal processing workloads.

### Measurement and Validation

#### Hadoop 3.3
- Per-reducer input records.
- Per-reducer output records.
- Per-task execution time.
- Per-task CPU time, where available.
- Spill records.

#### Apache Spark 3.5
- Task duration distribution.
- Records processed per task.
- Executor CPU time.
- Maximum and median task duration.
- Memory and disk spill.

#### Validation Approach
Compare workload distribution across partitions for all four join strategies.

Investigate whether lower workload imbalance corresponds to reduced overall join execution time.


## 5. Strategy-wise Cost Analysis

### 5.1 Broadcast Join
- Communication arises from distributing the smaller relation to participating workers.
- Investigate replication factor and broadcast data size.
- Platform-specific implementation must be considered.

### 5.2 Salting
- Communication includes redistribution of salted records.
- Replication of matching-side records introduces additional data transfer.
- Replication overhead must be measured.

### 5.3 Range-Partition Join
- Communication arises from redistributing records according to key ranges.
- Range boundaries and partition sizes influence distribution.
- Equal hot keys may remain concentrated in one partition unless additional skew handling is used.

### 5.4 Hybrid Join
- Communication includes normal partition redistribution and separate heavy-key handling.
- Heavy-key identification and replication overhead must be considered.
- The exact hybrid design requires further research.

### 5.5 Cross-platform considerations
- Hadoop: MapReduce mapper output and reducer shuffle.
- Spark: Shuffle exchanges, broadcast distribution and AQE.
- Total shuffle bytes and actual network-transferred bytes must be distinguished.

## 6. Model Validation Plan

- Prediction versus measured execution:
- Model Prediction Error:
- Validation experiments:

## 7. References


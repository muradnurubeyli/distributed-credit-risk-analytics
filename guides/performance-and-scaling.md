# Performance and scaling

## Method

- One Apple Silicon laptop: 10 cores (4 performance, 6 efficiency), Docker limited to about 12 GB.
- 3 workers by default, each with 3 vcores and 2.5 GB for YARN.
- Wall-clock time of the whole job submission, 3 runs, median. Raw numbers: [results/experiments](../results/experiments).
- Aggregations use the payment table (13.6 million rows, about 690 MB of CSV).
- Reproduce with `make experiments`.

## E1: three engines, one aggregation

![E1](../results/experiments/e1_engines.png)

DataFrames are fastest: Spark optimises the plan and works on compact binary rows inside the JVM. The RDD version is slowest because every row passes through Python. MapReduce writes intermediate data to disk, but with a single pass over the data that costs little. Spark's advantage is larger for iterative work.

## E2: reducing the shuffle

![E2](../results/experiments/e2_combine.png)

The combine function sums records inside each map task, so 12.6 times less data is shuffled. `reduceByKey` does the same for RDDs, while `groupByKey` sends every record across. Time improves much less than volume, because the "network" is memory on one machine. On a real cluster the network would make this matter far more.

## E3: CSV or Parquet

![E3](../results/experiments/e3_format.png)

Parquet is only about 7% faster end to end. It reads just the four needed columns, but the file is small enough that start-up dominates.

## E4: data size

![E4](../results/experiments/e4_data_size.png)

Ten times more data costs far less than ten times more time. Fixed start-up cost is most of each run, so this dataset is near the small end for a cluster.

## E5: number of workers

![E5](../results/experiments/e5_workers.png)

**MapReduce scales** from 1 to 2 workers (30.5 s → 19.6 s) and then levels off (18.5 s).

**In E5 the Spark jobs do not scale**; some get slightly slower (E8 below shows where they do). We investigated the feature job, which joins all seven tables:

| Executors | Total task CPU time | Time with stages running |
|---|---|---|
| 1 | 36–39 s | 24–25 s |
| 3 | 82–94 s | 22–25 s |

([raw numbers](../results/experiments/e5_cpu_diagnosis.csv), history server data from two runs each)

With three executors the same work needs more than twice the CPU time, which cancels the extra parallelism. Our first explanation was that six tasks compete for four performance cores; E8 tests it. We also tried writing Parquet in more partitions; run time did not change, so we did not keep it.

## E6: shuffle partitions

![E6](../results/experiments/e6_partitions.png)

Run with adaptive execution off, so the setting takes effect. More partitions than cores can use only add scheduling and small-file overhead. Spark's default of 200 would be too many for this job.

## E7: caching the training data

![E7](../results/experiments/e7_cache.png)

Caching made training **slower**. The feature file is only about 22 MB and Parquet reads just the needed columns, so rereading is cheap. Filling the cache costs more than it saves, and Spark's logistic regression already caches its own iteration data.

## E8: one-core executors

E5 runs up to six tasks at once. Here each executor has **one core**, so there are never more than three tasks, which fits within the four performance cores. The cluster stays at 3 workers.

![E8](../results/experiments/e8_cores.png)

| Job | 1 core | 2 cores | 3 cores |
|---|---|---|---|
| Feature job | 37.2 s | 30.2 s | 29.2 s |
| Model training | 38.4 s | 33.0 s | 34.9 s |
| DataFrame aggregation | 17.0 s | 15.7 s | 16.4 s |

**Spark does scale here**, mainly from one to two cores: the feature job gets 1.23× faster (1.28× with three). Times include start-up, so the speedup of the work itself is higher.

**Our first explanation was only partly right.** The feature job's total task CPU time still grows: about 25 s, 34 s and 43 s ([raw numbers](../results/experiments/e8_cpu_diagnosis.csv)). Three tasks fit in the fast cores, so core count alone does not explain it. Likely candidates, which we did not measure separately, are shared memory bandwidth, Docker virtualisation and the overhead of more, smaller tasks.

Conclusion: on **one shared machine** Spark gains from a second task and little after that. A real scalability test needs separate nodes.

## What would change on a real cluster

| Here | On a cluster |
|---|---|
| Replication 3 on one disk | replicas across racks |
| Shuffle through memory | network becomes a bottleneck, so combine matters more |
| One NameNode | standby NameNode |
| 1 GB executors | larger executors, about 5 cores each |
| Fixed executor count | dynamic allocation |

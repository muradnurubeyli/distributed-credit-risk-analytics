# Loan Repayment Difficulty Analysis with Hadoop and Spark

> A distributed analytics workflow over the Home Credit Default Risk dataset: HDFS for storage, MapReduce, Spark RDDs, Spark SQL and Spark ML for processing, all running on a YARN cluster in Docker.

**Team RiskBytes** · INFT 4836 Intro to Big Data Analytics · Fall 2026
Gunel Zeynalzada · Sanan Bakirov · Mehriban Huseynli · Murad Ismayilov · Narmin Rahimli

**Deliverables:** [Final report (PDF)](report/RiskBytes_Final_Report.pdf) · [Slides (PDF)](slides/RiskBytes_Slides.pdf) · [Slides (PowerPoint)](slides/RiskBytes_Slides.pptx)

New to the code? Start with [Before reading the source code](guides/before-reading-the-source.md).

---

## Table of Contents

- [Features](#features)
- [High-level diagram](#high-level-diagram)
- [Cluster diagram](#cluster-diagram)
- [Data flow diagram](#data-flow-diagram)
- [Sequence diagrams](#sequence-diagrams)
- [Dataset](#dataset)
- [Architectural decisions](#architectural-decisions)
- [Best practices applied](#best-practices-applied)
- [Technologies used](#technologies-used)
- [Getting started](#getting-started)
- [Results](#results)
- [Performance and scalability](#performance-and-scalability)
- [Testing and validation](#testing-and-validation)
- [Failure model](#failure-model)
- [Limitations](#limitations)
- [Project structure](#project-structure)
- [Layer documentation](#layer-documentation)

---

## Features

- **58 million rows** from seven related tables, stored in HDFS.
- **The same aggregation three ways**: Java MapReduce, PySpark RDD and Spark DataFrame, checked to give identical output.
- **One row per applicant** built with Spark SQL from loan applications, credit bureau records, previous applications and monthly payment histories.
- **Risk analysis** across applicant, credit and payment factors, with charts.
- **Classification models** (logistic regression and gradient-boosted trees) evaluated on held-out applicants.
- **Eight performance and scalability experiments**, repeatable with one command.
- **One-command setup**: only Docker and `make` are needed.

---

## High-level diagram

```mermaid
flowchart LR
  CSV["7 CSV files"] -->|load| HDFS[("HDFS")]
  HDFS --> MR["Java MapReduce"]
  HDFS --> RDD["PySpark RDD"]
  HDFS --> PQ["Parquet conversion"]
  PQ --> DF["Spark DataFrame"]
  MR --> V{"Same results?"}
  RDD --> V
  DF --> V
  PQ --> SQL["Spark SQL features"]
  SQL --> AN["Analysis and charts"]
  SQL --> ML["Spark ML models"]
```

---

## Cluster diagram

```mermaid
flowchart TB
  subgraph host ["Docker host"]
    client["client: submits jobs"]
    nn["namenode: HDFS metadata"]
    rm["resourcemanager: YARN scheduling"]
    hist["history: finished job UIs"]
    subgraph workers ["worker x 3 (scalable)"]
      dn["DataNode: stores blocks"]
      nm["NodeManager: runs containers"]
    end
  end
  client -->|submit| rm
  client -->|read and write| nn
  nn --- dn
  rm --- nm
  nm -->|local reads| dn
  hist --- nn
```

A DataNode and a NodeManager share each worker, so YARN can run a task next to the block it reads (data locality).

---

## Data flow diagram

```mermaid
flowchart LR
  app["application_train<br/>307,511"]
  bb["bureau_balance<br/>27.3M"] -->|per loan| b["bureau<br/>1.7M"]
  b -->|per applicant| f
  prev["previous_application<br/>1.7M"] -->|per applicant| f
  inst["installments_payments<br/>13.6M"] -->|per instalment, then applicant| f
  pos["POS_CASH_balance<br/>10.0M"] -->|per applicant| f
  cc["credit_card_balance<br/>3.8M"] -->|per applicant| f
  app --> f["features<br/>307,511 rows"]
```

Every history table is aggregated to the applicant key **before** it is joined. This keeps shuffles small and cannot duplicate an application.

---

## Sequence diagrams

### MapReduce job on YARN

```mermaid
sequenceDiagram
  participant C as client
  participant RM as ResourceManager
  participant AM as ApplicationMaster
  participant M as map tasks
  participant R as reduce tasks
  participant H as HDFS
  C->>H: copy job jar
  C->>RM: submit job
  RM->>AM: start in a container
  AM->>RM: request containers near the data
  AM->>M: start one per input split
  M->>H: read split
  M->>M: map, then combine function
  AM->>R: start reducers
  R->>M: fetch partitions (shuffle)
  R->>R: merge, then reduce function
  R->>H: write part files
```

### Spark job on YARN

```mermaid
sequenceDiagram
  participant D as driver on client
  participant RM as ResourceManager
  participant AM as ApplicationMaster
  participant E as executors
  participant H as HDFS
  D->>RM: submit application
  RM->>AM: start in a container
  AM->>RM: request executors
  RM-->>E: launch containers
  D->>D: build DAG, split into stages at shuffles
  D->>E: send tasks
  E->>H: read partitions
  E->>E: shuffle between stages
  E-->>D: results
```

---

## Dataset

[Home Credit Default Risk](https://www.kaggle.com/competitions/home-credit-default-risk) (Kaggle). `TARGET = 1` means the applicant had repayment difficulties; this is true for **8.07%** of them.

| Table | Rows | Content |
|---|---:|---|
| `application_train` | 307,511 | current loan applications and the label |
| `bureau` | 1,716,428 | loans reported by other institutions |
| `bureau_balance` | 27,299,925 | monthly status of those loans |
| `previous_application` | 1,670,214 | earlier Home Credit applications |
| `installments_payments` | 13,605,401 | instalments due and paid |
| `POS_CASH_balance` | 10,001,358 | monthly point-of-sale and cash loans |
| `credit_card_balance` | 3,840,312 | monthly card balances |

`application_test` is not used because it has no label.

Storage in HDFS, one copy: about **2.5 GB as CSV** and **0.66 GB as Parquet** (3.8× smaller). Replication 3 triples both.

---

## Architectural decisions

| Decision | Rationale |
|---|---|
| **Java for MapReduce, Python for Spark** | The languages used for each in the course. |
| **Spark on YARN, not standalone** | One resource manager for both engines, so comparisons are fair. |
| **Own Docker image, native architecture** | Emulated images would distort timings on Apple Silicon. |
| **Counts, not rates, between map and reduce** | A combine function needs an associative operation; averages of averages are wrong. |
| **Money kept as whole cents** | Floating point sums depend on order, so engines would disagree. |
| **Parquet for later stages** | Columnar, compressed, keeps types. |
| **Aggregate before join** | Smaller shuffles, one row per applicant. |
| **Replication 3** | Every worker holds a full copy, so workers can be removed for scaling tests. |
| **YARN counts vcores and memory** | The default calculator ignores CPU. |
| **No training cache by default** | Measured slower, see experiment E7. |
| **Gender is not a model input** | It is analysed, but should not decide who is flagged. |
| **No HBase, Hive, Kafka or UI** | No objective needs random access, a warehouse, streaming or an interface. |

---

## Best practices applied

- Fixed versions and verified downloads; the whole stack builds from source.
- Explicit CSV schemas for the history tables; a header mismatch stops the job.
- Parsing and aggregation logic in small pure functions with unit tests.
- Imputation, encoding and scaling fitted on the training split only, to avoid leakage.
- A deterministic split (hash of the applicant id), so runs are comparable.
- Class weights for the 8% positive class.
- Each experiment repeated three times, reporting median, minimum and maximum.

---

## Technologies used

| Technology | Version | Used for |
|---|---|---|
| Apache Hadoop (HDFS, YARN, MapReduce) | 3.4.3 | storage, scheduling, batch jobs |
| Apache Spark (RDD, SQL, ML) | 3.5.10 | processing and models |
| Java | 11 | MapReduce |
| Python | 3.10 | Spark jobs and experiments |
| Maven, JUnit 5 | 3.9, 5.11 | Java build and tests |
| pytest | 8.3 | Python tests |
| matplotlib | 3.9 | charts |
| Docker Compose | | cluster |

---

## Getting started

**Prerequisites:** Docker with about 12 GB of memory, `make`, and about 15 GB of free disk space.

**1. Get the data.** Put the seven CSV files from the table above in `data/`. Download them from Kaggle (accept the competition rules first):

```bash
kaggle competitions download -c home-credit-default-risk -p data && unzip data/*.zip -d data
```

**2. Run everything.**

```bash
make all        # build, start the cluster, load HDFS, run every stage
```

Or one step at a time:

```bash
make build      # build the image
make up         # start the cluster with 3 workers
make load       # copy the CSVs into HDFS
make pipeline   # MapReduce, Parquet, RDD, DataFrame, validation, features, analysis, models
```

**3. Look around.**

| Web UI | Address |
|---|---|
| HDFS NameNode | http://localhost:19870 |
| YARN ResourceManager | http://localhost:18088 |
| Spark history (stages, DAGs) | http://localhost:18080 |
| MapReduce history | http://localhost:29888 |

**Other commands**

| Command | Does |
|---|---|
| `make test` | Python tests on the running cluster |
| `make smoke` | whole pipeline on generated data, no download needed |
| `make experiments` | all performance and scalability experiments |
| `make down` | stop the cluster (also empties HDFS; `make up load` restores it) |

Results are written to `results/`.

---

## Results

### What goes with repayment difficulty

Overall rate: **8.07%**. These are associations, not proof of cause.

| Factor | Lowest group | Highest group |
|---|---|---|
| External credit score (`EXT_SOURCE_2`) | above 0.6: 4.6% | 0.2 or below: 18.8% |
| Credit card utilisation | 10% or less: 5.4% | above 90%: 19.3% |
| Previous applications refused | none: 7.1% | more than half: 15.9% |
| Instalments paid late | none: 6.8% | above 30%: 12.9% |
| Age | over 60: 4.9% | 30 or under: 11.4% |
| Education (excluding the 164 academic degrees) | higher: 5.4% | lower secondary: 10.9% |

![Card utilisation](results/analysis/card_utilisation.png)
![Late instalments](results/analysis/late_instalment_share.png)

All charts and tables: [results/analysis](results/analysis).

### Models

Tested on about 20% of applicants that were never used in training.

| Model | ROC-AUC | PR-AUC | Precision | Recall |
|---|---:|---:|---:|---:|
| Random guess | 0.500 | 0.081 | | |
| Logistic regression, application form only | 0.734 | 0.208 | 0.157 | 0.664 |
| Logistic regression, with history | 0.748 | 0.222 | 0.164 | 0.669 |
| Gradient-boosted trees, with history | 0.748 | 0.233 | 0.164 | 0.686 |

**Interpretation**

- The external scores are the strongest inputs in all three models.
- History tables add a real but modest gain (+0.014 ROC-AUC). Card utilisation and late payments are the most useful additions.
- Trees do not beat logistic regression on ROC-AUC, so the simpler, explainable model is a reasonable choice.
- About two thirds of difficult cases are caught, but only 1 in 6 flagged applicants had difficulties. This can prioritise manual review; it should not reject anyone automatically.

---

## Performance and scalability

Measured on one Apple Silicon laptop (10 cores: 4 performance, 6 efficiency), 3 runs each, median wall-clock time **including job start-up**. Details and reasoning: [guides/performance-and-scaling.md](guides/performance-and-scaling.md).

| # | Question | Finding |
|---|---|---|
| E1 | Which engine? | DataFrame 16.0 s, MapReduce 17.4 s, RDD 20.2 s |
| E2 | Combine function? | shuffle 571 MB → 45 MB (12.6× less), time 20.7 s → 18.7 s |
| E2 | `reduceByKey` or `groupByKey`? | shuffle 9.6 MB vs 59 MB |
| E3 | CSV or Parquet? | 15.9 s vs 14.8 s |
| E4 | 10× more data? | only about 20–50% more time; start-up dominates |
| E5 | More workers? | MapReduce 30.5 → 18.5 s; Spark jobs with 2-core executors flat or slightly slower |
| E6 | Shuffle partitions? | 2–6 best (18 s), 384 clearly worse (25 s) |
| E7 | Cache training data? | slower: 37.5 s vs 27.5 s |
| E8 | Spark with one-core executors? | feature job 37.2 → 30.2 → 29.2 s on 1, 2, 3 cores |

![Workers](results/experiments/e5_workers.png)

With one-core executors (E8) Spark does speed up from one to two cores, then levels off:

![One-core executors](results/experiments/e8_cores.png)

---

## Testing and validation

| Check | How |
|---|---|
| MapReduce, RDD and DataFrame agree | `jobs/validate.py` fails the pipeline on any differing row |
| Joins keep one row per applicant | `jobs/features.py` compares row counts and fails otherwise |
| Java logic, with and without combine | 5 JUnit tests, run during `make build` |
| Parsing, features, split, models | 15 pytest tests, `make test` |
| Reproducible from empty | `make down && make all` |

---

## Failure model

| Failure | What happens |
|---|---|
| A CSV file is missing | `load_raw.sh` stops and names it |
| Columns differ from the schema | Spark fails the read |
| Engines disagree | the pipeline stops at validation |
| A task fails | YARN and Spark retry it |
| A worker is lost | its blocks exist on the other workers |
| The NameNode is lost | HDFS is unavailable; it is a single point of failure here (no standby) |

---

## Limitations

- All "nodes" share one laptop, so there is no real network and extra tasks compete for the same hardware.
- Times include 6–10 s of Spark start-up, which hides small differences.
- Models use summary features and fixed settings; no hyperparameter search or time-based validation.
- Age is a model input; a real lender would need a legal and fairness review.

---

## Project structure

```text
.
├── docker/              # image and Hadoop/Spark configuration
├── docker-compose.yml   # the cluster
├── mapreduce/           # Java jobs and tests
├── spark/riskbytes/     # PySpark package: tables, features, model, jobs
├── scripts/             # load, pipeline and experiment runners
├── tests/               # Python tests and sample data generator
├── report/              # final report (Word and PDF)
├── slides/              # presentation slides
├── results/             # charts, tables, metrics
├── guides/              # reading order, performance and scaling
├── data/                # CSV files (not in git)
└── Makefile
```

---

## Layer documentation

| Document | About |
|---|---|
| [Before reading the source](guides/before-reading-the-source.md) | goals and reading order |
| [Performance and scaling](guides/performance-and-scaling.md) | the experiments explained |
| [docker](docker/README.md) | image and cluster configuration |
| [mapreduce](mapreduce/README.md) | the two Java jobs |
| [spark](spark/README.md) | the PySpark package |
| [scripts](scripts/README.md) | how stages are run |
| [tests](tests/README.md) | what is covered |

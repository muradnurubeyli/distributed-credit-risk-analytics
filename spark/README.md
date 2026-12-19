# Spark layer

`run.py <job>` starts one of the jobs in `riskbytes/jobs`.

| Module | Responsibility |
|---|---|
| `config` | HDFS paths and session |
| `tables` | schemas and readers |
| `records` | line parsing for RDD jobs |
| `features` | Spark SQL, one row per applicant |
| `model` | feature selection, split, pipeline, metrics |

| Job | Does |
|---|---|
| `ingest` | CSV to Parquet |
| `aggregate` | the MapReduce calculations as RDD or DataFrame |
| `validate` | compares the three engines |
| `features` | builds the feature table |
| `analysis` | difficulty rate per factor, correlations, charts |
| `train` | trains and evaluates the models |
| `sample` | smaller copies for the data-size experiment |

## Model pipeline

```mermaid
flowchart LR
  f["features"] --> s["split 80/20<br/>by id hash"]
  s --> i["median imputer"]
  i --> e["index and one-hot"]
  e --> a["assemble vector"]
  a --> m["logistic regression<br/>or boosted trees"]
  m --> ev["ROC-AUC, PR-AUC,<br/>precision, recall"]
```

All fitting happens on the training split. Positive cases get a higher class weight because only 8% of applicants have difficulties.

## Definitions

- **Late instalment**: last payment day after the due day. Part payments of one instalment are added together first.
- **Underpaid**: paid total below the amount due.
- **Card utilisation**: balance divided by limit, averaged over months.

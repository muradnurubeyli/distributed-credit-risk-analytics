# Scripts

| Script | Runs in | Does |
|---|---|---|
| `load_raw.sh <folder>` | client | copies CSVs to HDFS and prints block information |
| `submit.sh [options] -- <job>` | client | packages the code and calls `spark-submit` |
| `pipeline.sh` | client | every stage in order, stopping on the first failure |
| `experiments.py e1 ... e7` | client | times the experiments, writes CSV and charts |
| `run_experiments.sh` | host | all experiments, scaling workers for E5 |

Set `RISKBYTES_ROOT` to run against another HDFS folder; `make smoke` uses this to keep test data apart.

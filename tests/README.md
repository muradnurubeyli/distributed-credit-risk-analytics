# Tests

`make test` runs the Python tests; the Java tests run inside `make build`.

| Area | Checked |
|---|---|
| Parsing | quoted fields, late, early and missing payments |
| Engines | RDD (`reduceByKey` and `groupByKey`) equals DataFrame |
| Features | one row per applicant, part payments counted once |
| Model | no target or gender among inputs, split does not overlap, both algorithms train |
| MapReduce (Java) | results with and without the combine function |

`sample_data.py` generates small random tables with the real column names. Its labels are random, so model scores on it mean nothing.

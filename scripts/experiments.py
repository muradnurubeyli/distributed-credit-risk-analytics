#!/usr/bin/env python3
"""Performance and scalability experiments. Each case runs several times."""
import argparse
import csv
import json
import os
import re
import statistics
import subprocess
import time

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = os.environ.get("RISKBYTES_ROOT", "hdfs://namenode:8020/riskbytes")
RESULTS = os.path.join(os.environ.get("RISKBYTES_RESULTS", "/app/results"), "experiments")
JAR = "/opt/jobs/riskbytes-mapreduce.jar"
TABLE = "installments_payments"
TITLES = {
    "e1_engines": "E1: same aggregation, three engines",
    "e2_combine": "E2: reducing data before the shuffle",
    "e3_format": "E3: CSV or Parquet",
    "e4_data_size": "E4: growing data size",
    "e5_workers": "E5: number of workers",
    "e6_partitions": "E6: shuffle partitions",
    "e7_cache": "E7: caching the training data",
    "e8_cores": "E8: Spark with one-core executors",
}
FIELDS = ["case", "median_seconds", "min_seconds", "max_seconds", "shuffle_bytes"]


def run(command):
    started = time.perf_counter()
    done = subprocess.run(command, capture_output=True, text=True)
    seconds = time.perf_counter() - started
    if done.returncode:
        raise RuntimeError(f"{' '.join(command)}\n{done.stderr[-4000:]}")
    return seconds, done.stdout, done.stderr


def mapreduce(table=TABLE, combine=True):
    output = f"{ROOT}/output/bench-mapreduce"
    run(["hdfs", "dfs", "-rm", "-r", "-f", output])
    seconds, _, log = run([
        "hadoop", "jar", JAR, "az.riskbytes.mr.PaymentHistoryJob",
        f"-Driskbytes.combine={str(combine).lower()}", f"{ROOT}/raw/{table}", output,
    ])
    return seconds, int(re.search(r"Reduce shuffle bytes=(\d+)", log).group(1))


def spark(job, conf=()):
    options = [item for setting in conf for item in ("--conf", setting)]
    seconds, out, _ = run(["/app/scripts/submit.sh", *options, "--", *job])
    metrics = json.loads(re.search(r"^METRICS (.*)$", out, re.M).group(1))
    return seconds, metrics.get("shuffle_bytes", "")


def aggregate(engine, table=TABLE, conf=(), extra=()):
    job = ["aggregate", "payments", "--engine", engine, "--table", table, *extra]
    return spark(job, ("spark.sql.shuffle.partitions=6", *conf))


def engines(table=TABLE):
    return {
        "mapreduce": lambda: mapreduce(table),
        "rdd": lambda: aggregate("rdd", table),
        "dataframe": lambda: aggregate("df", table),
    }


def e1_engines(args):
    return engines()


def e2_combine(args):
    return {
        "mapreduce with combine": lambda: mapreduce(combine=True),
        "mapreduce without combine": lambda: mapreduce(combine=False),
        "rdd reduceByKey": lambda: aggregate("rdd"),
        "rdd groupByKey": lambda: aggregate("rdd", extra=("--grouping", "group")),
    }


def e3_format(args):
    return {
        source: lambda source=source: aggregate("df", extra=("--source", source))
        for source in ("csv", "parquet")
    }


def e4_data_size(args):
    run(["/app/scripts/submit.sh", "--", "sample"])
    cases = {}
    for percent in (10, 25, 50, 100):
        table = TABLE if percent == 100 else f"{TABLE}_{percent}pct"
        for engine, case in engines(table).items():
            cases[f"{engine} {percent}%"] = case
    return cases


def e5_workers(args):
    # the host script scales the cluster, this only runs one size
    conf = (f"spark.executor.instances={args.workers}",)
    return {
        f"mapreduce {args.workers} workers": mapreduce,
        f"dataframe {args.workers} workers": lambda: aggregate("df", conf=conf),
        f"features {args.workers} workers": lambda: spark(["features"], conf),
        f"training {args.workers} workers": lambda: spark(
            ["train", "--only", "gbt_all_features"], conf
        ),
    }


def e6_partitions(args):
    return {
        f"{count} partitions": lambda count=count: spark(
            ["aggregate", "payments", "--engine", "df", "--source", "parquet"],
            (f"spark.sql.shuffle.partitions={count}", "spark.sql.adaptive.enabled=false"),
        )
        for count in (2, 6, 24, 96, 384)
    }


def e7_cache(args):
    job = ["train", "--only", "logistic_all_features"]
    return {"cached": lambda: spark([*job, "--cache"]), "not cached": lambda: spark(job)}


def e8_cores(args):
    # one-core executors keep the task count within the laptop's fast cores
    cases = {}
    for count in (1, 2, 3):
        conf = ("spark.executor.cores=1", f"spark.executor.instances={count}")
        cases[f"features {count} cores"] = lambda conf=conf: spark(["features"], conf)
        cases[f"dataframe {count} cores"] = lambda conf=conf: aggregate("df", conf=conf)
        cases[f"training {count} cores"] = lambda conf=conf: spark(
            ["train", "--only", "gbt_all_features"], conf
        )
    return cases


EXPERIMENTS = {
    "e1": e1_engines, "e2": e2_combine, "e3": e3_format, "e4": e4_data_size,
    "e5": e5_workers, "e6": e6_partitions, "e7": e7_cache, "e8": e8_cores,
}


def measure(case, repeats):
    runs = [case() for _ in range(repeats)]
    times = [seconds for seconds, _ in runs]
    return {
        "median_seconds": round(statistics.median(times), 2),
        "min_seconds": round(min(times), 2),
        "max_seconds": round(max(times), 2),
        "shuffle_bytes": runs[-1][1],
    }


def save(name, rows):
    """Merges with earlier rows so that E5 can be filled one cluster size at a time."""
    path = os.path.join(RESULTS, f"{name}.csv")
    merged = {}
    if os.path.exists(path):
        with open(path, newline="") as handle:
            merged = {row["case"]: row for row in csv.DictReader(handle)}
    merged.update({row["case"]: row for row in rows})

    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, FIELDS)
        writer.writeheader()
        writer.writerows(merged.values())

    draw(name, list(merged.values()))


def draw(name, rows):
    if name in ("e5_workers", "e8_cores"):
        # keep each job's cluster sizes next to each other
        rows = sorted(rows, key=lambda row: row["case"].split())
    figure, axis = plt.subplots(figsize=(9, 0.4 * len(rows) + 1.5))
    axis.barh([row["case"] for row in rows], [float(row["median_seconds"]) for row in rows])
    axis.invert_yaxis()
    axis.set(title=TITLES[name], xlabel="median seconds")
    figure.tight_layout()
    figure.savefig(os.path.join(RESULTS, f"{name}.png"), dpi=150)
    plt.close(figure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiments", nargs="+", choices=EXPERIMENTS)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--workers", type=int, default=3)
    args = parser.parse_args()

    os.makedirs(RESULTS, exist_ok=True)
    for name in args.experiments:
        rows = []
        for label, case in EXPERIMENTS[name](args).items():
            row = {"case": label, **measure(case, args.repeats)}
            print(name, row, flush=True)
            rows.append(row)
            save(EXPERIMENTS[name].__name__, rows)


if __name__ == "__main__":
    main()

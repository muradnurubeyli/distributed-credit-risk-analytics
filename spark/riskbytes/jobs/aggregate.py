"""The two MapReduce aggregations again, using RDDs or DataFrames."""
import argparse
import json
import time

from pyspark.sql import functions as F

from .. import records
from ..config import output_path, raw_path, spark_session
from ..metrics import shuffle_write_bytes
from ..tables import read_csv, read_parquet

# the same parallelism for MapReduce reducers, RDDs and DataFrames
PARTITIONS = 6


def _rows(spark, table):
    lines = spark.sparkContext.textFile(raw_path(table))
    header = lines.first()
    columns = records.split_line(header)
    return columns, lines.filter(lambda line: line != header).map(records.split_line)


def _sum_by_key(pairs, grouping):
    if grouping == "group":
        # kept only to show why it is worse: every record crosses the network
        return pairs.groupByKey(PARTITIONS).mapValues(
            lambda values: tuple(map(sum, zip(*values)))
        )
    return pairs.reduceByKey(records.add_tuples, PARTITIONS)


def default_rate_rdd(spark, column, grouping="reduce"):
    columns, rows = _rows(spark, "application_train")
    category, target = columns.index(column), columns.index("TARGET")
    pairs = rows.map(lambda fields: records.default_pair(fields, category, target))
    return _sum_by_key(pairs, grouping).map(records.to_line)


def payments_rdd(spark, grouping="reduce", table="installments_payments"):
    columns, rows = _rows(spark, table)
    applicant, due, paid, amount = (
        columns.index(name)
        for name in ("SK_ID_CURR", "DAYS_INSTALMENT", "DAYS_ENTRY_PAYMENT", "AMT_PAYMENT")
    )
    pairs = rows.map(
        lambda f: (int(f[applicant]), records.payment_stats(f[due], f[paid], f[amount]))
    )
    return _sum_by_key(pairs, grouping).map(records.to_line)


def default_rate_df(applications, column):
    return applications.groupBy(
        F.coalesce(F.col(column), F.lit("UNKNOWN")).alias("category")
    ).agg(F.count("*").alias("applications"), F.sum("TARGET").alias("defaults"))


def payments_df(installments):
    delay = F.coalesce(
        (F.col("DAYS_ENTRY_PAYMENT") - F.col("DAYS_INSTALMENT")).cast("long"), F.lit(0)
    )
    cents = F.coalesce(F.floor(F.col("AMT_PAYMENT") * 100 + 0.5), F.lit(0))
    return installments.groupBy("SK_ID_CURR").agg(
        F.count("*").alias("payments"),
        F.sum((delay > 0).cast("long")).alias("late_payments"),
        F.sum(F.greatest(delay, F.lit(0))).alias("days_late"),
        F.sum(cents).alias("paid_cents"),
    )


def _as_lines(frame):
    return frame.select(F.concat_ws("\t", *[F.col(c).cast("string") for c in frame.columns]))


def delete(spark, location):
    # saveAsTextFile refuses to overwrite
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    path = spark._jvm.org.apache.hadoop.fs.Path(location)
    path.getFileSystem(conf).delete(path, True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", choices=["default-rate", "payments"])
    parser.add_argument("--engine", choices=["rdd", "df"], default="rdd")
    parser.add_argument("--source", choices=["csv", "parquet"], default="csv")
    parser.add_argument("--grouping", choices=["reduce", "group"], default="reduce")
    parser.add_argument("--table", default="installments_payments", help="input for payments")
    parser.add_argument("--column", default="NAME_INCOME_TYPE")
    args = parser.parse_args()

    spark = spark_session(f"{args.job}-{args.engine}")
    started = time.perf_counter()
    target = output_path(f"{args.job}-{args.engine}")

    if args.engine == "rdd":
        delete(spark, target)
        if args.job == "payments":
            lines = payments_rdd(spark, args.grouping, args.table)
        else:
            lines = default_rate_rdd(spark, args.column, args.grouping)
        lines.saveAsTextFile(target)
    else:
        table = args.table if args.job == "payments" else "application_train"
        read = read_csv if args.source == "csv" else read_parquet
        data = read(spark, table)
        result = payments_df(data) if args.job == "payments" else default_rate_df(data, args.column)
        _as_lines(result).write.mode("overwrite").text(target)

    print("METRICS " + json.dumps({
        "seconds": time.perf_counter() - started,
        "shuffle_bytes": shuffle_write_bytes(spark),
    }))
    spark.stop()


if __name__ == "__main__":
    main()

"""Writes smaller copies of one raw table for the data-size experiment."""
import argparse

from ..config import raw_path, spark_session


def sample_table(table, percent):
    return f"{table}_{percent}pct"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", default="installments_payments")
    parser.add_argument("--percent", type=int, nargs="+", default=[10, 25, 50])
    args = parser.parse_args()

    spark = spark_session("sample-data")
    # no schema, so values are copied exactly as they appear in the source
    rows = spark.read.option("header", True).csv(raw_path(args.table))
    for percent in args.percent:
        target = raw_path(sample_table(args.table, percent))
        rows.sample(fraction=percent / 100, seed=42).write.mode("overwrite").option(
            "header", True
        ).csv(target)
    spark.stop()


if __name__ == "__main__":
    main()

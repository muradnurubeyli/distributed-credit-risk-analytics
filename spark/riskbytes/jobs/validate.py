"""Fails unless MapReduce, RDD and DataFrame outputs are identical."""
import sys

from ..config import output_path, spark_session

ENGINES = ["mapreduce", "rdd", "df"]


def difference(expected, actual):
    return expected.exceptAll(actual).count() + actual.exceptAll(expected).count()


def main():
    spark = spark_session("validate-engines")
    failed = False
    for job in ["default-rate", "payments"]:
        reference, *others = (spark.read.text(output_path(f"{job}-{e}")) for e in ENGINES)
        for engine, other in zip(ENGINES[1:], others):
            mismatches = difference(reference, other)
            failed = failed or mismatches > 0
            print(f"{job}: mapreduce vs {engine}: {mismatches} mismatching rows")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()

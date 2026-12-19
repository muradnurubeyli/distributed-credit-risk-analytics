"""Converts the raw CSV files in HDFS to Parquet."""
from ..config import parquet_path, spark_session
from ..tables import SCHEMAS, read_csv, read_parquet


def main():
    spark = spark_session("ingest-parquet")
    for table in SCHEMAS:
        read_csv(spark, table).write.mode("overwrite").parquet(parquet_path(table))
        print(f"{table}: {read_parquet(spark, table).count():,} rows")
    spark.stop()


if __name__ == "__main__":
    main()

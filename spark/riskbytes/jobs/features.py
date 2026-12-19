from ..config import parquet_path, spark_session
from ..features import build_features
from ..tables import SCHEMAS, read_parquet


def main():
    spark = spark_session("build-features")
    for table in SCHEMAS:
        read_parquet(spark, table).createOrReplaceTempView(table)

    features = build_features(spark)
    features.explain()
    features.write.mode("overwrite").parquet(parquet_path("features"))

    applications = spark.table("application_train").count()
    rows = read_parquet(spark, "features").count()
    if rows != applications:
        raise RuntimeError(f"Joins changed the row count: {applications} -> {rows}")
    print(f"features: {rows:,} applicants")
    # the experiment runner reads this line
    print("METRICS {}")
    spark.stop()


if __name__ == "__main__":
    main()

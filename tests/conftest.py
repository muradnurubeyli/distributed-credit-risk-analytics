import glob
import os
import sys

SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
sys.path += [f"{SPARK_HOME}/python", *glob.glob(f"{SPARK_HOME}/python/lib/py4j-*.zip")]
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "spark"))

import pytest
from pyspark.sql import SparkSession

from riskbytes import config, tables
from sample_data import generate


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.eventLog.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="session")
def sample(spark, tmp_path_factory):
    """Sample tables laid out like HDFS and registered as temp views."""
    root = tmp_path_factory.mktemp("riskbytes")
    generate(str(root / "csv"))
    config.ROOT = f"file://{root}"
    for table in tables.SCHEMAS:
        folder = root / "raw" / table
        folder.mkdir(parents=True)
        (root / "csv" / f"{table}.csv").rename(folder / f"{table}.csv")
        tables.read_csv(spark, table).createOrReplaceTempView(table)
    return root

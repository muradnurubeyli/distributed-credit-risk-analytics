import os

from pyspark.sql import SparkSession

ROOT = os.environ.get("RISKBYTES_ROOT", "hdfs://namenode:8020/riskbytes")
RESULTS_DIR = os.environ.get("RISKBYTES_RESULTS", "/app/results")


def raw_path(table):
    return f"{ROOT}/raw/{table}"


def parquet_path(table):
    return f"{ROOT}/parquet/{table}"


def output_path(name):
    return f"{ROOT}/output/{name}"


def spark_session(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()

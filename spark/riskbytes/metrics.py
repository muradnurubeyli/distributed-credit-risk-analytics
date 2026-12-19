import json
from urllib.request import urlopen


def shuffle_write_bytes(spark):
    """Asks the running Spark UI how much data the stages wrote to shuffle."""
    context = spark.sparkContext
    url = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}/stages"
    with urlopen(url) as response:
        return sum(stage["shuffleWriteBytes"] for stage in json.load(response))

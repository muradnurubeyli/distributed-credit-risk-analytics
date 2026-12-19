from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

SEED = 42

# gender is analysed but deliberately not used to score applicants
EXCLUDED = {"SK_ID_CURR", "TARGET", "CODE_GENDER", "weight"}

APPLICATION_PREFIXES = ("AMT_", "NAME_", "FLAG_", "EXT_", "CNT_", "REGION_", "OCCUPATION_")
APPLICATION_DERIVED = {"credit_to_income", "annuity_to_income", "age_years", "employed_years"}


def feature_columns(frame, application_only=False):
    """Returns (numeric, categorical) column names."""
    selected = [
        (name, kind) for name, kind in frame.dtypes
        if name not in EXCLUDED
        and (not application_only
             or name.startswith(APPLICATION_PREFIXES)
             or name in APPLICATION_DERIVED)
    ]
    numeric = [name for name, kind in selected if kind != "string"]
    categorical = [name for name, kind in selected if kind == "string"]
    return numeric, categorical


def split(frame):
    """Hashing the id gives the same split on every run and cluster size."""
    bucket = F.pmod(F.xxhash64("SK_ID_CURR"), F.lit(10))
    return frame.filter(bucket < 8), frame.filter(bucket >= 8)


def add_class_weights(train):
    rate = train.agg(F.avg("TARGET")).first()[0]
    weight = F.when(F.col("TARGET") == 1, 0.5 / rate).otherwise(0.5 / (1 - rate))
    return train.withColumn("weight", weight)


def build_pipeline(numeric, categorical, algorithm):
    # everything below is fitted on the training split only, so nothing leaks from test
    imputed = [f"{name}_imputed" for name in numeric]
    indexed = [f"{name}_index" for name in categorical]
    encoded = [f"{name}_vector" for name in categorical]
    stages = [
        Imputer(inputCols=numeric, outputCols=imputed, strategy="median"),
        StringIndexer(inputCols=categorical, outputCols=indexed, handleInvalid="keep"),
        OneHotEncoder(inputCols=indexed, outputCols=encoded),
        VectorAssembler(inputCols=imputed + encoded, outputCol="assembled"),
    ]
    common = {"labelCol": "TARGET", "weightCol": "weight"}
    if algorithm == "logistic":
        stages += [
            StandardScaler(inputCol="assembled", outputCol="features"),
            LogisticRegression(maxIter=50, regParam=0.01, **common),
        ]
    else:
        stages += [GBTClassifier(featuresCol="assembled", maxIter=30, maxDepth=5, seed=SEED, **common)]
    return Pipeline(stages=stages)


def evaluate(predictions):
    scores = {
        metric: BinaryClassificationEvaluator(labelCol="TARGET", metricName=metric).evaluate(predictions)
        for metric in ("areaUnderROC", "areaUnderPR")
    }
    counts = {
        (row["TARGET"], int(row["prediction"])): row["count"]
        for row in predictions.groupBy("TARGET", "prediction").count().collect()
    }
    true_pos, false_pos = counts.get((1, 1), 0), counts.get((0, 1), 0)
    false_neg, true_neg = counts.get((1, 0), 0), counts.get((0, 0), 0)
    precision = true_pos / (true_pos + false_pos) if true_pos + false_pos else 0.0
    recall = true_pos / (true_pos + false_neg) if true_pos + false_neg else 0.0
    scores.update(
        precision=precision,
        recall=recall,
        f1=2 * precision * recall / (precision + recall) if precision + recall else 0.0,
        true_positive=true_pos,
        false_positive=false_pos,
        false_negative=false_neg,
        true_negative=true_neg,
    )
    return scores

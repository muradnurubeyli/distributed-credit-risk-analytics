"""Trains and compares the repayment difficulty models."""
import argparse
import json
import os
import time

from .. import model
from ..config import RESULTS_DIR, spark_session
from ..tables import read_parquet

# name -> (algorithm, use only the application form)
EXPERIMENTS = {
    "logistic_application_only": ("logistic", True),
    "logistic_all_features": ("logistic", False),
    "gbt_all_features": ("gbt", False),
}


def importances(fitted, predictions, top=20):
    """Pairs model weights with the names Spark stored in the vector metadata."""
    estimator = fitted.stages[-1]
    weights = getattr(estimator, "featureImportances", None)
    if weights is None:
        weights = estimator.coefficients
    attributes = predictions.schema["assembled"].metadata["ml_attr"]["attrs"]
    names = {a["idx"]: a["name"] for group in attributes.values() for a in group}
    ranked = sorted(enumerate(weights.toArray()), key=lambda item: abs(item[1]), reverse=True)
    return [(names[i], float(w)) for i, w in ranked[:top]]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", choices=EXPERIMENTS)
    # off by default: E7 showed that filling the cache costs more than rereading Parquet
    parser.add_argument("--cache", action="store_true")
    args = parser.parse_args()

    spark = spark_session("train-models")
    features = read_parquet(spark, "features")
    train, test = model.split(features)
    train = model.add_class_weights(train)
    if args.cache:
        train, test = train.cache(), test.cache()

    results = {}
    for name, (algorithm, application_only) in EXPERIMENTS.items():
        if args.only and name != args.only:
            continue
        numeric, categorical = model.feature_columns(features, application_only)
        started = time.perf_counter()
        fitted = model.build_pipeline(numeric, categorical, algorithm).fit(train)
        seconds = time.perf_counter() - started
        predictions = fitted.transform(test)
        results[name] = model.evaluate(predictions)
        results[name]["fit_seconds"] = seconds
        results[name]["top_features"] = importances(fitted, predictions)
        print(name, {k: v for k, v in results[name].items() if k != "top_features"})

    if not args.only:
        os.makedirs(RESULTS_DIR, exist_ok=True)
        with open(os.path.join(RESULTS_DIR, "model_metrics.json"), "w") as handle:
            json.dump(results, handle, indent=2)
    print("METRICS " + json.dumps({"seconds": sum(r["fit_seconds"] for r in results.values())}))
    spark.stop()


if __name__ == "__main__":
    main()

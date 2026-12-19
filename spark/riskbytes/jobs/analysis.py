"""Repayment difficulty rate across applicant, credit and payment factors."""
import csv
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from ..config import RESULTS_DIR, spark_session
from ..tables import read_parquet


def band(column, *edges):
    """SQL CASE that sorts a numeric column into labelled ranges."""
    cases = [f"WHEN {column} IS NULL THEN '0: no data'"]
    cases += [f"WHEN {column} <= {edge} THEN '{i}: <= {edge}'" for i, edge in enumerate(edges, 1)]
    return f"CASE {' '.join(cases)} ELSE '{len(edges) + 1}: > {edges[-1]}' END"


FACTORS = {
    "gender": "CODE_GENDER",
    "education": "NAME_EDUCATION_TYPE",
    "income_type": "NAME_INCOME_TYPE",
    "occupation": "OCCUPATION_TYPE",
    "contract_type": "NAME_CONTRACT_TYPE",
    "age": band("age_years", 30, 40, 50, 60),
    "income": band("AMT_INCOME_TOTAL", 100000, 150000, 225000, 350000),
    "annuity_to_income": band("annuity_to_income", 0.1, 0.2, 0.3),
    "external_score": band("EXT_SOURCE_2", 0.2, 0.4, 0.6),
    "bureau_months_overdue": band("bureau_months_overdue", 0, 3, 12),
    "previous_refused_share": band("previous_refused_share", 0, 0.25, 0.5),
    "late_instalment_share": band("instalment_late_share", 0, 0.1, 0.3),
    "card_utilisation": band("card_utilisation", 0.1, 0.5, 0.9),
}


def rate_by(features, expression):
    return (
        features.groupBy(F.expr(expression).alias("value"))
        .agg(F.count("*").alias("applicants"), F.avg("TARGET").alias("difficulty_rate"))
        .orderBy("value")
        .collect()
    )


def save_csv(path, header, rows):
    with open(path, "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def save_chart(path, title, rows, overall):
    figure, axis = plt.subplots(figsize=(9, 0.45 * len(rows) + 1.5))
    labels = [f"{row['value']} (n={row['applicants']:,})" for row in rows]
    axis.barh(labels, [100 * row["difficulty_rate"] for row in rows])
    axis.axvline(100 * overall, color="black", linestyle="--", label="overall")
    axis.invert_yaxis()
    axis.set(title=title, xlabel="applicants with repayment difficulties (%)")
    axis.legend()
    figure.tight_layout()
    figure.savefig(path, dpi=150)
    plt.close(figure)


def correlations(features):
    numeric = [
        name for name, kind in features.dtypes
        if kind != "string" and name not in ("SK_ID_CURR", "TARGET")
    ]
    row = features.select([F.corr(name, "TARGET").alias(name) for name in numeric]).first()
    found = [(name, row[name]) for name in numeric if row[name] is not None]
    return sorted(found, key=lambda item: abs(item[1]), reverse=True)


def main():
    spark = spark_session("analysis")
    features = read_parquet(spark, "features").cache()
    folder = os.path.join(RESULTS_DIR, "analysis")
    os.makedirs(folder, exist_ok=True)

    overall = features.agg(F.avg("TARGET")).first()[0]
    print(f"overall difficulty rate: {overall:.4f}")
    for name, expression in FACTORS.items():
        rows = rate_by(features, expression)
        save_csv(f"{folder}/{name}.csv", ["value", "applicants", "difficulty_rate"], rows)
        save_chart(f"{folder}/{name}.png", name.replace("_", " "), rows, overall)

    save_csv(f"{folder}/correlations.csv", ["feature", "correlation"], correlations(features))
    spark.stop()


if __name__ == "__main__":
    main()

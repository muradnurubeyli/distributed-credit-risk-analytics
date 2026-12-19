import pytest

from riskbytes import model, records, tables
from riskbytes.features import build_features
from riskbytes.jobs import aggregate, analysis


@pytest.fixture(scope="module")
def features(spark, sample):
    return build_features(spark).cache()


@pytest.mark.parametrize("row, expected", [
    (("-100.0", "-90.0", "10.5"), (1, 1, 10, 1050)),
    (("-70.0", "-75.0", "20.25"), (1, 0, 0, 2025)),
    (("-40.0", "", ""), (1, 0, 0, 0)),
])
def test_payment_stats(row, expected):
    assert records.payment_stats(*row) == expected


def test_quoted_field_stays_whole():
    assert records.split_line('1,"Spouse, partner",') == ["1", "Spouse, partner", ""]


@pytest.mark.parametrize("grouping", ["reduce", "group"])
def test_rdd_payments_match_dataframe(spark, sample, grouping):
    frame = aggregate.payments_df(tables.read_csv(spark, "installments_payments"))
    expected = {"\t".join(map(str, row)) for row in frame.collect()}
    assert set(aggregate.payments_rdd(spark, grouping).collect()) == expected


def test_rdd_default_rate_matches_dataframe(spark, sample):
    applications = tables.read_csv(spark, "application_train")
    frame = aggregate.default_rate_df(applications, "NAME_TYPE_SUITE")
    expected = {"\t".join(map(str, row)) for row in frame.collect()}
    assert set(aggregate.default_rate_rdd(spark, "NAME_TYPE_SUITE").collect()) == expected


def test_sampled_table_uses_source_schema(spark, sample):
    folder = sample / "raw" / "installments_payments_10pct"
    folder.mkdir()
    source = sample / "raw" / "installments_payments" / "installments_payments.csv"
    (folder / "part.csv").write_text("".join(source.read_text().splitlines(True)[:11]))
    assert tables.read_csv(spark, "installments_payments_10pct").count() == 10


def test_one_feature_row_per_applicant(spark, features):
    applications = spark.table("application_train").count()
    assert features.count() == applications
    assert features.select("SK_ID_CURR").distinct().count() == applications


def test_partial_payments_count_as_one_instalment(spark, sample):
    spark.createDataFrame(
        [(1, 1, 1.0, 1.0, -10.0, -12.0, 100.0, 60.0), (1, 1, 1.0, 1.0, -10.0, -11.0, 100.0, 40.0)],
        tables.SCHEMAS["installments_payments"],
    ).createOrReplaceTempView("installments_payments")
    from riskbytes.features import INSTALMENTS

    row = spark.sql(INSTALMENTS).first()
    tables.read_csv(spark, "installments_payments").createOrReplaceTempView("installments_payments")
    assert (row["instalments"], row["instalment_underpaid_share"]) == (1, 0)


def test_analysis_covers_every_applicant(spark, features):
    for expression in analysis.FACTORS.values():
        rows = analysis.rate_by(features, expression)
        assert sum(row["applicants"] for row in rows) == features.count()


def test_split_has_no_overlap(features):
    train, test = model.split(features)
    assert train.count() + test.count() == features.count()
    assert train.join(test, "SK_ID_CURR").count() == 0


def test_model_never_sees_target_or_gender(features):
    numeric, categorical = model.feature_columns(features)
    assert not {"TARGET", "SK_ID_CURR", "CODE_GENDER"} & set(numeric + categorical)


@pytest.mark.parametrize("algorithm", ["logistic", "gbt"])
def test_pipeline_trains_and_scores(features, algorithm):
    train, test = model.split(features)
    numeric, categorical = model.feature_columns(features)
    fitted = model.build_pipeline(numeric, categorical, algorithm).fit(model.add_class_weights(train))
    scores = model.evaluate(fitted.transform(test))
    assert 0 <= scores["areaUnderROC"] <= 1

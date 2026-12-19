"""Spark SQL that turns the history tables into one row per applicant.

Every table is aggregated to the applicant key before joining, which keeps
the joins small and cannot duplicate applications.
"""

APPLICATION = """
SELECT SK_ID_CURR, TARGET,
       NAME_CONTRACT_TYPE, CODE_GENDER, FLAG_OWN_CAR, FLAG_OWN_REALTY, NAME_INCOME_TYPE,
       NAME_EDUCATION_TYPE, NAME_FAMILY_STATUS, NAME_HOUSING_TYPE,
       COALESCE(OCCUPATION_TYPE, 'UNKNOWN') AS OCCUPATION_TYPE,
       CNT_CHILDREN, AMT_INCOME_TOTAL, AMT_CREDIT, AMT_ANNUITY, REGION_RATING_CLIENT,
       EXT_SOURCE_1, EXT_SOURCE_2, EXT_SOURCE_3,
       AMT_CREDIT / AMT_INCOME_TOTAL AS credit_to_income,
       AMT_ANNUITY / AMT_INCOME_TOTAL AS annuity_to_income,
       -DAYS_BIRTH / 365.25 AS age_years,
       -- 365243 is the dataset's placeholder for "not employed"
       IF(DAYS_EMPLOYED = 365243, NULL, -DAYS_EMPLOYED / 365.25) AS employed_years
FROM application_train
"""

BUREAU = """
WITH monthly AS (
    SELECT SK_ID_BUREAU,
           COUNT_IF(STATUS IN ('1', '2', '3', '4', '5')) AS months_overdue
    FROM bureau_balance
    GROUP BY SK_ID_BUREAU
)
SELECT SK_ID_CURR,
       COUNT(*) AS bureau_loans,
       COUNT_IF(CREDIT_ACTIVE = 'Active') AS bureau_active_loans,
       SUM(AMT_CREDIT_SUM) AS bureau_credit_total,
       SUM(AMT_CREDIT_SUM_DEBT) AS bureau_debt_total,
       SUM(AMT_CREDIT_SUM_OVERDUE) AS bureau_overdue_total,
       MAX(CREDIT_DAY_OVERDUE) AS bureau_max_days_overdue,
       SUM(COALESCE(months_overdue, 0)) AS bureau_months_overdue
FROM bureau LEFT JOIN monthly USING (SK_ID_BUREAU)
GROUP BY SK_ID_CURR
"""

PREVIOUS = """
SELECT SK_ID_CURR,
       COUNT(*) AS previous_applications,
       AVG(IF(NAME_CONTRACT_STATUS = 'Refused', 1, 0)) AS previous_refused_share,
       AVG(AMT_CREDIT) AS previous_avg_credit,
       MAX(DAYS_DECISION) AS previous_last_decision_day
FROM previous_application
GROUP BY SK_ID_CURR
"""

# one instalment can be paid in several parts, so add the parts up first
INSTALMENTS = """
WITH instalment AS (
    SELECT SK_ID_CURR,
           MAX(AMT_INSTALMENT) AS amount_due,
           SUM(AMT_PAYMENT) AS amount_paid,
           MAX(DAYS_ENTRY_PAYMENT - DAYS_INSTALMENT) AS days_late
    FROM installments_payments
    GROUP BY SK_ID_CURR, SK_ID_PREV, NUM_INSTALMENT_VERSION, NUM_INSTALMENT_NUMBER
)
SELECT SK_ID_CURR,
       COUNT(*) AS instalments,
       AVG(IF(days_late > 0, 1, 0)) AS instalment_late_share,
       AVG(GREATEST(days_late, 0)) AS instalment_avg_days_late,
       AVG(IF(COALESCE(amount_paid, 0) < amount_due - 0.01, 1, 0)) AS instalment_underpaid_share
FROM instalment
GROUP BY SK_ID_CURR
"""

POS_CASH = """
SELECT SK_ID_CURR,
       COUNT(*) AS pos_months,
       MAX(SK_DPD) AS pos_max_days_past_due,
       AVG(IF(SK_DPD > 0, 1, 0)) AS pos_overdue_share
FROM POS_CASH_balance
GROUP BY SK_ID_CURR
"""

CREDIT_CARD = """
SELECT SK_ID_CURR,
       COUNT(*) AS card_months,
       AVG(AMT_BALANCE / NULLIF(AMT_CREDIT_LIMIT_ACTUAL, 0)) AS card_utilisation,
       MAX(SK_DPD) AS card_max_days_past_due
FROM credit_card_balance
GROUP BY SK_ID_CURR
"""

HISTORY = [BUREAU, PREVIOUS, INSTALMENTS, POS_CASH, CREDIT_CARD]

# no history means a count of zero; ratios stay null and are imputed later
COUNT_COLUMNS = [
    "bureau_loans", "bureau_active_loans", "previous_applications",
    "instalments", "pos_months", "card_months",
]


def build_features(spark):
    """Expects every source table to be registered as a temp view."""
    features = spark.sql(APPLICATION)
    for query in HISTORY:
        features = features.join(spark.sql(query), "SK_ID_CURR", "left")
    return features.fillna(0, subset=COUNT_COLUMNS)

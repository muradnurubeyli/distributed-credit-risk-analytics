import re

from .config import parquet_path, raw_path


def _schema(ids="", text="", numbers=""):
    types = {name: "INT" for name in ids.split()}
    types.update({name: "STRING" for name in text.split()})
    types.update({name: "DOUBLE" for name in numbers.split()})
    return types


def _ordered(columns, types):
    return ", ".join(f"{name} {types[name]}" for name in columns.split())


def _table(columns, ids, text=""):
    numbers = " ".join(c for c in columns.split() if c not in ids.split() + text.split())
    return _ordered(columns, _schema(ids, text, numbers))


# None means the table is wide, so Spark infers its types once during ingestion
SCHEMAS = {
    "application_train": None,
    "previous_application": None,
    "bureau": _table(
        "SK_ID_CURR SK_ID_BUREAU CREDIT_ACTIVE CREDIT_CURRENCY DAYS_CREDIT CREDIT_DAY_OVERDUE "
        "DAYS_CREDIT_ENDDATE DAYS_ENDDATE_FACT AMT_CREDIT_MAX_OVERDUE CNT_CREDIT_PROLONG "
        "AMT_CREDIT_SUM AMT_CREDIT_SUM_DEBT AMT_CREDIT_SUM_LIMIT AMT_CREDIT_SUM_OVERDUE "
        "CREDIT_TYPE DAYS_CREDIT_UPDATE AMT_ANNUITY",
        ids="SK_ID_CURR SK_ID_BUREAU",
        text="CREDIT_ACTIVE CREDIT_CURRENCY CREDIT_TYPE",
    ),
    "bureau_balance": _table(
        "SK_ID_BUREAU MONTHS_BALANCE STATUS", ids="SK_ID_BUREAU", text="STATUS"
    ),
    "installments_payments": _table(
        "SK_ID_PREV SK_ID_CURR NUM_INSTALMENT_VERSION NUM_INSTALMENT_NUMBER DAYS_INSTALMENT "
        "DAYS_ENTRY_PAYMENT AMT_INSTALMENT AMT_PAYMENT",
        ids="SK_ID_PREV SK_ID_CURR",
    ),
    "POS_CASH_balance": _table(
        "SK_ID_PREV SK_ID_CURR MONTHS_BALANCE CNT_INSTALMENT CNT_INSTALMENT_FUTURE "
        "NAME_CONTRACT_STATUS SK_DPD SK_DPD_DEF",
        ids="SK_ID_PREV SK_ID_CURR",
        text="NAME_CONTRACT_STATUS",
    ),
    "credit_card_balance": _table(
        "SK_ID_PREV SK_ID_CURR MONTHS_BALANCE AMT_BALANCE AMT_CREDIT_LIMIT_ACTUAL "
        "AMT_DRAWINGS_ATM_CURRENT AMT_DRAWINGS_CURRENT AMT_DRAWINGS_OTHER_CURRENT "
        "AMT_DRAWINGS_POS_CURRENT AMT_INST_MIN_REGULARITY AMT_PAYMENT_CURRENT "
        "AMT_PAYMENT_TOTAL_CURRENT AMT_RECEIVABLE_PRINCIPAL AMT_RECIVABLE AMT_TOTAL_RECEIVABLE "
        "CNT_DRAWINGS_ATM_CURRENT CNT_DRAWINGS_CURRENT CNT_DRAWINGS_OTHER_CURRENT "
        "CNT_DRAWINGS_POS_CURRENT CNT_INSTALMENT_MATURE_CUM NAME_CONTRACT_STATUS SK_DPD "
        "SK_DPD_DEF",
        ids="SK_ID_PREV SK_ID_CURR",
        text="NAME_CONTRACT_STATUS",
    ),
}


def read_csv(spark, table):
    # sampled copies such as bureau_10pct share the schema of their source
    schema = SCHEMAS[re.sub(r"_\d+pct$", "", table)]
    reader = spark.read.option("header", True).option("escape", '"')
    if schema is None:
        return reader.option("inferSchema", True).csv(raw_path(table))
    # enforceSchema=False makes Spark fail if the header does not match
    return reader.schema(schema).option("enforceSchema", False).csv(raw_path(table))


def read_parquet(spark, table):
    return spark.read.parquet(parquet_path(table))

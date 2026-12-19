"""Small random tables with the same column names as the real dataset."""
import csv
import os
import random
import sys

APPLICANTS = 600


def _write(folder, table, rows):
    with open(os.path.join(folder, f"{table}.csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)


def _row(columns, **values):
    return {name: values.get(name, "") for name in columns.split()}


def generate(folder, seed=7):
    rng = random.Random(seed)
    os.makedirs(folder, exist_ok=True)
    ids = range(100001, 100001 + APPLICANTS)
    pick = rng.choice

    _write(folder, "application_train", [
        {
            "SK_ID_CURR": i,
            "TARGET": int(rng.random() < 0.15),
            "NAME_CONTRACT_TYPE": pick(["Cash loans", "Revolving loans"]),
            "CODE_GENDER": pick(["F", "M"]),
            "FLAG_OWN_CAR": pick("YN"),
            "FLAG_OWN_REALTY": pick("YN"),
            "CNT_CHILDREN": rng.randint(0, 3),
            "AMT_INCOME_TOTAL": rng.randint(50, 400) * 1000,
            "AMT_CREDIT": rng.randint(100, 900) * 1000,
            "AMT_ANNUITY": rng.randint(5, 50) * 1000,
            "NAME_TYPE_SUITE": pick(["Family", "Spouse, partner", ""]),
            "NAME_INCOME_TYPE": pick(["Working", "Pensioner", "State servant"]),
            "NAME_EDUCATION_TYPE": pick(["Higher education", "Secondary"]),
            "NAME_FAMILY_STATUS": pick(["Married", "Single"]),
            "NAME_HOUSING_TYPE": pick(["House / apartment", "With parents"]),
            "OCCUPATION_TYPE": pick(["Laborers", "Managers", ""]),
            "REGION_RATING_CLIENT": rng.randint(1, 3),
            "DAYS_BIRTH": -rng.randint(7500, 25000),
            "DAYS_EMPLOYED": pick([-rng.randint(100, 9000), 365243]),
            "EXT_SOURCE_1": pick([round(rng.random(), 4), ""]),
            "EXT_SOURCE_2": round(rng.random(), 4),
            "EXT_SOURCE_3": round(rng.random(), 4),
        }
        for i in ids
    ])

    bureau = [(i, 500000 + n) for n, i in enumerate(rng.choices(ids, k=1200))]
    bureau_columns = (
        "SK_ID_CURR SK_ID_BUREAU CREDIT_ACTIVE CREDIT_CURRENCY DAYS_CREDIT CREDIT_DAY_OVERDUE "
        "DAYS_CREDIT_ENDDATE DAYS_ENDDATE_FACT AMT_CREDIT_MAX_OVERDUE CNT_CREDIT_PROLONG "
        "AMT_CREDIT_SUM AMT_CREDIT_SUM_DEBT AMT_CREDIT_SUM_LIMIT AMT_CREDIT_SUM_OVERDUE "
        "CREDIT_TYPE DAYS_CREDIT_UPDATE AMT_ANNUITY"
    )
    _write(folder, "bureau", [
        _row(bureau_columns, SK_ID_CURR=i, SK_ID_BUREAU=b, CREDIT_ACTIVE=pick(["Active", "Closed"]),
             AMT_CREDIT_SUM=rng.randint(1, 500) * 1000, AMT_CREDIT_SUM_DEBT=rng.randint(0, 100) * 1000,
             AMT_CREDIT_SUM_OVERDUE=0, CREDIT_DAY_OVERDUE=pick([0, 0, 30]))
        for i, b in bureau
    ])
    _write(folder, "bureau_balance", [
        {"SK_ID_BUREAU": b, "MONTHS_BALANCE": -m, "STATUS": pick("000C1X")}
        for _, b in bureau for m in range(3)
    ])
    _write(folder, "previous_application", [
        {
            "SK_ID_PREV": 900000 + n,
            "SK_ID_CURR": i,
            "NAME_CONTRACT_STATUS": pick(["Approved", "Approved", "Refused"]),
            "AMT_APPLICATION": rng.randint(1, 500) * 1000,
            "AMT_CREDIT": rng.randint(1, 500) * 1000,
            "DAYS_DECISION": -rng.randint(1, 2000),
        }
        for n, i in enumerate(rng.choices(ids, k=900))
    ])

    installments = []
    for n in range(5000):
        due = -rng.randint(10, 2000)
        amount = round(rng.uniform(100, 20000), 3)
        unpaid = rng.random() < 0.02
        installments.append({
            "SK_ID_PREV": 900000 + n // 10,
            "SK_ID_CURR": pick(ids),
            "NUM_INSTALMENT_VERSION": "1.0",
            "NUM_INSTALMENT_NUMBER": n % 10 + 1,
            "DAYS_INSTALMENT": float(due),
            "DAYS_ENTRY_PAYMENT": "" if unpaid else float(due + rng.randint(-20, 10)),
            "AMT_INSTALMENT": amount,
            "AMT_PAYMENT": "" if unpaid else round(amount * pick([1, 1, 1, 0.5]), 3),
        })
    _write(folder, "installments_payments", installments)

    _write(folder, "POS_CASH_balance", [
        _row("SK_ID_PREV SK_ID_CURR MONTHS_BALANCE CNT_INSTALMENT CNT_INSTALMENT_FUTURE "
             "NAME_CONTRACT_STATUS SK_DPD SK_DPD_DEF",
             SK_ID_PREV=900000 + n % 300, SK_ID_CURR=pick(ids), MONTHS_BALANCE=-(n % 24),
             NAME_CONTRACT_STATUS="Active", SK_DPD=pick([0, 0, 0, 5]), SK_DPD_DEF=0)
        for n in range(2000)
    ])
    card_columns = (
        "SK_ID_PREV SK_ID_CURR MONTHS_BALANCE AMT_BALANCE AMT_CREDIT_LIMIT_ACTUAL "
        "AMT_DRAWINGS_ATM_CURRENT AMT_DRAWINGS_CURRENT AMT_DRAWINGS_OTHER_CURRENT "
        "AMT_DRAWINGS_POS_CURRENT AMT_INST_MIN_REGULARITY AMT_PAYMENT_CURRENT "
        "AMT_PAYMENT_TOTAL_CURRENT AMT_RECEIVABLE_PRINCIPAL AMT_RECIVABLE AMT_TOTAL_RECEIVABLE "
        "CNT_DRAWINGS_ATM_CURRENT CNT_DRAWINGS_CURRENT CNT_DRAWINGS_OTHER_CURRENT "
        "CNT_DRAWINGS_POS_CURRENT CNT_INSTALMENT_MATURE_CUM NAME_CONTRACT_STATUS SK_DPD SK_DPD_DEF"
    )
    _write(folder, "credit_card_balance", [
        _row(card_columns, SK_ID_PREV=950000 + n % 100, SK_ID_CURR=pick(ids),
             MONTHS_BALANCE=-(n % 12), AMT_BALANCE=rng.randint(0, 90) * 1000,
             AMT_CREDIT_LIMIT_ACTUAL=pick([0, 90000, 180000]), NAME_CONTRACT_STATUS="Active",
             SK_DPD=0, SK_DPD_DEF=0)
        for n in range(1000)
    ])


if __name__ == "__main__":
    generate(sys.argv[1])

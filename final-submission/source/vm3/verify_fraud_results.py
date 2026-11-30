import ast
import csv
import json
import sys
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

BASE = Path.home() / "fraud-monitoring/ground_truth"

DECISIONS = (
    sys.argv[1] if len(sys.argv) > 1
    else "fraud.fraud_db.transaction_decisions"
)
ALERTS = (
    sys.argv[2] if len(sys.argv) > 2
    else "fraud.fraud_db.account_risk_alerts"
)

BOOL_FIELDS = {
    "r1_triggered", "r2_triggered", "r3_triggered",
    "r4_triggered", "r5_block_triggered"
}
NUMBER_FIELDS = {
    "amount", "r5_risk_score", "observed_count",
    "observed_amount_inr", "count_threshold",
    "amount_threshold_inr"
}
TIME_FIELDS = {"event_timestamp", "window_start", "window_end"}
ARRAY_FIELDS = {"related_alert_ids", "supporting_transaction_ids"}

# These fields are generated at runtime and should not
# match the ground-truth creation timestamp.
DYNAMIC_FIELDS = {"evaluated_at", "triggered_at"}


def normalize(field, value):
    if value is None:
        return None

    if field in ARRAY_FIELDS:
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except (ValueError, TypeError):
                try:
                    value = ast.literal_eval(value)
                except (ValueError, SyntaxError):
                    value = [value] if value.strip() else []
        if not isinstance(value, (list, tuple, set)):
            value = [value]
        return tuple(sorted(str(x).strip() for x in value if x is not None))

    if str(value).strip().lower() in ("", "none", "null"):
        return None

    if field in BOOL_FIELDS:
        return str(value).strip().lower() in ("true", "1", "yes")

    if field in NUMBER_FIELDS:
        return Decimal(str(value).strip())

    if field in TIME_FIELDS:
        if not isinstance(value, datetime):
            value = datetime.fromisoformat(
                str(value).strip().replace("Z", "+00:00")
            )
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()

    return str(value).strip()


def load_csv(filename):
    with open(BASE / filename, newline="") as f:
        return list(csv.DictReader(f))


def index_rows(rows, fields):
    index = {}
    duplicates = 0
    for row in rows:
        key = tuple(normalize(f, row.get(f)) for f in fields)
        if key in index:
            duplicates += 1
        else:
            index[key] = row
    return index, duplicates


def verify(label, expected_rows, actual_rows, keys):
    print(f"\n===== VERIFYING {label} =====", flush=True)

    expected, expected_duplicates = index_rows(expected_rows, keys)
    actual, duplicates = index_rows(actual_rows, keys)

    missing = expected.keys() - actual.keys()
    extra = actual.keys() - expected.keys()

    fields = [
        f for f in expected_rows[0].keys()
        if f not in DYNAMIC_FIELDS
    ]

    mismatches = Counter()
    examples = []

    for key in expected.keys() & actual.keys():
        for field in fields:
            a = normalize(field, actual[key].get(field))
            e = normalize(field, expected[key].get(field))
            if a != e:
                mismatches[field] += 1
                if len(examples) < 6:
                    examples.append(
                        f"{key} | {field}: expected={e}, actual={a}"
                    )

    print("Expected rows:", len(expected_rows))
    print("Actual rows:", len(actual_rows))
    print("Duplicate actual keys:", duplicates)
    print("Missing keys:", len(missing))
    print("Extra keys:", len(extra))
    print("Mismatches by column:", dict(mismatches))

    for example in examples:
        print("MISMATCH:", example)

    if missing:
        print("First missing key:", next(iter(missing)))
    if extra:
        print("First extra key:", next(iter(extra)))

    passed = (
        expected_duplicates == 0
        and duplicates == 0
        and not missing
        and not extra
        and not mismatches
    )
    print(f"{label}: {'PASS' if passed else 'FAIL'}", flush=True)
    return passed


spark = (
    SparkSession.builder
    .appName("OfficialFraudGroundTruthVerifier")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    expected_decisions = load_csv(
        "ground_truth_transaction_decisions.csv"
    )
    expected_alerts = load_csv(
        "ground_truth_account_risk_alerts.csv"
    )

    actual_decisions = [
        row.asDict(recursive=True)
        for row in spark.table(DECISIONS).collect()
    ]
    actual_alerts = [
        row.asDict(recursive=True)
        for row in spark.table(ALERTS).collect()
    ]

    decisions_pass = verify(
        "TRANSACTION DECISIONS",
        expected_decisions,
        actual_decisions,
        ["transaction_id"]
    )

    alerts_pass = verify(
        "ACCOUNT RISK ALERTS",
        expected_alerts,
        actual_alerts,
        [
            "rule_id", "source_account", "destination_account",
            "window_start", "window_end"
        ]
    )

    print("\n===== FINAL VERIFIER RESULT =====")
    if decisions_pass and alerts_pass:
        print("OVERALL: PASS")
    else:
        print("OVERALL: FAIL")

    sys.exit_code = 0 if decisions_pass and alerts_pass else 1

finally:
    spark.stop()

sys.exit(sys.exit_code)

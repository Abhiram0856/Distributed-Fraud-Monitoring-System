import json
import time
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("FraudDashboardAPI")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.catalog.fraud",
            "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.fraud.type", "hadoop")
    .config("spark.sql.catalog.fraud.warehouse",
            "hdfs://192.168.193.214:9000/fraud-monitoring/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

TABLE = "fraud.fraud_db.fraud_results"
cache = {"time": 0, "data": None}


def load_dashboard_data():
    now = time.time()

    # Refresh the dashboard data every 15 seconds.
    if cache["data"] is not None and now - cache["time"] < 15:
        return cache["data"]

    # Iceberg table is loaded using spark.table(TABLE)

    rows = [
        row.asDict(recursive=True)
        for row in spark.table(TABLE).limit(2000).collect()
    ]

    total = len(rows)
    alerts = sum(r["predicted_fraud"] == 1 for r in rows)
    normal = total - alerts

    tp = sum(
        r["predicted_fraud"] == 1 and r["is_fraud"] == 1
        for r in rows
    )
    fp = sum(
        r["predicted_fraud"] == 1 and r["is_fraud"] == 0
        for r in rows
    )
    fn = sum(
        r["predicted_fraud"] == 0 and r["is_fraud"] == 1
        for r in rows
    )

    precision = tp / (tp + fp) if tp + fp else 0
    recall = tp / (tp + fn) if tp + fn else 0
    f1 = (
        2 * precision * recall / (precision + recall)
        if precision + recall else 0
    )

    reasons = Counter()

    for row in rows:
        for reason in (row["fraud_reasons"] or "").split(","):
            reason = reason.strip()
            if reason:
                reasons[reason] += 1

    data = {
        "total_transactions": total,
        "fraud_alerts": alerts,
        "normal_transactions": normal,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1_score": round(f1, 4),
        "fraud_reasons": dict(reasons),
        "transactions": rows,
        "last_updated": datetime.now(timezone.utc).isoformat()
    }

    cache["time"] = now
    cache["data"] = data

    return data



OFFICIAL_TX = "fraud.fraud_db.official_vm1_decisions_v6"
OFFICIAL_ALERTS = "fraud.fraud_db.official_vm1_alerts_v6"
official_cache = {"time": 0, "data": None}


def load_official_dashboard_data():
    now = time.time()
    if official_cache["data"] is not None and now - official_cache["time"] < 15:
        return official_cache["data"]

    decisions = [
        r.asDict(recursive=True)
        for r in spark.table(OFFICIAL_TX).collect()
    ]
    alerts = [
        r.asDict(recursive=True)
        for r in spark.table(OFFICIAL_ALERTS).collect()
    ]

    decision_counts = Counter(r["decision"] for r in decisions)
    alert_counts = Counter(r["rule_id"] for r in alerts)

    rule_counts = {
        rule: sum(bool(r.get(rule)) for r in decisions)
        for rule in [
            "r1_triggered",
            "r2_triggered",
            "r3_triggered",
            "r4_triggered",
            "r5_block_triggered"
        ]
    }

    risk_scores = Counter(
        str(r["r5_risk_score"]) for r in decisions
    )

    data = {
        "total_transactions": len(decisions),
        "total_alerts": len(alerts),
        "decision_counts": dict(decision_counts),
        "alerts_by_rule": dict(alert_counts),
        "rule_counts": rule_counts,
        "risk_score_distribution": dict(risk_scores),
        "transactions": sorted(
            decisions,
            key=lambda r: str(r.get("event_timestamp") or ""),
            reverse=True
        )[:100],
        "alerts": alerts,
        "last_updated": datetime.now(timezone.utc).isoformat()
    }

    official_cache["data"] = data
    official_cache["time"] = now
    return data


class Handler(BaseHTTPRequestHandler):

    def do_GET(self):
        if self.path == "/health":
            response = {"status": "ok"}

        elif self.path == "/api/dashboard":
            try:
                response = load_dashboard_data()
            except Exception as exc:
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(
                    json.dumps({"error": str(exc)}).encode()
                )
                return

        elif self.path == "/api/official-dashboard":
            try:
                response = load_official_dashboard_data()
            except Exception as exc:
                self.send_response(500)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(
                    json.dumps({"error": str(exc)}).encode()
                )
                return

        else:
            self.send_response(404)
            self.end_headers()
            return

        payload = json.dumps(response, default=str).encode()

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


print("===== FRAUD DASHBOARD API STARTING =====", flush=True)

server = HTTPServer(("192.168.193.160", 8765), Handler)

print("DASHBOARD API READY ON PORT 8765", flush=True)

server.serve_forever()

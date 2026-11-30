import json
import time
from collections import Counter
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("FraudDashboardAPI")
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

        else:
            self.send_response(404)
            self.end_headers()
            return

        payload = json.dumps(response).encode()

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


print("===== FRAUD DASHBOARD API STARTING =====", flush=True)

server = HTTPServer(("192.168.193.160", 8765), Handler)

print("DASHBOARD API READY ON PORT 8765", flush=True)

server.serve_forever()

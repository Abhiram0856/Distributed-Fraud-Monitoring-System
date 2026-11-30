import csv
import json
import subprocess
import time
from pathlib import Path

FILE = Path.home() / "fraud-monitoring/exp4_beyond_watermark.csv"
BROKER = "192.168.193.49:9092"
TOPIC = "fraud-exp4-beyond-watermark"

if not FILE.is_file():
    raise SystemExit(f"ERROR: Dataset not found: {FILE}")

command = [
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", BROKER,
    "--topic", TOPIC
]

producer = subprocess.Popen(command, stdin=subprocess.PIPE, text=True)

try:
    with FILE.open(newline="") as f:
        reader = csv.DictReader(f)

        for count, row in enumerate(reader, start=1):
            if row.get("amount"):
                row["amount"] = float(row["amount"])

            if row.get("account_age_days"):
                row["account_age_days"] = int(row["account_age_days"])

            producer.stdin.write(json.dumps(row) + "\n")
            producer.stdin.flush()

            if count % 100 == 0:
                print(f"Sent {count} transactions", flush=True)

            if count == 1999:
                print("PAUSE: Waiting before sending the very late transaction", flush=True)
                time.sleep(65)
            else:
                time.sleep(0.2)

    producer.stdin.close()
    status = producer.wait()

    print(f"Producer finished. Records: {count}")
    print(f"Kafka producer exit status: {status}")

except KeyboardInterrupt:
    producer.terminate()
    print("Producer stopped.")

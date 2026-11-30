"""Small-data official Kafka R1-R5 live engine (V5).

Replaces V3's repeated Spark Kafka scans/large shuffle DAG with one collect of
new Kafka offsets per microbatch and a deterministic Python evaluation of the
complete retained event history. Appropriate only for this ~2000-event class
project, not large production volumes.

Safety: only NEW V5 Iceberg tables and NEW V5 checkpoint are created/modified.
The existing Kafka topic, replay data, official benchmark and V2/V3 Iceberg
results are not modified. Never reset the V5 checkpoint after processing.

VM2 launch with Spark 3.3.4, Kafka connector, Iceberg runtime configured as in
previous spark-submit. First run is availableNow; LIVE_FOREVER=1 subsequently
uses the SAME V5 checkpoint to evaluate newly appended Kafka events.
"""

import json
import os
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation

HDFS = "hdfs://192.168.193.214:9000/fraud-monitoring"
KAFKA = "192.168.193.49:9092"
TOPIC = "fraud-live-demo-20261118"
CHECKPOINT = HDFS + "/checkpoints/fraud-live-demo-20261118"
EVENTS = "fraud.fraud_db.fraud_live_demo_events_20261118"
DECISIONS = "fraud.fraud_db.fraud_live_demo_decisions_20261118"
ALERTS = "fraud.fraud_db.fraud_live_demo_alerts_20261118"
MONEY = Decimal("0.01")
UTC = timezone.utc


def parse_time(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Missing event_timestamp")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def spark_time(aware):
    """Timezone-aware UTC datetimes avoid VM-local timezone shifts in PySpark."""
    return aware.astimezone(UTC)


def make_alert(rule, src, dest, start, count, amount, threshold_count,
               threshold_amount, supporting_ids, evidence, related, now):
    end = start + timedelta(minutes=2)
    # Official ground-truth ID: rule + source account + UTC window start.
    aid = f"{rule}-{src}-{start.strftime('%Y%m%d%H%M%S')}"
    support = sorted(set(supporting_ids))
    trigger = max(support, key=lambda tid: (evidence[tid]["time"], tid))
    if rule == "R2":
        description = f"Account made {count} transactions in a 120s window."
    elif rule == "R3":
        description = (f"Account made {count} INR transactions totalling INR "
                       f"{amount.quantize(MONEY):.2f} in a 120s window.")
    elif rule == "R4":
        description = (f"Account sent {count} transactions to one destination "
                       "in a 120s window.")
    else:
        raise ValueError(f"Unsupported window alert rule: {rule}")
    alert = {
        "alert_id": aid, "rule_id": rule, "source_account": src,
        "destination_account": dest,
        "finding_scope": "PATTERN" if rule == "R4" else "WINDOW",
        "window_start": spark_time(start), "window_end": spark_time(end),
        "observed_count": count,
        "observed_amount_inr": amount.quantize(MONEY) if rule == "R3" else None,
        "count_threshold": threshold_count,
        "amount_threshold_inr": threshold_amount,
        "supporting_transaction_ids": support,
        "explanation": description,
        "trigger_transaction_id": trigger, "triggered_at": spark_time(now),
    }
    for tid in related:
        evidence[tid]["related_alert_ids"].add(aid)
    return alert


def evaluate(kafka_rows):
    """Score all Kafka rows, preserving one event per transaction ID.

    kafka_rows: list of dicts with fields topic, partition, offset, value (JSON).
    Returns decisions, alerts, and raw message count. No Spark work here.
    """
    txs = {}
    for rec in kafka_rows:
        value = rec["value"]
        data = json.loads(value)
        required = ["transaction_id", "event_timestamp", "source_account",
                    "destination_account", "amount", "currency"]
        if not isinstance(data, dict) or any(data.get(k) is None for k in required):
            raise ValueError(f"Invalid Kafka transaction at offset {rec.get('offset')}")
        tid = str(data["transaction_id"])
        try:
            amount = Decimal(str(data["amount"]))
        except InvalidOperation as exc:
            raise ValueError(f"Bad amount at transaction {tid}") from exc
        when = parse_time(data["event_timestamp"])
        data = {**data, "time": when, "amount_decimal": amount}
        # Matches the validated Spark row_number ordering: event_timestamp, event_id.
        order = (str(data["event_timestamp"]), str(data.get("event_id") or ""))
        if tid not in txs or order < txs[tid]["order"]:
            data["order"] = order
            txs[tid] = data

    # 2-minute windows sliding every 30 seconds: each event belongs to 4 windows.
    account = defaultdict(list)                 # (source_account, window_start) -> transaction ids
    destination = defaultdict(list)             # (source_account, window_start, dest) -> ids
    evidence = {}
    for tid, data in txs.items():
        when = data["time"]
        evidence[tid] = {"time": when, "related_alert_ids": set(),
                         "flags": set(), "data": data}
        stamp = int(when.timestamp())
        anchor = (stamp // 30) * 30
        for i in range(4):
            start = datetime.fromtimestamp(anchor - i * 30, tz=UTC)
            key = (data["source_account"], start)
            account[key].append(tid)
            destination[(data["source_account"], start,
                         data["destination_account"])].append(tid)

    dest_by_window = defaultdict(list)
    for (src, start, dest), ids in destination.items():
        dest_by_window[(src, start)].append((dest, ids))

    alerts = []
    now = datetime.now(UTC)
    for (src, start), ids in sorted(account.items(), key=lambda x: (str(x[0][0]), x[0][1])):
        inr = [tid for tid in ids if txs[tid]["currency"] == "INR"]
        inr_total = sum((txs[tid]["amount_decimal"] for tid in inr), Decimal(0))
        if len(ids) >= 5:
            for tid in ids:
                evidence[tid]["flags"].add("R2")
            alerts.append(make_alert("R2", src, None, start, len(ids), inr_total,
                                     5, None, ids, evidence, ids, now))
        if len(inr) >= 2 and inr_total > Decimal("600000"):
            for tid in inr:
                evidence[tid]["flags"].add("R3")
            alerts.append(make_alert("R3", src, None, start, len(inr), inr_total,
                                     2, Decimal("600000.00"), inr, evidence, inr, now))
        choices = [(dest, dest_ids) for dest, dest_ids in dest_by_window[(src, start)]
                   if len(dest_ids) >= 3]
        if choices:
            # Official top destination by count DESC, destination_account ASC.
            chosen_dest, chosen_ids = min(choices, key=lambda p: (-len(p[1]),
                                                                    "" if p[0] is None else str(p[0])))
            for tid in ids:  # R4 flags ALL source-account tx in qualifying window.
                evidence[tid]["flags"].add("R4")
            chosen_inr = sum((txs[tid]["amount_decimal"] for tid in chosen_ids
                              if txs[tid]["currency"] == "INR"), Decimal(0))
            alerts.append(make_alert("R4", src, chosen_dest, start,
                                     len(chosen_ids), chosen_inr, 3, None,
                                     chosen_ids, evidence, ids, now))

    decisions = []
    for tid, data in sorted(txs.items()):
        flags = evidence[tid]["flags"]
        r1 = data["currency"] == "INR" and data["amount_decimal"] >= Decimal("50000")
        score = int(r1) + sum(int(r in flags) for r in ("R2", "R3", "R4"))
        decisions.append({
            "transaction_id": tid, "r1_triggered": r1,
            "r2_triggered": "R2" in flags, "r3_triggered": "R3" in flags,
            "r4_triggered": "R4" in flags, "r5_risk_score": score,
            "r5_block_triggered": score >= 2,
            "decision": "BLOCK" if score >= 2 else "REVIEW" if score else "APPROVE",
            "source_account": data["source_account"],
            "destination_account": data["destination_account"],
            "event_timestamp": spark_time(data["time"]),
            "amount": data["amount_decimal"].quantize(MONEY),
            "currency": data["currency"],
            "related_alert_ids": sorted(evidence[tid]["related_alert_ids"]),
            "evaluated_at": spark_time(now),
        })
    return decisions, alerts, len(kafka_rows)


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                                   LongType, BooleanType, TimestampType, DecimalType, ArrayType)

    spark = (SparkSession.builder.appName("OfficialKafkaLiveFraudV5")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    events_schema = StructType([
        StructField("topic", StringType(), False),
        StructField("partition", IntegerType(), False),
        StructField("offset", LongType(), False),
        StructField("value", StringType(), False),
    ])
    decisions_schema = StructType([
        StructField("transaction_id", StringType()), StructField("r1_triggered", BooleanType()),
        StructField("r2_triggered", BooleanType()), StructField("r3_triggered", BooleanType()),
        StructField("r4_triggered", BooleanType()), StructField("r5_risk_score", IntegerType()),
        StructField("r5_block_triggered", BooleanType()), StructField("decision", StringType()),
        StructField("source_account", StringType()),
        StructField("destination_account", StringType()),
        StructField("event_timestamp", TimestampType()),
        StructField("amount", DecimalType(18, 2)), StructField("currency", StringType()),
        StructField("related_alert_ids", ArrayType(StringType())),
        StructField("evaluated_at", TimestampType()),
    ])
    alerts_schema = StructType([
        StructField("alert_id", StringType()), StructField("rule_id", StringType()),
        StructField("source_account", StringType()),
        StructField("destination_account", StringType()),
        StructField("finding_scope", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("observed_count", IntegerType()),
        StructField("observed_amount_inr", DecimalType(18, 2)),
        StructField("count_threshold", IntegerType()),
        StructField("amount_threshold_inr", DecimalType(18, 2)),
        StructField("supporting_transaction_ids", ArrayType(StringType())),
        StructField("explanation", StringType()),
        StructField("trigger_transaction_id", StringType()),
        StructField("triggered_at", TimestampType()),
    ])

    # V5 tables: no use of the original, v2, v3, or v4 output tables.
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {EVENTS} (
      topic STRING, `partition` INT, `offset` BIGINT, `value` STRING) USING iceberg""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {DECISIONS} (
      transaction_id STRING, r1_triggered BOOLEAN, r2_triggered BOOLEAN,
      r3_triggered BOOLEAN, r4_triggered BOOLEAN, r5_risk_score INT,
      r5_block_triggered BOOLEAN, decision STRING, source_account STRING,
      destination_account STRING, event_timestamp TIMESTAMP,
      amount DECIMAL(18,2), currency STRING,
      related_alert_ids ARRAY<STRING>, evaluated_at TIMESTAMP) USING iceberg""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {ALERTS} (
      alert_id STRING, rule_id STRING, source_account STRING,
      destination_account STRING, finding_scope STRING,
      window_start TIMESTAMP, window_end TIMESTAMP, observed_count INT,
      observed_amount_inr DECIMAL(18,2), count_threshold INT,
      amount_threshold_inr DECIMAL(18,2),
      supporting_transaction_ids ARRAY<STRING>, explanation STRING,
      trigger_transaction_id STRING, triggered_at TIMESTAMP) USING iceberg""")
    print("LIVE V5 TABLES READY (original tables unchanged)", flush=True)

    def publish_batch(batch, batch_id):
        # One Kafka Spark action instead of V3's many full Kafka topic rescans.
        incoming = [{"topic": r.topic, "partition": r.partition,
                     "offset": r.offset, "value": bytes(r.value).decode("utf-8")}
                    for r in batch.select("topic", "partition", "offset", "value").collect()]
        if not incoming:
            return
        print(f"===== LIVE V5 MICRO-BATCH {batch_id}: {len(incoming)} new Kafka messages =====", flush=True)
        historic = [r.asDict() for r in spark.table(EVENTS).collect()]
        offsets = {(r["topic"], r["partition"], r["offset"]): r
                   for r in historic}
        for r in incoming:
            offsets[(r["topic"], r["partition"], r["offset"])] = r
        all_rows = list(offsets.values())
        if len(all_rows) > 20000:
            raise RuntimeError("V5 reference implementation is limited to 20,000 Kafka events")
        decisions, alerts, total_messages = evaluate(all_rows)
        counts = dict(Counter(r["decision"] for r in decisions))
        by_rule = dict(Counter(r["rule_id"] for r in alerts))
        print(f"KAFKA: messages={total_messages}, unique={len(decisions)} | "
              f"DECISIONS={counts} | ALERTS={by_rule}", flush=True)
        if total_messages == 1990:
            if len(decisions) != 1990 or counts != {
                "APPROVE": 1659, "REVIEW": 231, "BLOCK": 100
            } or by_rule != {"R2": 90, "R3": 14, "R4": 25}:
                raise RuntimeError("Official 2000-message benchmark mismatch. No V5 data written")
            print("OFFICIAL KAFKA BENCHMARK: PASS", flush=True)

        # Durable event state for correct recomputation after late arrivals/restarts.
        # Each Iceberg table is atomic independently; a failed batch retries safely.
        if len(historic) == len(all_rows) and len(historic) > 0:
            print("RECOVERY: existing event snapshot reused", flush=True)
        else:
            spark.createDataFrame(all_rows, events_schema).coalesce(1).writeTo(EVENTS).overwrite(F.lit(True))

        if (len(historic) == len(all_rows) and len(historic) > 0
                and spark.table(ALERTS).count() == len(alerts)):
            print("RECOVERY: existing alerts snapshot reused", flush=True)
        else:
            spark.createDataFrame(alerts, alerts_schema).coalesce(1).writeTo(ALERTS).overwrite(F.lit(True))

        spark.createDataFrame(decisions, decisions_schema).coalesce(1).writeTo(DECISIONS).overwrite(F.lit(True))
        print(f"LIVE V5 SNAPSHOT: PASS decisions={len(decisions)}, alerts={len(alerts)}", flush=True)

    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribe", TOPIC)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 10000)
              .load().select("topic", "partition", "offset", "value"))
    # Native Spark event-time watermark and stateful deduplication.
    # The official dataset's duplicate transaction IDs share timestamps.
    parsed = (source
        .withColumn(
            "transaction_id",
            F.get_json_object(F.col("value").cast("string"),
                              "$.transaction_id")
        )
        .withColumn(
            "event_time",
            F.to_timestamp(
                F.get_json_object(F.col("value").cast("string"),
                                  "$.event_timestamp"),
                "yyyy-MM-dd'T'HH:mm:ssX"
            )
        )
        .filter(F.col("transaction_id").isNotNull()
                & F.col("event_time").isNotNull())
    )

    accepted = (parsed
        .withWatermark("event_time", "1 minute")
        .dropDuplicates(["transaction_id", "event_time"])
    )

    builder = (accepted.writeStream.foreachBatch(publish_batch)
               .option("checkpointLocation", CHECKPOINT))
    if os.environ.get("LIVE_FOREVER") == "1":
        builder = builder.trigger(processingTime="30 seconds")
        print("LIVE V5 MODE: watching new Kafka offsets", flush=True)
    else:
        builder = builder.trigger(availableNow=True)
        print("LIVE V5 PILOT: existing Kafka messages, then stop", flush=True)
    query = builder.start()
    query.awaitTermination()
    print("LIVE V5 STREAM FINISHED CLEANLY", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

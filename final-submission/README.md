# Distributed Fraud Monitoring System

## Overview
A four-VM distributed fraud monitoring system using Apache Kafka, Apache Spark Structured Streaming, Hadoop HDFS, Apache Iceberg, and Streamlit.

## Architecture
| VM | Role | Address |
|---|---|---|
| VM1 | Kafka broker and transaction producers | 192.168.193.49 |
| VM2 | Spark master, fraud detection, dashboard API | 192.168.193.160 |
| VM3 | HDFS storage and Spark worker | 192.168.193.214 |
| VM4 | Spark worker and Streamlit dashboard | 192.168.193.6 |

## Fraud Detection Rules
- R1: Transaction amount >= INR 50,000
- R2: At least 5 transactions from an account within 2 minutes
- R3: At least 2 INR transactions totaling more than INR 600,000 within 2 minutes
- R4: At least 3 transactions between the same source and destination within 2 minutes
- R5: Two or more triggered rules produce BLOCK; one produces REVIEW; otherwise APPROVE

## Verified Results
- Kafka input records: 2,000
- Unique transaction decisions: 1,990
- APPROVE: 1,659
- REVIEW: 231
- BLOCK: 100
- Account-risk alerts: 129

## Technologies
- Apache Kafka
- Apache Spark 3.3.4
- Hadoop HDFS 3.3.6
- Apache Iceberg
- Python
- Streamlit
- Pandas
- ZeroTier networking

## Project Files
- source/vm1: Kafka producer scripts
- source/vm2: Fraud detection, experiments, dashboard API
- source/vm3: Independent verification
- source/vm4: Streamlit dashboard
- datasets: Input transactions and watermark experiment datasets
- evidence: Verification logs, experiment logs, dashboard screenshot
- configuration_review.txt: IP addresses and configuration references

## Experiments
1. Spark executor failure and recovery
2. Spark master/driver failure and checkpoint recovery
3. Event arriving within the configured watermark
4. Event arriving beyond the configured watermark

Experiments 3 and 4 use separate native Spark event-time window aggregations. They are not integrated into the official fraud-decision pipeline.

## Dashboard
Backend API: http://192.168.193.160:8765/api/official-dashboard

Frontend: http://192.168.193.6:8501

The original four-VM environment, Kafka topics, HDFS warehouse,
Spark dependencies, and Iceberg connectors must be configured before
running the applications. Source files contain environment-specific
addresses and paths; see configuration_review.txt.

## Verification
Independent verification logs and experiment evidence are available
in the evidence directory.

## Native Watermark Validation (V8)

The original V6 implementation was preserved as the verified baseline.

V8 adds:
- Native Spark event-time watermark: 1 minute
- Stateful transaction deduplication
- Separate HDFS checkpoint and Iceberg tables
- R1-R5 fraud evaluation using accepted transactions

### V8 Baseline Results
- Unique transactions: 1,990
- APPROVE: 1,659
- REVIEW: 231
- BLOCK: 100
- Account-risk alerts: 129
- Iceberg snapshot: PASS

### Controlled Late-Arrival Test
Four transactions were published to a separate Kafka topic.

- First transaction: accepted
- Second transaction, 27 seconds older: accepted
- Third transaction: advanced event time to 08:05:00 UTC
- Fourth transaction, 4 minutes 50 seconds older: excluded

Spark checkpoint reached Kafka offset 4.
The application retained 3 accepted transactions.

Evidence:
- evidence/v8_watermark_retry.log
- evidence/v8_controlled_late_test.log

Source:
- source/vm2/official_vm1_v8_watermark.py
- source/vm2/official_vm1_v8_late_test.py

Note: V8 was validated in a separate test environment.
The original V6 baseline remains unchanged.

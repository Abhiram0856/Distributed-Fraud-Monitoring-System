# Distributed Fraud Monitoring System

## Project Overview

The Distributed Fraud Monitoring System is a real-time transaction monitoring platform designed to detect suspicious financial activities using distributed computing and Big Data technologies.

The system processes transaction streams using Apache Kafka and Apache Spark Structured Streaming, applies fraud detection rules, and stores processed transactions, decisions, and alerts using Apache Iceberg and HDFS.

The project demonstrates distributed processing, fault tolerance, failure recovery, event-time processing, and watermark-based handling of late-arriving transactions.

## Team Members

| Name | SRN | Assigned VM |
|---|---|---|
| Pranav | PES1UG24CS139 | VM1 |
| Abhiram | PES1UG24CS232 | VM2 |
| Vamsi | PES1UG24CS201 | VM3 |
| Jeevan | PES1UG24CS293 | VM4 |

**Institution:** PES University  
**Department:** Computer Science and Engineering  
**Course:** Big Data

## Technologies Used

- **Apache Kafka:** Real-time transaction ingestion and message streaming.
- **Apache Spark:** Distributed stream processing and fraud detection.
- **Apache Iceberg:** Storage and management of processed transaction data.
- **HDFS:** Distributed data storage.
- **Python and PySpark:** Backend implementation and data processing.
- **VMware Workstation:** Distributed virtual machine environment.
- **Ubuntu:** Operating system.

## Distributed System Architecture

The system is implemented across four virtual machines, each responsible for different components of the distributed pipeline.

### VM1 – Pranav (PES1UG24CS139)

**Kafka Producer and Broker**

- Generates and publishes transaction data.
- Manages Kafka topics and message ingestion.
- Supplies transaction streams to Spark.
- Generates controlled transaction streams for experiments.

### VM2 – Abhiram (PES1UG24CS232)

**Spark Processing and Fraud Detection**

- Coordinates distributed processing tasks.
- Implements fraud detection rules.
- Processes Kafka transaction streams using Spark Structured Streaming.
- Implements event-time watermarking and duplicate detection.
- Manages checkpoint-based recovery.
- Processes and publishes fraud decisions and alerts to Iceberg tables.

### VM3 – Vamsi (PES1UG24CS201)

**Distributed Worker and Result Verification**

- Provides distributed Spark execution resources.
- Executes assigned processing tasks.
- Verifies transaction processing and fraud detection results.
- Supports distributed failure and recovery experiments.

### VM4 – Jeevan (PES1UG24CS293)

**Distributed Worker and Monitoring Dashboard**

- Provides additional Spark execution resources.
- Implements the fraud monitoring dashboard.
- Displays processed transactions, fraud decisions and alerts.
- Supports real-time visualization of system results.

## Data Processing Pipeline

```text
VM1 - Kafka Producer and Broker
              |
              v
VM2 - Spark Processing and Fraud Detection
              |
     +--------+--------+
     |                 |
     v                 v
VM3 - Worker      VM4 - Worker
     |                 |
     +--------+--------+
              |
              v
     Apache Iceberg + HDFS
              |
              v
     Monitoring Dashboard
```

## Key Features

- Real-time transaction processing.
- Automated rule-based fraud detection.
- Distributed stream processing.
- Fraud alerts and transaction monitoring.
- Checkpoint-based failure recovery.
- Duplicate transaction handling.
- Event-time watermarking.
- Late-arriving transaction handling.
- Interactive monitoring dashboard.
- Transaction and fraud result verification.

## Experiments Conducted

### Experiment 1: Executor Failure and Recovery

Evaluates the system's ability to handle executor failures and recover distributed processing tasks.

### Experiment 2: Master and Driver Failure Recovery

Evaluates system reliability and recovery mechanisms when critical processing components fail.

### Experiment 3: Ordered Transaction Processing

Examines transaction processing using event-time windows and watermarking.

### Experiment 4: Late-Arriving Transactions

Evaluates how the system handles delayed transactions, including events arriving beyond the configured watermark.

## Repository Structure

```text
Distributed-Fraud-Monitoring-System/
├── final-submission/
│   ├── source/
│   │   ├── vm1/
│   │   ├── vm2/
│   │   ├── vm3/
│   │   └── vm4/
│   ├── evidence/
│   │   └── screenshots/
│   ├── EXPERIMENT_EVIDENCE_REPORT.md
│   └── README.md
├── Python processing scripts
├── Experiment screenshots
├── .gitignore
└── README.md
```

## Project Objectives

- Build a distributed real-time fraud monitoring system.
- Implement distributed data processing using Kafka and Spark.
- Demonstrate fault tolerance and checkpoint-based recovery.
- Handle delayed and duplicate transactions.
- Verify distributed processing results.
- Provide a dashboard for monitoring transactions and fraud alerts.

## Conclusion

This project demonstrates the practical application of Big Data technologies in financial fraud monitoring. By combining Apache Kafka, Spark Structured Streaming, Apache Iceberg and HDFS, the system demonstrates real-time processing, distributed execution, fault tolerance and reliable data management.

---

**Developed by Abhiram, Jeevan, Vamsi and Pranav.**

Department of Computer Science and Engineering  
PES University

# Distributed Fraud Monitoring System
## Experimental Results and Verification Report

### 1. Project Overview

The system uses Apache Kafka, Spark Structured Streaming,
HDFS, Apache Iceberg, and Streamlit across four virtual machines.

The experiments evaluate correctness, fault recovery,
event-time processing, and late-arriving transactions.

### 2. Baseline Verification

Input records: 2,000
Unique transactions: 1,990

APPROVE: 1,659
REVIEW: 231
BLOCK: 100
Account-risk alerts: 129

The final V6 independent verifier reported zero mismatches
for both transaction decisions and account-risk alerts.

Result: PASS

Note: An earlier baseline_verifier.log recorded mismatches.
These were resolved in subsequent verified implementations.

### 3. Experiment 1 — Executor Failure and Recovery

An executor failure interrupted distributed processing.

The recovery application resumed processing and eventually
produced 1,990 decisions and 129 alerts.

The independent verifier reported:
- Transaction decisions: PASS
- Account-risk alerts: PASS
- Overall: PASS

Evidence:
- exp1_executor.log
- exp1_executor_recovery.log
- exp1_verifier.log

Conclusion:
The system recovered and reproduced the expected results.

### 4. Experiment 2 — Master and Driver Failure

The Spark Master and Driver were interrupted during processing.

After recovery using the checkpoint, processing completed
with 1,990 decisions and 129 alerts.

The independent verifier reported:
- Transaction decisions: PASS
- Account-risk alerts: PASS
- Overall: PASS

Evidence:
- exp2_master_driver.log
- exp2_recovery.log
- exp2_verifier.log

Conclusion:
Checkpoint-based recovery preserved the final correctness
of transaction decisions and alerts.

### 5. Experiment 3 — Within-Watermark Late Arrival

Configuration:
- Event-time watermark: 1 minute
- Window duration: 2 minutes
- Sliding interval: 30 seconds

The event-time aggregation used native Spark watermarking.

The experiment encountered an execution failure, followed
by recovery and additional finalized window output.

Evidence:
- exp3_watermark.log
- exp3_recovery.log
- exp3_exp4_comparison.log

Conclusion:
The experiment generated window results that were used
to compare within-watermark and beyond-watermark behaviour.

### 6. Experiment 4 — Beyond-Watermark Late Arrival

Configuration:
- Event-time watermark: 1 minute
- Window duration: 2 minutes
- Sliding interval: 30 seconds

The initial run encountered an HDFS connectivity failure.
Recovery subsequently generated additional finalized windows.

Comparison against Experiment 3 identified the effects
of excluding the deliberately late transaction.

Evidence:
- exp4_watermark.log
- exp4_recovery.log
- exp3_exp4_comparison.log

Conclusion:
The observed window outputs differed in the expected
direction when an event arrived beyond the watermark.

### 7. V8 — Integrated Watermark Validation

V8 introduces native Spark event-time watermarking and
stateful transaction deduplication before fraud evaluation.

Baseline results:
- 1,990 decisions
- 1,659 APPROVE
- 231 REVIEW
- 100 BLOCK
- 129 alerts

Benchmark: PASS
Iceberg snapshot: PASS

Controlled lateness test:
- First transaction accepted
- Transaction 27 seconds older accepted
- Third transaction advanced event time
- Fourth transaction, 4 minutes 50 seconds older, excluded

The Kafka checkpoint reached offset 4 while three
transactions were retained in the output snapshot.

Evidence:
- v8_watermark_retry.log
- v8_controlled_late_test.log

### 8. Evidence Limitations

The original experiment logs are retained, including
failure traces and recovery output.

Independent verifier PASS results are documented for
the baseline and Experiments 1 and 2.

Experiments 3 and 4 have watermark and comparison evidence,
but not equivalent independent verifier PASS reports.

The dashboard screenshot is included.
Eight experiment-specific screenshots were subsequently captured from the original logs and included in evidence/screenshots/. These document recorded results, not live execution.

### 9. Overall Conclusion

The verified baseline and two fault-recovery experiments
matched the expected decisions and account-risk alerts.

Native Spark watermark behaviour was demonstrated using
separate window experiments and a controlled V8 test.

The original logs are retained to support reproducibility
and transparent reporting of the observed outcomes.

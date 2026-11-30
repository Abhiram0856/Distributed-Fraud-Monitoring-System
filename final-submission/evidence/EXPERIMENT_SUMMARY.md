# Distributed Fraud Monitoring — Experiment Evidence

## Baseline
- Input Kafka messages: 2,000
- Unique transactions: 1,990
- APPROVE: 1,659
- REVIEW: 231
- BLOCK: 100
- Account-risk alerts: 129
- Independent verification: PASS

## Experiment 1 — Executor Failure
- Spark executor terminated during processing.
- Recovery performed.
- Independent verifier: PASS
- Evidence: exp1_executor.log, exp1_executor_recovery.log, exp1_verifier.log

## Experiment 2 — Master and Driver Failure
- Spark Master and Driver interrupted.
- Processing resumed using the existing checkpoint.
- Independent verifier: PASS
- Evidence: exp2_master_driver.log, exp2_recovery.log, exp2_verifier.log

## Experiment 3 — Within-Watermark Late Arrival
- Native Spark watermark: 1 minute
- Window: 2 minutes, sliding every 30 seconds
- Late transaction accepted within watermark
- Evidence: exp3_watermark.log, exp3_recovery.log

## Experiment 4 — Beyond-Watermark Late Arrival
- Late transaction excluded from finalized window results.
- Comparison with Experiment 3 identified four affected windows.
- Evidence: exp4_watermark.log, exp4_recovery.log, exp3_exp4_comparison.log

## V8 Controlled Watermark Validation
- Verified baseline: 1,990 decisions and 129 alerts
- 27-second-late transaction accepted
- 4-minute-50-second-late transaction excluded
- Kafka checkpoint advanced through four messages
- Three transactions retained in the Iceberg snapshot
- Evidence: v8_watermark_retry.log, v8_controlled_late_test.log

## Screenshot Availability
- Dashboard overview screenshot included.
- Eight experiment-specific screenshots captured from existing logs are included in evidence/screenshots/.
- Original terminal logs are retained as supporting evidence.

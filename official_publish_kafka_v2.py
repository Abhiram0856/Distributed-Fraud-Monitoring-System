from pathlib import Path
from functools import reduce
from pyspark.sql import functions as F
from pyspark.sql import Window

HOME = Path.home() / 'fraud-monitoring'
setup_path = HOME / 'create_official_tables.py'
stage_path = HOME / 'official_fraud_stage3.py'

# Reuse the exact configured Iceberg catalog, namespace and tables.
setup = setup_path.read_text()
if 'spark.stop()' not in setup:
    raise RuntimeError('Could not find Spark stop call in existing Iceberg setup')
exec(compile(setup.replace('spark.stop()', '# Retain Spark session for publishing'), str(setup_path), 'exec'), globals())
spark.conf.set('spark.sql.session.timeZone', 'UTC')
spark.conf.set('spark.sql.shuffle.partitions', '2')

# Reuse the user's previously validated R1-R5 logic, but source data from HDFS.
stage = stage_path.read_text()
start = stage.index('BASE = (')
end = stage.index('results.cache()')
stage = stage[start:end]
old_input = '''raw = spark.read.option("header", True).csv(
    BASE + "/input/transactions.csv"
)'''
new_input = '''raw = spark.read.parquet(
    "hdfs://192.168.193.214:9000/fraud-monitoring/official/transactions_stream_replay_v2"
)'''
if old_input not in stage:
    raise RuntimeError('Input block in verified Stage 3 differs; original files left unchanged')
stage = stage.replace(old_input, new_input)
exec(compile(stage, str(stage_path), 'exec'), globals())

# Compare all seven output fields with official transaction ground truth.
truth = spark.read.option('header', True).csv(
    BASE + '/ground_truth/ground_truth_transaction_decisions.csv'
)
fields = ['r1_triggered', 'r2_triggered', 'r3_triggered', 'r4_triggered',
          'r5_risk_score', 'r5_block_triggered', 'decision']
truth_cols = [F.col('transaction_id')]
for field in fields:
    if field == 'decision':
        value = F.col(field)
    elif field == 'r5_risk_score':
        value = F.col(field).cast('int')
    else:
        value = F.lower(F.col(field)) == F.lit('true')
    truth_cols.append(value.alias('expected_' + field))
comp = results.join(truth.select(*truth_cols), 'transaction_id', 'full_outer')
diffs = [~F.col(field).eqNullSafe(F.col('expected_' + field)) for field in fields]
mismatches = comp.filter(reduce(lambda a, b: a | b, diffs)).count()
if mismatches:
    raise RuntimeError(f'Ground truth mismatches: {mismatches}; no Iceberg writes performed')

def alert_frame(df, rule_id, scope, count_field, amount_field,
                count_threshold, amount_threshold, ids_field):
    destination = (F.col('destination_account') if 'destination_account' in df.columns
                   else F.lit(None).cast('string'))
    return df.select(
        F.lit(rule_id).alias('rule_id'),
        F.col('source_account'),
        destination.alias('destination_account'),
        F.lit(scope).alias('finding_scope'),
        F.col('time_window.start').alias('window_start'),
        F.col('time_window.end').alias('window_end'),
        F.col(count_field).cast('int').alias('observed_count'),
        F.col(amount_field).cast('decimal(18,2)').alias('observed_amount_inr'),
        F.lit(count_threshold).cast('int').alias('count_threshold'),
        F.lit(amount_threshold).cast('decimal(18,2)').alias('amount_threshold_inr'),
        F.array_sort(F.col(ids_field)).alias('supporting_transaction_ids'),
        F.concat(F.lit(rule_id + ': observed '), F.col(count_field).cast('string'),
                 F.lit(' matching transactions in 2-minute sliding window')).alias('explanation')
    )

r4_keys = ['source_account', 'destination_account', 'time_window']
r4_evidence = (
    expanded.join(r4_windows.select(*r4_keys), r4_keys, 'inner')
    .groupBy(*r4_keys)
    .agg(F.collect_set('transaction_id').alias('support_ids'),
         F.sum(F.when(F.col('currency') == 'INR', F.col('amount'))
               .otherwise(F.lit(0))).alias('support_inr'))
)
r4_full = r4_windows.join(r4_evidence, r4_keys, 'inner')

alerts = (
    alert_frame(r2_windows, 'R2', 'ACCOUNT_WINDOW', 'tx_count', 'total_inr',
                5, None, 'transaction_ids')
    .unionByName(alert_frame(r3_windows, 'R3', 'ACCOUNT_WINDOW', 'inr_count',
                             'total_inr', 2, 600000, 'inr_transaction_ids'))
    .unionByName(alert_frame(r4_full, 'R4', 'ACCOUNT_DESTINATION_WINDOW',
                             'tx_count', 'support_inr', 3, None, 'support_ids'))
)
alerts = alerts.withColumn(
    'alert_id',
    F.concat(F.lit('ALERT-'), F.substring(F.sha2(F.concat_ws('|',
        F.col('rule_id'), F.col('source_account'),
        F.coalesce(F.col('destination_account'), F.lit('-')),
        F.date_format('window_start', 'yyyy-MM-dd HH:mm:ss.SSS'),
        F.date_format('window_end', 'yyyy-MM-dd HH:mm:ss.SSS')
    ), 256), 1, 24))
)

# For each finding, choose the chronologically latest supporting transaction.
latest_support = (
    alerts.select('alert_id', F.explode('supporting_transaction_ids').alias('transaction_id'))
    .join(tx.select('transaction_id', 'event_time'), 'transaction_id', 'inner')
    .groupBy('alert_id')
    .agg(F.max(F.struct('event_time', 'transaction_id')).alias('latest'))
)
alerts = (
    alerts.join(latest_support, 'alert_id', 'inner')
    .withColumn('trigger_transaction_id', F.col('latest.transaction_id'))
    .withColumn('triggered_at', F.current_timestamp())
    .drop('latest')
)

# R4 flags ALL transactions in the qualifying source-account window.
non_r4_members = (
    alerts.filter(F.col('rule_id').isin('R2', 'R3'))
    .select('alert_id', F.explode('supporting_transaction_ids').alias('transaction_id'))
)
r4_members = (
    expanded.select('transaction_id', 'source_account',
                    F.col('time_window.start').alias('window_start'),
                    F.col('time_window.end').alias('window_end'))
    .join(alerts.filter(F.col('rule_id') == 'R4')
          .select('source_account', 'window_start', 'window_end', 'alert_id'),
          ['source_account', 'window_start', 'window_end'], 'inner')
    .select('alert_id', 'transaction_id')
)
related = (
    non_r4_members.unionByName(r4_members).distinct()
    .groupBy('transaction_id')
    .agg(F.array_sort(F.collect_set('alert_id')).alias('related_alert_ids'))
)

out_decisions = (
    results.join(tx.select('transaction_id', 'source_account', 'destination_account',
                           'event_time', 'amount', 'currency'), 'transaction_id')
    .join(related, 'transaction_id', 'left')
    .withColumn('related_alert_ids',
                F.coalesce(F.col('related_alert_ids'),
                           F.expr('array()').cast('array<string>')))
    .withColumn('evaluated_at', F.current_timestamp())
    .withColumnRenamed('event_time', 'event_timestamp')
)

expected_decisions = {'APPROVE': 1659, 'REVIEW': 231, 'BLOCK': 100}
expected_alerts = {'R2': 90, 'R3': 14, 'R4': 25}
actual_decisions = {r['decision']: r['count'] for r in
                    out_decisions.groupBy('decision').count().collect()}
actual_alerts = {r['rule_id']: r['count'] for r in
                 alerts.groupBy('rule_id').count().collect()}
print('DECISIONS:', actual_decisions, flush=True)
print('WINDOW ALERTS:', actual_alerts, flush=True)
print('GROUND-TRUTH MISMATCHES:', mismatches, flush=True)
if actual_decisions != expected_decisions or actual_alerts != expected_alerts:
    raise RuntimeError('Rule counts differ from official reference; Iceberg unchanged')


# Create independent Kafka-derived Iceberg tables.
for original, destination in [
    ("fraud.fraud_db.transaction_decisions",
     "fraud.fraud_db.transaction_decisions_kafka_v2"),
    ("fraud.fraud_db.account_risk_alerts",
     "fraud.fraud_db.account_risk_alerts_kafka_v2"),
]:
    fields = spark.table(original).schema.fields
    columns = ", ".join(
        f"`{f.name}` {f.dataType.simpleString()}"
        for f in fields
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {destination} "
        f"({columns}) USING iceberg"
    )

# Write only if a table is empty; don't overwrite existing results on a retry.
tables = [
    ('fraud.fraud_db.account_risk_alerts_kafka_v2', alerts, 129),
    ('fraud.fraud_db.transaction_decisions_kafka_v2', out_decisions, 1990),
]
for name, df, expected_count in tables:
    existing = spark.table(name).count()
    if existing == expected_count:
        print(name, 'already contains', existing, 'records; SKIPPING', flush=True)
        continue
    if existing != 0:
        raise RuntimeError(f'{name}: {existing} existing rows; not safe to append')
    df.select(*spark.table(name).columns).writeTo(name).append()
    stored = spark.table(name).count()
    print(name, 'STORED:', stored, flush=True)
    if stored != expected_count:
        raise RuntimeError(f'{name}: expected {expected_count}, found {stored}')

print('OFFICIAL ICEBERG PUBLISH: PASS', flush=True)
spark.stop()

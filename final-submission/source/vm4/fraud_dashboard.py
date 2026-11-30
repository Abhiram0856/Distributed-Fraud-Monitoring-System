import json
import urllib.request

import pandas as pd
import streamlit as st

API_URL = "http://192.168.193.160:8765/api/official-dashboard"

st.set_page_config(
    page_title="Distributed Fraud Monitoring",
    page_icon="🛡️",
    layout="wide"
)

@st.cache_data(ttl=15)
def fetch_data():
    with urllib.request.urlopen(API_URL, timeout=120) as response:
        return json.loads(response.read().decode("utf-8"))

st.title("🛡️ Distributed Fraud Monitoring System")
st.caption("Apache Kafka • Apache Spark • Hadoop HDFS • Apache Iceberg")
st.caption("Official Fraud Monitoring Dashboard | Rules R1–R5")

if st.button("🔄 Refresh Dashboard"):
    fetch_data.clear()
    st.rerun()

try:
    data = fetch_data()
    if "error" in data:
        st.error(data["error"])
        st.stop()
except Exception as e:
    st.error("Cannot connect to the official Dashboard API on VM2.")
    st.code(str(e))
    st.stop()

st.success("Connected to official Iceberg fraud results")

# OVERVIEW
total = data.get("total_transactions", 0)
alerts = data.get("total_alerts", 0)
counts = data.get("decision_counts", {})

approve = counts.get("APPROVE", 0)
review = counts.get("REVIEW", 0)
block = counts.get("BLOCK", 0)

st.subheader("📊 Transaction Monitoring Overview")

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Total Transactions", total)
c2.metric("Approved", approve)
c3.metric("Under Review", review)
c4.metric("Blocked", block)
c5.metric("Window Alerts", alerts)

st.divider()

# DECISION ANALYTICS
st.subheader("📈 Fraud Decision Analytics")

left, right = st.columns(2)

with left:
    st.markdown("#### Transaction Decisions")
    decision_df = pd.DataFrame({
        "Decision": ["APPROVE", "REVIEW", "BLOCK"],
        "Transactions": [approve, review, block]
    }).set_index("Decision")
    st.bar_chart(decision_df)

with right:
    st.markdown("#### Risk Score Distribution")
    scores = data.get("risk_score_distribution", {})
    score_df = pd.DataFrame(
        sorted(scores.items(), key=lambda x: int(x[0])),
        columns=["Risk Score", "Transactions"]
    ).set_index("Risk Score")
    if not score_df.empty:
        st.bar_chart(score_df)

st.divider()

# RULE TRIGGERS
st.subheader("🛡️ R1–R5 Fraud Detection Rules")

rule_counts = data.get("rule_counts", {})

rule_labels = {
    "r1_triggered": "R1 — High-Amount Transaction",
    "r2_triggered": "R2 — Transaction Velocity",
    "r3_triggered": "R3 — High-Value Window",
    "r4_triggered": "R4 — Repeated Destination",
    "r5_block_triggered": "R5 — Multiple Rule Risk"
}

rule_df = pd.DataFrame([
    {"Rule": label, "Triggered Transactions": rule_counts.get(key, 0)}
    for key, label in rule_labels.items()
])

st.dataframe(rule_df, use_container_width=True, hide_index=True)
st.bar_chart(rule_df.set_index("Rule"))

st.caption(
    "Rule triggers are transaction-level counts. "
    "One transaction may trigger multiple rules."
)

st.divider()

# ACCOUNT RISK ALERTS
st.subheader("🚨 Account Risk Alerts")

alert_counts = data.get("alerts_by_rule", {})

a1, a2, a3 = st.columns(3)
a1.metric("R2 Alerts", alert_counts.get("R2", 0))
a2.metric("R3 Alerts", alert_counts.get("R3", 0))
a3.metric("R4 Alerts", alert_counts.get("R4", 0))

alert_df = pd.DataFrame(data.get("alerts", []))

if not alert_df.empty:
    selected_rule = st.selectbox(
        "Filter Account Risk Alerts",
        ["ALL", "R2", "R3", "R4"]
    )

    filtered_alerts = alert_df.copy()
    if selected_rule != "ALL":
        filtered_alerts = filtered_alerts[
            filtered_alerts["rule_id"] == selected_rule
        ]

    st.dataframe(
        filtered_alerts,
        use_container_width=True,
        hide_index=True
    )

    st.download_button(
        "📥 Download Account Risk Alerts",
        data=filtered_alerts.to_csv(index=False),
        file_name="official_account_risk_alerts.csv",
        mime="text/csv"
    )
else:
    st.info("No account-risk alerts available.")

st.divider()

# TRANSACTION HISTORY
st.subheader("📋 Recent Transaction Decisions")

transactions = pd.DataFrame(data.get("transactions", []))

if not transactions.empty:
    search = st.text_input(
        "Search transaction or account ID",
        placeholder="Enter transaction ID, source account or destination account"
    )

    decision_filter = st.selectbox(
        "Filter by Decision",
        ["ALL", "APPROVE", "REVIEW", "BLOCK"]
    )

    filtered = transactions.copy()

    if decision_filter != "ALL":
        filtered = filtered[
            filtered["decision"] == decision_filter
        ]

    if search.strip():
        q = search.strip().lower()
        searchable = [
            c for c in [
                "transaction_id",
                "source_account",
                "destination_account"
            ] if c in filtered.columns
        ]

        if searchable:
            mask = filtered[searchable].fillna("").astype(str).apply(
                lambda row: any(
                    q in value.lower() for value in row
                ),
                axis=1
            )
            filtered = filtered[mask]

    st.dataframe(
        filtered,
        use_container_width=True,
        hide_index=True
    )

    st.download_button(
        "📥 Download Displayed Transactions",
        data=filtered.to_csv(index=False),
        file_name="official_transaction_decisions.csv",
        mime="text/csv"
    )

    st.caption(
        f"Showing a searchable preview of up to {len(transactions)} "
        "recent transactions. Summary metrics cover all 1,990 records."
    )
else:
    st.warning("No transaction details available.")

st.divider()


# RUBRIC INVESTIGATION FEATURES
st.divider()
st.subheader("🔎 Filtered Monitoring and Investigation")

all_tx = pd.DataFrame(data.get("transactions", []))
all_alerts = pd.DataFrame(data.get("alerts", []))

if not all_tx.empty:
    all_tx["event_dt"] = pd.to_datetime(
        all_tx["event_timestamp"], utc=True, errors="coerce"
    )
    if not all_alerts.empty:
        all_alerts["alert_dt"] = pd.to_datetime(
            all_alerts["window_start"], utc=True, errors="coerce"
        )

    valid_dates = all_tx["event_dt"].dropna()
    if valid_dates.empty:
        st.warning("Transaction event timestamps are unavailable.")
        st.stop()

    start = valid_dates.min().date()
    end = valid_dates.max().date()

    accounts = sorted(set(
        all_tx["source_account"].dropna().astype(str)
    ) | set(
        all_alerts["source_account"].dropna().astype(str)
    )) if not all_alerts.empty else sorted(
        all_tx["source_account"].dropna().astype(str).unique()
    )

    c1, c2, c3 = st.columns(3)
    with c1:
        from_date = st.date_input("From date (UTC)", start, key="filter_from")
    with c2:
        to_date = st.date_input("To date (UTC)", end, key="filter_to")
    with c3:
        account = st.selectbox(
            "Source account", ["ALL"] + accounts, key="filter_account"
        )

    rule = st.selectbox(
        "Rule filter", ["ALL", "R1", "R2", "R3", "R4", "R5"],
        key="filter_rule"
    )

    if from_date > to_date:
        st.error("Start date must not be after end date.")
        st.stop()

    tx = all_tx[
        all_tx["event_dt"].dt.date.between(from_date, to_date)
    ].copy()

    al = all_alerts.copy()
    if not al.empty:
        al = al[al["alert_dt"].dt.date.between(from_date, to_date)]

    if account != "ALL":
        tx = tx[tx["source_account"].astype(str) == account]
        if not al.empty:
            al = al[al["source_account"].astype(str) == account]

    rule_columns = {
        "R1": "r1_triggered",
        "R2": "r2_triggered",
        "R3": "r3_triggered",
        "R4": "r4_triggered",
        "R5": "r5_block_triggered",
    }

    if rule != "ALL":
        tx = tx[tx[rule_columns[rule]] == True]
        if not al.empty:
            al = al[al["rule_id"] == rule]

    flagged = set(
        tx.loc[tx["decision"] != "APPROVE", "source_account"]
        .dropna().astype(str)
    )
    if not al.empty:
        flagged.update(al["source_account"].dropna().astype(str))

    k1, k2, k3 = st.columns(3)
    k1.metric("Filtered Transactions", len(tx))
    k2.metric("Filtered Alerts", len(al))
    k3.metric("Flagged Accounts", len(flagged))

    st.markdown("#### Transaction and Alert Volume per Minute")

    tx_volume = tx.groupby(
        tx["event_dt"].dt.floor("min")
    ).size().rename("Transactions")

    if not al.empty:
        alert_volume = al.groupby(
            al["alert_dt"].dt.floor("min")
        ).size().rename("Alerts")
    else:
        alert_volume = pd.Series(dtype="int64", name="Alerts")

    volume = pd.concat(
        [tx_volume, alert_volume], axis=1
    ).fillna(0).sort_index()

    if not volume.empty:
        st.line_chart(volume)
    else:
        st.info("No activity for the selected filters.")

    st.markdown("#### Alerts by Rule")
    if not al.empty:
        counts_by_rule = al["rule_id"].value_counts().sort_index()
        st.bar_chart(counts_by_rule)
    else:
        st.info("No window alerts for these filters.")

    st.markdown("#### Flagged Accounts")
    account_rows = []
    for acc in sorted(flagged):
        account_tx = tx[tx["source_account"].astype(str) == acc]
        account_al = al[
            al["source_account"].astype(str) == acc
        ] if not al.empty else al

        account_rows.append({
            "Source Account": acc,
            "Transactions": len(account_tx),
            "Review": int((account_tx["decision"] == "REVIEW").sum()),
            "Blocked": int((account_tx["decision"] == "BLOCK").sum()),
            "Alerts": len(account_al),
        })

    st.dataframe(
        pd.DataFrame(account_rows),
        use_container_width=True,
        hide_index=True
    )

    st.markdown("#### Filtered Alert Details")
    st.dataframe(al, use_container_width=True, hide_index=True)

    st.markdown("#### Investigate an Alert")
    if not al.empty:
        selected_id = st.selectbox(
            "Select alert",
            al["alert_id"].astype(str).tolist(),
            key="investigation_alert"
        )
        chosen = al[al["alert_id"].astype(str) == selected_id].iloc[0]

        st.write("**Rule:**", chosen["rule_id"])
        st.write("**Account:**", chosen["source_account"])
        st.write("**Explanation:**", chosen["explanation"])
        st.write("**Supporting transactions:**",
                 chosen["supporting_transaction_ids"])

        st.markdown("**Trigger Transaction**")
        trigger = all_tx[
            all_tx["transaction_id"].astype(str) ==
            str(chosen["trigger_transaction_id"])
        ]
        st.dataframe(trigger, use_container_width=True, hide_index=True)

        st.markdown("**Account's Last 20 Transactions**")
        history = all_tx[
            all_tx["source_account"].astype(str) ==
            str(chosen["source_account"])
        ].sort_values("event_dt", ascending=False).head(20)

        st.dataframe(
            history, use_container_width=True, hide_index=True
        )
    else:
        st.info("No alerts available for investigation.")

st.caption(
    "Source: Official Apache Iceberg tables on Hadoop HDFS"
)

st.caption(
    "Last API Update: " + str(data.get("last_updated", "Unknown"))
)

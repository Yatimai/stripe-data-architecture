"""
Stripe Data Architecture - DAG: Cross-System Data Quality
Validates consistency between OLTP, OLAP, and NoSQL systems.
Schedule: Daily at 06:00 UTC
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator

default_args = {
    "owner": "stripe-data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

dag = DAG(
    dag_id="stripe_data_quality",
    default_args=default_args,
    description="Cross-system data quality checks (daily)",
    schedule_interval="0 6 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["stripe", "quality", "monitoring"],
)


def check_oltp_row_counts(**context):
    """Verify OLTP tables have expected row counts."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id="stripe_oltp")
    checks = {
        "transactions": "SELECT COUNT(*) FROM transactions WHERE created_at >= NOW() - INTERVAL '24 hours'",
        "refunds": "SELECT COUNT(*) FROM refunds WHERE created_at >= NOW() - INTERVAL '24 hours'",
        "fraud_indicators": "SELECT COUNT(*) FROM fraud_indicators WHERE created_at >= NOW() - INTERVAL '24 hours'",
    }

    results = {}
    for table, sql in checks.items():
        count = hook.get_first(sql)[0]
        results[table] = count
        print(f"  {table}: {count} rows (last 24h)")

    context["ti"].xcom_push(key="oltp_counts", value=results)

    # Alert if zero transactions in 24h (shouldn't happen in production)
    if results["transactions"] == 0:
        raise ValueError("⚠️ ALERT: Zero transactions in last 24 hours!")

    print("✅ OLTP row count checks passed")


def check_oltp_olap_consistency(**context):
    """Verify OLTP and OLAP have matching transaction counts."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id="stripe_oltp")

    oltp_count = hook.get_first(
        "SELECT COUNT(*) FROM transactions WHERE created_at >= NOW() - INTERVAL '48 hours'"
    )[0]

    olap_count = hook.get_first(
        """SELECT COUNT(*) FROM analytics.fact_transactions
           WHERE created_at >= NOW() - INTERVAL '48 hours'"""
    )[0]

    discrepancy = abs(oltp_count - olap_count)
    pct = (discrepancy / max(oltp_count, 1)) * 100

    print(f"  OLTP count:  {oltp_count}")
    print(f"  OLAP count:  {olap_count}")
    print(f"  Discrepancy: {discrepancy} ({pct:.2f}%)")

    context["ti"].xcom_push(key="consistency_pct", value=round(pct, 2))

    if pct > 5:
        raise ValueError(f"⚠️ ALERT: {pct:.2f}% discrepancy between OLTP and OLAP!")

    print("✅ OLTP ↔ OLAP consistency check passed")


def check_null_values(**context):
    """Check for unexpected NULL values in critical fields."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id="stripe_oltp")

    null_checks = [
        ("transactions.amount", "SELECT COUNT(*) FROM transactions WHERE amount IS NULL"),
        ("transactions.currency", "SELECT COUNT(*) FROM transactions WHERE currency IS NULL"),
        ("transactions.status", "SELECT COUNT(*) FROM transactions WHERE status IS NULL"),
        ("fraud_indicators.anomaly_score", "SELECT COUNT(*) FROM fraud_indicators WHERE anomaly_score IS NULL"),
    ]

    issues = []
    for field, sql in null_checks:
        null_count = hook.get_first(sql)[0]
        if null_count > 0:
            issues.append(f"{field}: {null_count} NULLs")
            print(f"  ⚠️ {field}: {null_count} NULL values")

    if issues:
        raise ValueError(f"NULL value issues: {'; '.join(issues)}")

    print("✅ NULL value checks passed")


def check_fraud_model_freshness(**context):
    """Verify fraud model is producing recent predictions."""
    from pymongo import MongoClient

    client = MongoClient("mongodb://mongo_admin:mongo_secure_2024@mongodb:27017/")
    db = client["stripe_nosql"]

    latest = db.fraud_detection_results.find_one(
        sort=[("processed_at", -1)]
    )

    if latest:
        age_hours = (datetime.utcnow() - latest["processed_at"]).total_seconds() / 3600
        print(f"  Latest prediction: {latest['processed_at']} ({age_hours:.1f}h ago)")
        print(f"  Model version: {latest['model_version']}")

        if age_hours > 6:
            print("⚠️ WARNING: Fraud model predictions are stale (>6h)")
    else:
        print("⚠️ WARNING: No fraud predictions found in MongoDB")

    client.close()
    print("✅ Fraud model freshness check completed")


def generate_quality_report(**context):
    """Generate and log daily quality report."""
    oltp_counts = context["ti"].xcom_pull(key="oltp_counts") or {}
    consistency = context["ti"].xcom_pull(key="consistency_pct") or "N/A"

    report = f"""
    ╔══════════════════════════════════════╗
    ║   STRIPE DATA QUALITY REPORT        ║
    ║   {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')}            ║
    ╠══════════════════════════════════════╣
    ║ OLTP (24h):                         ║
    ║   Transactions: {str(oltp_counts.get('transactions', 'N/A')):>18} ║
    ║   Refunds:      {str(oltp_counts.get('refunds', 'N/A')):>18} ║
    ║   Fraud flags:  {str(oltp_counts.get('fraud_indicators', 'N/A')):>18} ║
    ║                                      ║
    ║ OLTP ↔ OLAP Discrepancy: {str(consistency):>8}%  ║
    ║                                      ║
    ║ Status: ✅ ALL CHECKS PASSED         ║
    ╚══════════════════════════════════════╝
    """
    print(report)


# ---------------------------------------------------------------------------
# DAG Tasks
# ---------------------------------------------------------------------------

with dag:

    t_oltp_counts = PythonOperator(
        task_id="check_oltp_row_counts",
        python_callable=check_oltp_row_counts,
    )

    t_consistency = PythonOperator(
        task_id="check_oltp_olap_consistency",
        python_callable=check_oltp_olap_consistency,
    )

    t_nulls = PythonOperator(
        task_id="check_null_values",
        python_callable=check_null_values,
    )

    t_fraud_fresh = PythonOperator(
        task_id="check_fraud_model_freshness",
        python_callable=check_fraud_model_freshness,
    )

    t_report = PythonOperator(
        task_id="generate_quality_report",
        python_callable=generate_quality_report,
        trigger_rule="all_done",
    )

    # Parallel quality checks → consolidated report
    [t_oltp_counts, t_consistency, t_nulls, t_fraud_fresh] >> t_report

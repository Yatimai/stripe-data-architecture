"""
Stripe Data Architecture - DAG: OLTP → OLAP ETL Pipeline
Extracts data from PostgreSQL OLTP, transforms, and loads into OLAP star schema.
Schedule: Every hour
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

# ---------------------------------------------------------------------------
# DAG Configuration
# ---------------------------------------------------------------------------

default_args = {
    "owner": "stripe-data-team",
    "depends_on_past": False,
    "email": ["data-alerts@stripe.internal"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

dag = DAG(
    dag_id="stripe_oltp_to_olap",
    default_args=default_args,
    description="ETL: PostgreSQL OLTP → OLAP Star Schema (hourly)",
    schedule_interval="@hourly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["stripe", "etl", "olap"],
    max_active_runs=1,
)


# ---------------------------------------------------------------------------
# Task Functions
# ---------------------------------------------------------------------------

def extract_new_transactions(**context):
    """Extract transactions created since last successful run."""
    hook = PostgresHook(postgres_conn_id="stripe_oltp")
    execution_date = context["execution_date"]
    start_time = execution_date - timedelta(hours=1)

    sql = """
        SELECT t.transaction_id, t.merchant_id, t.customer_id,
               t.payment_method_id, t.amount, t.currency, t.amount_usd,
               t.status, t.device_type, t.ip_address, t.created_at,
               c.country_code AS customer_country,
               pm.type AS payment_type, pm.provider AS payment_provider,
               fi.anomaly_score, fi.is_flagged,
               r.amount AS refund_amount
        FROM transactions t
        JOIN customers c ON t.customer_id = c.customer_id
        JOIN payment_methods pm ON t.payment_method_id = pm.payment_method_id
        LEFT JOIN fraud_indicators fi ON t.transaction_id = fi.transaction_id
             AND t.created_at = fi.transaction_date
        LEFT JOIN refunds r ON t.transaction_id = r.transaction_id
             AND t.created_at = r.transaction_date
        WHERE t.created_at >= %s AND t.created_at < %s
    """

    records = hook.get_records(sql, parameters=[start_time, execution_date])
    context["ti"].xcom_push(key="extracted_count", value=len(records))
    context["ti"].xcom_push(key="extracted_data", value=records)
    print(f"✅ Extracted {len(records)} transactions from OLTP")


def transform_to_star_schema(**context):
    """Transform extracted data into star schema format."""
    records = context["ti"].xcom_pull(key="extracted_data")
    if not records:
        print("⚠️ No new records to transform")
        return

    transformed = []
    for row in records:
        txn_id, merchant_id, customer_id, pm_id, amount, currency, \
            amount_usd, status, device_type, ip_address, created_at, \
            customer_country, payment_type, payment_provider, \
            anomaly_score, is_flagged, refund_amount = row

        date_key = int(created_at.strftime("%Y%m%d"))
        fee_amount = float(amount) * 0.029 + 0.30  # Stripe fee model
        net_amount = float(amount_usd or 0) - (refund_amount or 0) - fee_amount

        transformed.append({
            "transaction_key": txn_id,
            "date_key": date_key,
            "amount": amount,
            "amount_usd": amount_usd,
            "refund_amount": refund_amount or 0,
            "fee_amount": round(fee_amount, 2),
            "net_amount": round(net_amount, 2),
            "fraud_score": anomaly_score or 0,
            "status": status,
            "device_type": device_type,
            "is_successful": status == "successful",
            "is_refunded": status == "refunded",
            "is_flagged_fraud": is_flagged or False,
            "created_at": created_at.isoformat(),
        })

    context["ti"].xcom_push(key="transformed_data", value=transformed)
    print(f"✅ Transformed {len(transformed)} records for OLAP")


def load_to_olap(**context):
    """Load transformed data into OLAP fact table."""
    data = context["ti"].xcom_pull(key="transformed_data")
    if not data:
        print("⚠️ No data to load into OLAP")
        return

    hook = PostgresHook(postgres_conn_id="stripe_oltp")
    conn = hook.get_conn()
    cursor = conn.cursor()

    insert_sql = """
        INSERT INTO analytics.fact_transactions (
            transaction_key, date_key, merchant_key, customer_key,
            method_key, transaction_amount, amount_usd, refund_amount,
            fee_amount, net_amount, fraud_score, status, device_type,
            is_successful, is_refunded, is_flagged_fraud, created_at
        )
        SELECT
            %(transaction_key)s, %(date_key)s,
            COALESCE((SELECT merchant_key FROM analytics.dim_merchant WHERE merchant_id = %(transaction_key)s AND is_current LIMIT 1), 1),
            COALESCE((SELECT customer_key FROM analytics.dim_customer WHERE customer_id = %(transaction_key)s AND is_current LIMIT 1), 1),
            1,
            %(amount)s, %(amount_usd)s, %(refund_amount)s,
            %(fee_amount)s, %(net_amount)s, %(fraud_score)s,
            %(status)s, %(device_type)s,
            %(is_successful)s, %(is_refunded)s, %(is_flagged_fraud)s,
            %(created_at)s
        ON CONFLICT (transaction_key) DO UPDATE SET
            status = EXCLUDED.status,
            refund_amount = EXCLUDED.refund_amount,
            is_refunded = EXCLUDED.is_refunded,
            is_flagged_fraud = EXCLUDED.is_flagged_fraud,
            loaded_at = NOW()
    """

    for record in data:
        cursor.execute(insert_sql, record)

    conn.commit()
    cursor.close()
    print(f"✅ Loaded {len(data)} records into OLAP fact_transactions")


def refresh_materialized_views(**context):
    """Refresh OLAP materialized views after data load."""
    hook = PostgresHook(postgres_conn_id="stripe_oltp")
    conn = hook.get_conn()
    cursor = conn.cursor()

    views = [
        "analytics.mv_daily_revenue",
        "analytics.mv_monthly_merchant_kpi",
        "analytics.mv_fraud_summary",
    ]

    for view in views:
        cursor.execute(f"REFRESH MATERIALIZED VIEW CONCURRENTLY {view}")
        print(f"✅ Refreshed {view}")

    conn.commit()
    cursor.close()


def log_pipeline_metrics(**context):
    """Log pipeline execution metrics for monitoring."""
    extracted = context["ti"].xcom_pull(key="extracted_count") or 0
    execution_date = context["execution_date"]
    print(f"📊 Pipeline Metrics:")
    print(f"   Execution: {execution_date}")
    print(f"   Records extracted: {extracted}")
    print(f"   Status: SUCCESS")


# ---------------------------------------------------------------------------
# DAG Tasks
# ---------------------------------------------------------------------------

with dag:

    t_extract = PythonOperator(
        task_id="extract_new_transactions",
        python_callable=extract_new_transactions,
    )

    t_transform = PythonOperator(
        task_id="transform_to_star_schema",
        python_callable=transform_to_star_schema,
    )

    t_load = PythonOperator(
        task_id="load_to_olap",
        python_callable=load_to_olap,
    )

    t_refresh = PythonOperator(
        task_id="refresh_materialized_views",
        python_callable=refresh_materialized_views,
    )

    t_metrics = PythonOperator(
        task_id="log_pipeline_metrics",
        python_callable=log_pipeline_metrics,
    )

    # Pipeline flow
    t_extract >> t_transform >> t_load >> t_refresh >> t_metrics

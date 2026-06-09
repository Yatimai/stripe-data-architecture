"""
Stripe Data Architecture - DAG: OLTP → MongoDB Sync
Syncs customer and merchant reference data to MongoDB for ML feature enrichment.
Schedule: Daily at 02:00 UTC
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "stripe-data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="stripe_oltp_to_mongodb",
    default_args=default_args,
    description="Sync reference data from OLTP to MongoDB (daily)",
    schedule_interval="0 2 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["stripe", "mongodb", "sync"],
)


def sync_customer_profiles(**context):
    """Sync customer data from PostgreSQL to MongoDB for ML feature store."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from pymongo import MongoClient

    hook = PostgresHook(postgres_conn_id="stripe_oltp")
    mongo = MongoClient("mongodb://mongo_admin:mongo_secure_2024@mongodb:27017/")
    db = mongo["stripe_nosql"]

    sql = """
        SELECT c.customer_id, c.name, c.email, c.country_code,
               co.country_name, co.region,
               COUNT(t.transaction_id) AS total_txns,
               COALESCE(SUM(t.amount_usd), 0) AS lifetime_value,
               MIN(t.created_at) AS first_txn,
               MAX(t.created_at) AS last_txn
        FROM customers c
        LEFT JOIN countries co ON c.country_code = co.country_code
        LEFT JOIN transactions t ON c.customer_id = t.customer_id
            AND t.status = 'successful'
        WHERE c.is_active = TRUE AND c.deleted_at IS NULL
        GROUP BY c.customer_id, c.name, c.email, c.country_code,
                 co.country_name, co.region
    """

    records = hook.get_records(sql)
    synced = 0

    for row in records:
        cust_id, name, email, country_code, country_name, region, \
            total_txns, ltv, first_txn, last_txn = row

        # Determine segment based on lifetime value
        if ltv >= 10000:
            segment = "vip"
        elif ltv >= 1000:
            segment = "regular"
        elif total_txns > 0:
            segment = "new"
        else:
            segment = "prospect"

        profile = {
            "customer_id": str(cust_id),
            "name": name,
            "country": country_name,
            "region": region,
            "segment": segment,
            "lifetime_value": float(ltv),
            "total_transactions": total_txns,
            "first_transaction": first_txn.isoformat() if first_txn else None,
            "last_transaction": last_txn.isoformat() if last_txn else None,
            "synced_at": datetime.utcnow(),
        }

        db.customer_profiles.update_one(
            {"customer_id": str(cust_id)},
            {"$set": profile},
            upsert=True,
        )
        synced += 1

    mongo.close()
    print(f"✅ Synced {synced} customer profiles to MongoDB")


def sync_merchant_risk_profiles(**context):
    """Sync merchant risk data for fraud model features."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from pymongo import MongoClient

    hook = PostgresHook(postgres_conn_id="stripe_oltp")
    mongo = MongoClient("mongodb://mongo_admin:mongo_secure_2024@mongodb:27017/")
    db = mongo["stripe_nosql"]

    sql = """
        SELECT m.merchant_id, m.business_name, m.industry, m.risk_level,
               m.mcc_code, co.country_name,
               COUNT(t.transaction_id) AS total_txns,
               COALESCE(AVG(fi.anomaly_score), 0) AS avg_fraud_score,
               COUNT(fi.indicator_id) FILTER (WHERE fi.is_flagged) AS fraud_flags
        FROM merchants m
        LEFT JOIN countries co ON m.country_code = co.country_code
        LEFT JOIN transactions t ON m.merchant_id = t.merchant_id
        LEFT JOIN fraud_indicators fi ON t.transaction_id = fi.transaction_id
            AND t.created_at = fi.transaction_date
        WHERE m.is_active = TRUE
        GROUP BY m.merchant_id, m.business_name, m.industry, m.risk_level,
                 m.mcc_code, co.country_name
    """

    records = hook.get_records(sql)
    synced = 0

    for row in records:
        merch_id, name, industry, risk, mcc, country, \
            total_txns, avg_fraud, fraud_flags = row

        profile = {
            "merchant_id": str(merch_id),
            "business_name": name,
            "industry": industry,
            "risk_level": risk,
            "mcc_code": mcc,
            "country": country,
            "total_transactions": total_txns,
            "avg_fraud_score": float(avg_fraud),
            "fraud_flags": fraud_flags,
            "synced_at": datetime.utcnow(),
        }

        db.merchant_risk_profiles.update_one(
            {"merchant_id": str(merch_id)},
            {"$set": profile},
            upsert=True,
        )
        synced += 1

    mongo.close()
    print(f"✅ Synced {synced} merchant risk profiles to MongoDB")


with dag:

    t_customers = PythonOperator(
        task_id="sync_customer_profiles",
        python_callable=sync_customer_profiles,
    )

    t_merchants = PythonOperator(
        task_id="sync_merchant_risk_profiles",
        python_callable=sync_merchant_risk_profiles,
    )

    # Parallel sync
    [t_customers, t_merchants]

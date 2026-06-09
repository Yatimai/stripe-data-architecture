"""
Stripe Data Architecture - Kafka Consumer
Consumes CDC events from Debezium and writes to MongoDB + triggers fraud scoring.
"""

import json
import os
import signal
import sys
from datetime import datetime, timezone

from kafka import KafkaConsumer
from pymongo import MongoClient

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "stripe-mongo-consumer")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo_admin:mongo_secure_2024@localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "stripe_nosql")

TOPICS = [
    "stripe.transactions",
    "stripe.refunds",
    "stripe.fraud_indicators",
]

# ---------------------------------------------------------------------------
# MongoDB Client
# ---------------------------------------------------------------------------

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]

# Graceful shutdown
running = True


def signal_handler(sig, frame):
    global running
    print("\n🛑 Shutting down consumer...")
    running = False


signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


# ---------------------------------------------------------------------------
# Event Processors
# ---------------------------------------------------------------------------

def process_transaction_event(event: dict) -> None:
    """Process a transaction CDC event and trigger fraud scoring."""
    op = event.get("__op", "c")  # c=create, u=update, d=delete
    txn_id = event.get("transaction_id")

    if op == "d":
        print(f"  🗑️ Transaction deleted: {txn_id}")
        return

    # Store transaction metadata for ML feature engineering
    session_data = {
        "transaction_id": txn_id,
        "merchant_id": event.get("merchant_id"),
        "customer_id": event.get("customer_id"),
        "amount": event.get("amount"),
        "currency": event.get("currency"),
        "status": event.get("status"),
        "device_type": event.get("device_type"),
        "ip_address": event.get("ip_address"),
        "cdc_operation": op,
        "cdc_timestamp": datetime.now(timezone.utc),
    }

    # Upsert into MongoDB for ML feature store
    db.transaction_events.update_one(
        {"transaction_id": txn_id},
        {"$set": session_data},
        upsert=True,
    )

    # Trigger fraud scoring for new transactions
    if op == "c" and event.get("status") in ("pending", "processing"):
        trigger_fraud_scoring(event)

    print(f"  ✅ Transaction {op}: {txn_id} ({event.get('status')})")


def process_refund_event(event: dict) -> None:
    """Process a refund CDC event."""
    op = event.get("__op", "c")
    refund_id = event.get("refund_id")
    txn_id = event.get("transaction_id")

    print(f"  💰 Refund {op}: {refund_id} for txn {txn_id}")

    # Update fraud detection results if refund is due to fraud
    if event.get("reason") == "fraudulent":
        db.fraud_detection_results.update_one(
            {"transaction_id": txn_id},
            {"$set": {"confirmed_fraud": True, "updated_at": datetime.now(timezone.utc)}},
        )
        print(f"  🚨 Fraud confirmed for transaction {txn_id}")


def process_fraud_event(event: dict) -> None:
    """Process fraud indicator CDC events."""
    op = event.get("__op", "c")
    txn_id = event.get("transaction_id")
    score = event.get("anomaly_score", 0)
    flagged = event.get("is_flagged", False)

    if flagged:
        print(f"  🚨 FRAUD FLAGGED: txn {txn_id} (score: {score})")
    else:
        print(f"  ℹ️ Fraud indicator {op}: txn {txn_id} (score: {score})")


def trigger_fraud_scoring(event: dict) -> None:
    """Queue transaction for real-time fraud scoring via ML model."""
    scoring_request = {
        "transaction_id": event.get("transaction_id"),
        "amount": event.get("amount"),
        "currency": event.get("currency"),
        "merchant_id": event.get("merchant_id"),
        "customer_id": event.get("customer_id"),
        "device_type": event.get("device_type"),
        "ip_address": event.get("ip_address"),
        "requested_at": datetime.now(timezone.utc),
        "status": "pending",
    }

    db.fraud_scoring_queue.insert_one(scoring_request)
    print(f"  🤖 Fraud scoring queued for {event.get('transaction_id')}")


# ---------------------------------------------------------------------------
# Topic Router
# ---------------------------------------------------------------------------

TOPIC_HANDLERS = {
    "stripe.transactions": process_transaction_event,
    "stripe.refunds": process_refund_event,
    "stripe.fraud_indicators": process_fraud_event,
}


# ---------------------------------------------------------------------------
# Main Consumer Loop
# ---------------------------------------------------------------------------

def main():
    print(f"🚀 Starting Kafka consumer...")
    print(f"   Bootstrap: {KAFKA_BOOTSTRAP}")
    print(f"   Group ID:  {KAFKA_GROUP_ID}")
    print(f"   Topics:    {TOPICS}")
    print(f"   MongoDB:   {MONGO_DB}")
    print()

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        key_deserializer=lambda m: json.loads(m.decode("utf-8")) if m else None,
        max_poll_records=100,
        session_timeout_ms=30000,
    )

    print("📡 Consumer started. Listening for events...")
    message_count = 0

    try:
        while running:
            records = consumer.poll(timeout_ms=1000)

            for topic_partition, messages in records.items():
                topic = topic_partition.topic

                for message in messages:
                    handler = TOPIC_HANDLERS.get(topic)
                    if handler:
                        try:
                            handler(message.value)
                            message_count += 1
                        except Exception as e:
                            print(f"  ❌ Error processing {topic} message: {e}")
                            # Write to DLQ collection
                            db.dead_letter_queue.insert_one({
                                "topic": topic,
                                "value": str(message.value),
                                "error": str(e),
                                "timestamp": datetime.now(timezone.utc),
                            })

            if message_count > 0 and message_count % 100 == 0:
                print(f"📊 Processed {message_count} messages total")

    except Exception as e:
        print(f"❌ Consumer error: {e}")
    finally:
        consumer.close()
        mongo_client.close()
        print(f"\n✅ Consumer shut down. Total messages processed: {message_count}")


if __name__ == "__main__":
    main()

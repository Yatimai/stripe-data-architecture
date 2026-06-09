"""
Stripe Data Architecture - Fraud Scoring API
Real-time ML inference endpoint for transaction fraud detection.
Serves predictions and stores results in MongoDB.
"""

import os
import time
from datetime import datetime, timezone
from typing import Optional

import numpy as np
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from pymongo import MongoClient

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo_admin:mongo_secure_2024@localhost:27017/")
MONGO_DB = os.getenv("MONGO_DB", "stripe_nosql")
MODEL_VERSION = os.getenv("MODEL_VERSION", "v2.4.1")

app = FastAPI(
    title="Stripe Fraud Detection API",
    description="Real-time fraud scoring for payment transactions",
    version="1.0.0",
)

# MongoDB connection
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB]


# ---------------------------------------------------------------------------
# Request / Response Models
# ---------------------------------------------------------------------------

class TransactionInput(BaseModel):
    """Input features for fraud prediction."""
    transaction_id: str
    amount: float = Field(gt=0)
    currency: str = Field(min_length=3, max_length=3)
    merchant_id: str
    customer_id: str
    device_type: Optional[str] = None
    ip_address: Optional[str] = None
    payment_type: Optional[str] = None


class FraudPrediction(BaseModel):
    """Fraud prediction result."""
    transaction_id: str
    is_fraud: bool
    confidence: float
    risk_level: str
    model_version: str
    latency_ms: int
    features: dict


class HealthResponse(BaseModel):
    status: str
    model_version: str
    uptime_seconds: float


# ---------------------------------------------------------------------------
# Feature Engineering
# ---------------------------------------------------------------------------

START_TIME = time.time()


def extract_features(txn: TransactionInput) -> dict:
    """
    Extract ML features from transaction data.
    In production, this would query the feature store (MongoDB) for
    historical patterns. Here we use a simplified version.
    """
    # Query historical data for this customer
    customer_history = list(db.transaction_events.find(
        {"customer_id": txn.customer_id},
        sort=[("cdc_timestamp", -1)],
        limit=50,
    ))

    # Velocity features
    velocity_1h = sum(
        1 for h in customer_history
        if h.get("cdc_timestamp") and
        (datetime.now(timezone.utc) - h["cdc_timestamp"]).total_seconds() < 3600
    )
    velocity_24h = len(customer_history)

    # Amount features
    amounts = [h.get("amount", 0) for h in customer_history if h.get("amount")]
    if amounts:
        mean_amount = np.mean(amounts)
        std_amount = np.std(amounts) if len(amounts) > 1 else mean_amount * 0.5
        amount_zscore = (txn.amount - mean_amount) / max(std_amount, 0.01)
    else:
        amount_zscore = 0.0

    # Device features
    known_devices = set(h.get("device_type") for h in customer_history)
    is_new_device = txn.device_type not in known_devices if txn.device_type else False

    return {
        "amount_zscore": round(float(amount_zscore), 4),
        "velocity_1h": velocity_1h,
        "velocity_24h": velocity_24h,
        "is_new_device": is_new_device,
        "device_type": txn.device_type,
        "transaction_amount": txn.amount,
        "currency": txn.currency,
    }


# ---------------------------------------------------------------------------
# Fraud Model (Simplified rule-based + scoring)
# ---------------------------------------------------------------------------

def predict_fraud(features: dict) -> tuple[bool, float, str]:
    """
    Simplified fraud scoring model.
    In production: XGBoost/LightGBM model loaded from MLflow registry.

    Returns: (is_fraud, confidence, risk_level)
    """
    score = 0.0

    # Amount anomaly
    zscore = abs(features.get("amount_zscore", 0))
    if zscore > 4:
        score += 0.35
    elif zscore > 3:
        score += 0.25
    elif zscore > 2:
        score += 0.15

    # Velocity spike
    v1h = features.get("velocity_1h", 0)
    if v1h >= 5:
        score += 0.30
    elif v1h >= 3:
        score += 0.15

    # New device
    if features.get("is_new_device"):
        score += 0.10

    # High amount
    amount = features.get("transaction_amount", 0)
    if amount > 10000:
        score += 0.20
    elif amount > 5000:
        score += 0.10

    # Clamp to [0, 1]
    confidence = min(max(score, 0.0), 1.0)

    # Risk level thresholds
    if confidence >= 0.8:
        risk_level = "critical"
    elif confidence >= 0.6:
        risk_level = "high"
    elif confidence >= 0.3:
        risk_level = "medium"
    else:
        risk_level = "low"

    is_fraud = confidence >= 0.6

    return is_fraud, round(confidence, 4), risk_level


# ---------------------------------------------------------------------------
# API Endpoints
# ---------------------------------------------------------------------------

@app.get("/health", response_model=HealthResponse)
def health_check():
    """Health check endpoint for monitoring."""
    return HealthResponse(
        status="healthy",
        model_version=MODEL_VERSION,
        uptime_seconds=round(time.time() - START_TIME, 2),
    )


@app.post("/predict", response_model=FraudPrediction)
def predict(txn: TransactionInput):
    """
    Score a transaction for fraud risk.
    Latency target: < 50ms
    """
    start = time.time()

    # Feature extraction
    features = extract_features(txn)

    # Model inference
    is_fraud, confidence, risk_level = predict_fraud(features)

    latency_ms = int((time.time() - start) * 1000)

    # Build result
    result = FraudPrediction(
        transaction_id=txn.transaction_id,
        is_fraud=is_fraud,
        confidence=confidence,
        risk_level=risk_level,
        model_version=MODEL_VERSION,
        latency_ms=latency_ms,
        features=features,
    )

    # Store in MongoDB (async in production)
    db.fraud_detection_results.update_one(
        {"transaction_id": txn.transaction_id},
        {
            "$set": {
                "transaction_id": txn.transaction_id,
                "model_version": MODEL_VERSION,
                "features": features,
                "prediction": {
                    "is_fraud": is_fraud,
                    "confidence": confidence,
                    "risk_level": risk_level,
                },
                "processed_at": datetime.now(timezone.utc),
                "latency_ms": latency_ms,
            }
        },
        upsert=True,
    )

    return result


@app.get("/stats")
def model_stats():
    """Return fraud model performance statistics."""
    total = db.fraud_detection_results.count_documents({})
    fraud_count = db.fraud_detection_results.count_documents(
        {"prediction.is_fraud": True}
    )
    avg_latency = list(db.fraud_detection_results.aggregate([
        {"$group": {"_id": None, "avg_latency": {"$avg": "$latency_ms"}}}
    ]))

    return {
        "total_predictions": total,
        "fraud_detected": fraud_count,
        "fraud_rate_pct": round((fraud_count / max(total, 1)) * 100, 2),
        "avg_latency_ms": round(avg_latency[0]["avg_latency"], 1) if avg_latency else 0,
        "model_version": MODEL_VERSION,
    }


# ---------------------------------------------------------------------------
# Startup
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

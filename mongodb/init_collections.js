// =============================================================================
// Stripe NoSQL - MongoDB Collections & Indexes
// Database: stripe_nosql
// =============================================================================

db = db.getSiblingDB("stripe_nosql");

// =============================================================================
// Collection: user_sessions - Clickstream & session data (EMBEDDED pattern)
// =============================================================================

db.createCollection("user_sessions", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["session_id", "customer_id", "started_at"],
      properties: {
        session_id:       { bsonType: "string" },
        customer_id:      { bsonType: "string", description: "Reference to OLTP customers" },
        device: {
          bsonType: "object",
          properties: {
            type:    { enum: ["desktop", "mobile", "tablet"] },
            os:      { bsonType: "string" },
            browser: { bsonType: "string" }
          }
        },
        events: {
          bsonType: "array",
          items: {
            bsonType: "object",
            required: ["type", "timestamp"],
            properties: {
              type:      { enum: ["page_view", "click", "scroll", "form_input", "error"] },
              page:      { bsonType: "string" },
              element:   { bsonType: "string" },
              timestamp: { bsonType: "date" }
            }
          }
        },
        geo: {
          bsonType: "object",
          properties: {
            country: { bsonType: "string" },
            city:    { bsonType: "string" },
            ip:      { bsonType: "string" }
          }
        },
        started_at:        { bsonType: "date" },
        ended_at:          { bsonType: "date" },
        duration_seconds:  { bsonType: "int" }
      }
    }
  }
});

// Indexes
db.user_sessions.createIndex({ customer_id: 1, started_at: -1 });
db.user_sessions.createIndex({ "device.type": 1, started_at: -1 });
db.user_sessions.createIndex({ "geo.country": 1 });
db.user_sessions.createIndex({ session_id: 1 }, { unique: true });

// =============================================================================
// Collection: fraud_detection_results - ML model outputs (EMBEDDED features)
// =============================================================================

db.createCollection("fraud_detection_results", {
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["transaction_id", "model_version", "prediction", "processed_at"],
      properties: {
        transaction_id: { bsonType: "string", description: "Reference to OLTP transactions" },
        model_version:  { bsonType: "string" },
        features: {
          bsonType: "object",
          properties: {
            amount_zscore:       { bsonType: "double" },
            velocity_1h:         { bsonType: "int" },
            velocity_24h:        { bsonType: "int" },
            geo_distance_km:     { bsonType: "double" },
            device_fingerprint:  { bsonType: "string" },
            is_new_device:       { bsonType: "bool" },
            merchant_risk_score: { bsonType: "double" }
          }
        },
        prediction: {
          bsonType: "object",
          required: ["is_fraud", "confidence"],
          properties: {
            is_fraud:   { bsonType: "bool" },
            confidence: { bsonType: "double" },
            risk_level: { enum: ["low", "medium", "high", "critical"] }
          }
        },
        processed_at: { bsonType: "date" },
        latency_ms:   { bsonType: "int" }
      }
    }
  }
});

// Indexes
db.fraud_detection_results.createIndex({ transaction_id: 1 }, { unique: true });
db.fraud_detection_results.createIndex({ "prediction.is_fraud": 1, "prediction.confidence": -1 });
db.fraud_detection_results.createIndex({ "features.device_fingerprint": 1 });
db.fraud_detection_results.createIndex({ model_version: 1, processed_at: -1 });
db.fraud_detection_results.createIndex({ processed_at: -1 });

// =============================================================================
// Collection: customer_feedback - Reviews & surveys (TEXT search)
// =============================================================================

db.createCollection("customer_feedback");

db.customer_feedback.createIndex({ customer_id: 1, created_at: -1 });
db.customer_feedback.createIndex({ merchant_id: 1, rating: 1 });
db.customer_feedback.createIndex({ sentiment_score: 1 });
db.customer_feedback.createIndex({ topics: 1 });
// Full-text search on feedback text
db.customer_feedback.createIndex({ text: "text", topics: "text" });

// =============================================================================
// Collection: system_logs - Infrastructure logs (TTL expiration)
// =============================================================================

db.createCollection("system_logs", {
  capped: false
});

db.system_logs.createIndex({ service: 1, timestamp: -1 });
db.system_logs.createIndex({ level: 1, timestamp: -1 });
// TTL: auto-delete logs after 30 days
db.system_logs.createIndex({ timestamp: 1 }, { expireAfterSeconds: 2592000 });

// =============================================================================
// Sample Data
// =============================================================================

db.user_sessions.insertMany([
  {
    session_id: "sess_001",
    customer_id: "a1000000-0000-0000-0000-000000000001",
    device: { type: "desktop", os: "macOS", browser: "Chrome" },
    events: [
      { type: "page_view", page: "/dashboard", timestamp: new Date("2025-03-01T10:00:00Z") },
      { type: "click", element: "payment_button", timestamp: new Date("2025-03-01T10:02:30Z") },
      { type: "page_view", page: "/checkout", timestamp: new Date("2025-03-01T10:02:35Z") },
      { type: "form_input", element: "card_form", timestamp: new Date("2025-03-01T10:03:00Z") },
      { type: "click", element: "confirm_payment", timestamp: new Date("2025-03-01T10:03:45Z") }
    ],
    geo: { country: "FR", city: "Paris", ip: "86.75.30.100" },
    started_at: new Date("2025-03-01T10:00:00Z"),
    ended_at: new Date("2025-03-01T10:05:00Z"),
    duration_seconds: NumberInt(300)
  },
  {
    session_id: "sess_002",
    customer_id: "a1000000-0000-0000-0000-000000000002",
    device: { type: "mobile", os: "iOS", browser: "Safari" },
    events: [
      { type: "page_view", page: "/products", timestamp: new Date("2025-03-01T14:00:00Z") },
      { type: "click", element: "add_to_cart", timestamp: new Date("2025-03-01T14:05:00Z") },
      { type: "error", page: "/checkout", timestamp: new Date("2025-03-01T14:06:00Z") }
    ],
    geo: { country: "US", city: "New York", ip: "72.14.207.99" },
    started_at: new Date("2025-03-01T14:00:00Z"),
    ended_at: new Date("2025-03-01T14:06:30Z"),
    duration_seconds: NumberInt(390)
  }
]);

db.fraud_detection_results.insertMany([
  {
    transaction_id: "d4000000-0000-0000-0000-000000000004",
    model_version: "v2.4.1",
    features: {
      amount_zscore: 3.2,
      velocity_1h: NumberInt(1),
      velocity_24h: NumberInt(2),
      geo_distance_km: 0,
      device_fingerprint: "fp_desktop_ch_01",
      is_new_device: false,
      merchant_risk_score: 0.8
    },
    prediction: { is_fraud: false, confidence: 0.72, risk_level: "high" },
    processed_at: new Date("2025-02-10T08:00:01Z"),
    latency_ms: NumberInt(23)
  },
  {
    transaction_id: "d4000000-0000-0000-0000-000000000009",
    model_version: "v2.4.1",
    features: {
      amount_zscore: 5.1,
      velocity_1h: NumberInt(3),
      velocity_24h: NumberInt(8),
      geo_distance_km: 450,
      device_fingerprint: "fp_api_unknown_01",
      is_new_device: true,
      merchant_risk_score: 0.8
    },
    prediction: { is_fraud: true, confidence: 0.94, risk_level: "critical" },
    processed_at: new Date("2025-03-20T03:15:01Z"),
    latency_ms: NumberInt(18)
  }
]);

db.customer_feedback.insertMany([
  {
    customer_id: "a1000000-0000-0000-0000-000000000001",
    merchant_id: "b2000000-0000-0000-0000-000000000001",
    channel: "in_app_survey",
    rating: 5,
    text: "Excellent payment experience. Fast and secure checkout process.",
    sentiment_score: 0.92,
    topics: ["speed", "security", "checkout"],
    created_at: new Date("2025-03-02T10:00:00Z")
  },
  {
    customer_id: "a1000000-0000-0000-0000-000000000002",
    merchant_id: "b2000000-0000-0000-0000-000000000003",
    channel: "email_survey",
    rating: 2,
    text: "Payment failed twice before going through. Very frustrating experience.",
    sentiment_score: 0.15,
    topics: ["reliability", "payment_failure"],
    created_at: new Date("2025-03-05T16:30:00Z")
  }
]);

db.system_logs.insertMany([
  {
    level: "ERROR",
    service: "payment-gateway",
    message: "Timeout connecting to card network",
    metadata: { endpoint: "/v1/charges", latency_ms: 5023, card_network: "visa" },
    stack_trace: "TimeoutError: Connection to visa-api.stripe.internal timed out after 5000ms",
    timestamp: new Date("2025-03-01T03:14:00Z")
  },
  {
    level: "WARN",
    service: "fraud-engine",
    message: "Model inference latency above threshold",
    metadata: { model_version: "v2.4.1", latency_ms: 120, threshold_ms: 50 },
    timestamp: new Date("2025-03-01T12:30:00Z")
  },
  {
    level: "INFO",
    service: "cdc-consumer",
    message: "Kafka consumer lag recovered",
    metadata: { topic: "stripe.public.transactions", lag: 0, partition: 0 },
    timestamp: new Date("2025-03-01T15:00:00Z")
  }
]);

print("✅ MongoDB collections and indexes initialized successfully.");

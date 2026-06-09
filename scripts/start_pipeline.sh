#!/bin/bash
# =============================================================================
# Stripe Data Architecture - Full Pipeline Startup
# =============================================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
COMPOSE_FILE="$PROJECT_DIR/docker/docker-compose.yml"

# Load environment variables from .env if present (falls back to demo defaults)
if [ -f "$PROJECT_DIR/.env" ]; then
    set -a
    . "$PROJECT_DIR/.env"
    set +a
fi
export POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-stripe_secure_2024}"

echo "🏗️  Stripe Data Architecture - Starting Pipeline"
echo "=================================================="

# ---------------------------------------------------------------------------
# 1. Start infrastructure
# ---------------------------------------------------------------------------
echo ""
echo "📦 Step 1/5: Starting Docker services..."
docker-compose -f "$COMPOSE_FILE" up -d

echo "⏳ Waiting for services to be healthy..."
sleep 15

# Wait for PostgreSQL
until docker exec stripe_postgres pg_isready -U stripe_admin > /dev/null 2>&1; do
    echo "   Waiting for PostgreSQL..."
    sleep 3
done
echo "   ✅ PostgreSQL ready"

# Wait for Kafka
until docker exec stripe_kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; do
    echo "   Waiting for Kafka..."
    sleep 5
done
echo "   ✅ Kafka ready"

# Wait for Debezium
until curl -s http://localhost:8083/ > /dev/null 2>&1; do
    echo "   Waiting for Debezium Connect..."
    sleep 5
done
echo "   ✅ Debezium Connect ready"

# ---------------------------------------------------------------------------
# 2. Register Debezium CDC connector
# ---------------------------------------------------------------------------
echo ""
echo "🔄 Step 2/5: Registering Debezium CDC connector..."

CONNECTOR_STATUS=$(curl -s -o /dev/null -w "%{http_code}" \
    http://localhost:8083/connectors/stripe-postgres-connector)

if [ "$CONNECTOR_STATUS" == "200" ]; then
    echo "   Connector already exists, updating..."
    envsubst < "$PROJECT_DIR/debezium/connector_postgres.json" | curl -s -X PUT \
        -H "Content-Type: application/json" \
        -d @- \
        http://localhost:8083/connectors/stripe-postgres-connector/config > /dev/null
else
    echo "   Creating new connector..."
    envsubst < "$PROJECT_DIR/debezium/connector_postgres.json" | curl -s -X POST \
        -H "Content-Type: application/json" \
        -d @- \
        http://localhost:8083/connectors/ > /dev/null
fi

sleep 5
echo "   ✅ CDC connector registered"

# ---------------------------------------------------------------------------
# 3. Verify Kafka topics
# ---------------------------------------------------------------------------
echo ""
echo "📡 Step 3/5: Verifying Kafka topics..."
sleep 10

TOPICS=$(docker exec stripe_kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | grep stripe || echo "")
if [ -n "$TOPICS" ]; then
    echo "   Topics found:"
    echo "$TOPICS" | while read -r topic; do echo "     - $topic"; done
else
    echo "   ⚠️  No stripe topics yet (will be created on first CDC event)"
fi

# ---------------------------------------------------------------------------
# 4. Create OLAP schema
# ---------------------------------------------------------------------------
echo ""
echo "📊 Step 4/5: Creating OLAP analytics schema..."

docker exec stripe_postgres psql -U stripe_admin -d stripe_oltp \
    -f /docker-entrypoint-initdb.d/01_schema.sql > /dev/null 2>&1 || true

# Load OLAP schema
docker cp "$PROJECT_DIR/sql/04_olap_schema.sql" stripe_postgres:/tmp/olap.sql
docker exec stripe_postgres psql -U stripe_admin -d stripe_oltp \
    -f /tmp/olap.sql > /dev/null 2>&1 || true
echo "   ✅ OLAP schema created"

# ---------------------------------------------------------------------------
# 5. Summary
# ---------------------------------------------------------------------------
echo ""
echo "=================================================="
echo "🎉 Pipeline started successfully!"
echo "=================================================="
echo ""
echo "📋 Service URLs:"
echo "   PostgreSQL:  localhost:5432  (stripe_admin/stripe_secure_2024)"
echo "   MongoDB:     localhost:27017 (mongo_admin/mongo_secure_2024)"
echo "   Kafka UI:    http://localhost:8080"
echo "   Airflow:     http://localhost:8081 (airflow/airflow)"
echo "   Debezium:    http://localhost:8083"
echo ""
echo "📡 CDC Status:"
curl -s http://localhost:8083/connectors/stripe-postgres-connector/status 2>/dev/null | python3 -m json.tool 2>/dev/null || echo "   Connector initializing..."
echo ""
echo "🔍 Useful commands:"
echo "   docker-compose -f docker/docker-compose.yml logs -f        # Follow all logs"
echo "   docker-compose -f docker/docker-compose.yml ps              # Service status"
echo "   python scripts/kafka_consumer.py                            # Start consumer"
echo "   uvicorn scripts.fraud_scoring_api:app --port 8000           # Start fraud API"

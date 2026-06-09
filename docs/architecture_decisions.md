# Architecture Decision Records (ADR)

## ADR-001: PostgreSQL for OLTP

**Status:** Accepted  
**Date:** 2025-01-15

**Context:** Stripe needs a highly reliable transactional database supporting ACID properties, partitioning, and logical replication for CDC.

**Decision:** PostgreSQL 16 with:
- Table partitioning (RANGE by month on transactions)
- Logical replication for Debezium CDC
- pg_stat_statements for query monitoring
- UUID primary keys for distributed compatibility

**Consequences:**
- (+) Mature, battle-tested RDBMS with excellent ACID support
- (+) Native logical replication eliminates need for trigger-based CDC
- (+) Rich extension ecosystem (pgcrypto, pg_stat_statements)
- (-) Requires careful partition management for growing data

---

## ADR-002: MongoDB for NoSQL / Feature Store

**Status:** Accepted  
**Date:** 2025-01-15

**Context:** Need flexible schema storage for session data, ML features, logs, and customer feedback with varying structures.

**Decision:** MongoDB 7 with:
- Document embedding for co-accessed data (sessions + events)
- Referencing for cross-system identifiers (customer_id, transaction_id)
- TTL indexes for automatic log expiration
- Text indexes for feedback search
- Hashed sharding for horizontal scalability

**Consequences:**
- (+) Flexible schema supports diverse data types
- (+) Built-in aggregation pipeline for analytics
- (+) TTL indexes simplify data lifecycle management
- (-) Eventually consistent by default (acceptable for analytics/ML use cases)

---

## ADR-003: Apache Kafka + Debezium for Real-Time CDC

**Status:** Accepted  
**Date:** 2025-01-20

**Context:** Need real-time data synchronization between OLTP, OLAP, and NoSQL systems with sub-second latency for fraud detection.

**Decision:** Debezium PostgreSQL connector → Kafka topics → Multiple consumers

**Consequences:**
- (+) Zero-impact on OLTP performance (reads WAL, not queries)
- (+) Guaranteed message ordering per partition
- (+) Replay capability for recovery scenarios
- (-) Additional infrastructure complexity (Kafka cluster management)

---

## ADR-004: Star Schema for OLAP

**Status:** Accepted  
**Date:** 2025-01-20

**Context:** Need efficient analytical queries supporting multi-dimensional analysis, time-series, and large aggregations.

**Decision:** Star schema with:
- Central fact table (fact_transactions)
- 6 dimension tables (date, merchant, customer, payment_method, location, currency)
- Materialized views for common pre-aggregations
- SCD Type 2 for slowly changing dimensions

**Consequences:**
- (+) Optimized for analytical queries (fewer joins than snowflake)
- (+) Materialized views eliminate repeated computation
- (+) SCD Type 2 preserves historical accuracy
- (-) Data redundancy in denormalized dimensions (acceptable tradeoff)

---

## ADR-005: Apache Airflow for Orchestration

**Status:** Accepted  
**Date:** 2025-01-25

**Context:** Need workflow orchestration for batch ETL, materialized view refreshes, and data quality checks.

**Decision:** Apache Airflow 2.8 with:
- DAG for OLTP → OLAP ETL (hourly)
- DAG for cross-system data quality checks (daily)
- PostgreSQL backend for metadata

**Consequences:**
- (+) Industry standard for data pipeline orchestration
- (+) Rich monitoring and alerting capabilities
- (+) DAGs as code enables version control
- (-) Resource-intensive for scheduler + webserver

---

## ADR-006: Security Framework

**Status:** Accepted  
**Date:** 2025-02-01

**Context:** Financial data requires PCI-DSS compliance, GDPR support, and defense-in-depth security.

**Decision:**
- AES-256 encryption at rest (all databases)
- TLS 1.3 for all inter-service communication
- RBAC with 4 roles: data_reader, data_writer, admin, auditor
- PAN tokenization (never store raw card numbers)
- Audit triggers on all sensitive tables
- Soft-delete pattern for GDPR right-to-erasure

**Consequences:**
- (+) Comprehensive security posture meeting regulatory requirements
- (+) Audit trail enables forensic investigation
- (-) Performance overhead from encryption and audit logging (minimal with modern hardware)

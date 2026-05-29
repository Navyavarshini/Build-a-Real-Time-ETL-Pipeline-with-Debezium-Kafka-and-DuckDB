# Build a Real-Time ETL Pipeline with Debezium, Kafka, and DuckDB

## Overview

This project implements an enterprise-grade Change Data Capture (CDC) ETL pipeline using PostgreSQL, Debezium, Apache Kafka, Python, DuckDB, FastAPI, React, Docker, and Docker Compose.

The pipeline captures row-level database changes from PostgreSQL in real time, streams them through Kafka using Debezium, applies business transformations in Python, and loads the transformed data into a DuckDB analytical warehouse.

The solution demonstrates modern streaming data engineering practices including:

- Change Data Capture (CDC)
- Event-driven architecture
- Real-time data transformation
- Incremental warehouse loading
- Soft delete handling
- PII masking
- Currency normalization
- Data quality quarantine
- SLA monitoring
- API-based observability
- Frontend monitoring dashboard
- Containerized deployment

---

# Architecture

```
PostgreSQL
     │
     ▼
 PostgreSQL WAL
     │
     ▼
 Debezium Connector
     │
     ▼
 Apache Kafka
     │
     ▼
 Python Consumer
     │
     ├── Transformations
     │     ├── PII Hashing
     │     ├── Currency Conversion
     │     ├── Late Event Detection
     │     └── SLA Monitoring
     │
     ▼
 DuckDB Warehouse
     │
     ├── analytics_transactions
     ├── quarantined_events
     └── sla_violations
     │
     ▼
 FastAPI Monitoring API
     │
     ▼
 React Monitoring Dashboard
```

---

# Technology Stack

## Source Systems

- PostgreSQL 14

## CDC Layer

- Debezium PostgreSQL Connector
- Kafka Connect

## Streaming Layer

- Apache Kafka
- Zookeeper

## Processing Layer

- Python 3.11
- Confluent Kafka Client

## Warehouse

- DuckDB

## Monitoring API

- FastAPI
- Uvicorn

## Frontend

- React

## Deployment

- Docker
- Docker Compose

---

# Project Structure

```
cdc-etl-project/
│
├── docker-compose.yml
├── .env.example
├── README.md
│
├── postgres/
│   └── init.sql
│
├── python-consumer/
│   ├── Dockerfile
│   ├── app.py
│   └── register_connector.py
│
├── react-ui/
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       └── App.js
│
├── scripts/
│   ├── seed_data.py
│   └── change_simulator.py
│
├── data/
│   └── warehouse.duckdb
```

---

# Docker Implementation

The entire platform is orchestrated using a single Docker Compose file.

## Services

### postgres

Responsibilities:

- Source transactional database
- Logical replication enabled
- WAL configured for Debezium CDC
- Hosts transactions table

Features:

- Healthcheck configured
- Persistent storage enabled

---

### zookeeper

Responsibilities:

- Kafka coordination service

Features:

- Required dependency for Kafka

---

### kafka

Responsibilities:

- Event streaming platform
- Stores CDC events

Features:

- Internal and external listeners configured
- Receives CDC messages from Debezium

---

### debezium-connect

Responsibilities:

- Reads PostgreSQL WAL
- Publishes CDC events to Kafka

Features:

- PostgreSQL connector auto-registration
- Healthcheck configured

---

### python-consumer

Responsibilities:

- Kafka consumer
- Stream processor
- DuckDB writer
- Monitoring API server

Features:

- Manual offset commits
- FastAPI endpoints
- Healthcheck configured

---

### react-ui

Responsibilities:

- Monitoring dashboard

Features:

- Freshness indicator
- Pipeline monitoring

---

# PostgreSQL Source Schema

## transactions

| Column | Type |
|----------|----------|
| transaction_id | UUID PRIMARY KEY |
| customer_id | UUID |
| customer_email | VARCHAR(255) |
| amount | NUMERIC(10,2) |
| currency | VARCHAR(3) |
| transaction_date | TIMESTAMP WITH TIME ZONE |
| updated_at | TIMESTAMP WITH TIME ZONE |

---

# Debezium CDC

Debezium monitors PostgreSQL WAL records and emits CDC events.

Captured operations:

- INSERT
- UPDATE
- DELETE

Topic:

```
pg-server-1.public.transactions
```

Example CDC event:

```json
{
  "payload": {
    "op": "c",
    "after": {
      "transaction_id": "...",
      "amount": 100
    }
  }
}
```

---

# DuckDB Warehouse Design

## analytics_transactions

Stores transformed business records.

Additional warehouse fields:

- customer_email_hash
- amount_usd
- deleted_at

---

## quarantined_events

Stores invalid or late-arriving events.

Columns include:

- transaction_id
- raw_payload
- quarantined_at

---

## sla_violations

Stores SLA breach records.

Columns include:

- transaction_id
- lag_seconds
- created_at

---

# Transformation Logic

## 1. PII Masking

Source:

```
customer_email
```

Target:

```
customer_email_hash
```

Implementation:

```python
hashlib.sha256(email.encode()).hexdigest()
```

This ensures customer emails are never stored in plaintext inside the warehouse.

---

## 2. Currency Normalization

Static conversion rates:

```python
{
    "USD": 1.0,
    "EUR": 1.10,
    "GBP": 1.25
}
```

Examples:

| Currency | Amount | USD |
|-----------|----------|----------|
| USD | 100 | 100 |
| EUR | 100 | 110 |
| GBP | 200 | 250 |

---

## 3. Upsert Processing

For CREATE and UPDATE events:

```sql
INSERT ...
ON CONFLICT(transaction_id)
DO UPDATE ...
```

Benefits:

- No duplicate rows
- Latest state always maintained

---

## 4. Soft Deletes

DELETE events are not physically removed.

Instead:

```sql
UPDATE analytics_transactions
SET deleted_at = CURRENT_TIMESTAMP
```

Benefits:

- Historical auditability
- Preserves record lifecycle

---

## 5. Late Event Quarantine

Rule:

```text
NOW() - event_timestamp > 1 hour
```

Action:

- Skip warehouse insertion
- Store event in quarantined_events

Benefits:

- Protects analytical data quality

---

## 6. SLA Monitoring

Rule:

```text
Pipeline Lag > 300 seconds
```

Action:

- Insert violation into sla_violations

Benefits:

- Detects processing delays

---

# Monitoring API

## Health Endpoint

```http
GET /health
```

---

## Pipeline Status

```http
GET /api/status
```

Example:

```json
{
  "pipeline_lag_seconds": 12.5,
  "status": "HEALTHY",
  "last_processed_at": "2026-05-27T05:51:09Z"
}
```

---

## Quarantined Events

```http
GET /api/quarantine
```

Returns recent quarantined records.

---

## SLA Violations

```http
GET /api/violations
```

Returns recent SLA breaches.

---

## Record Lookup

```http
GET /api/record/{transaction_id}
```

Returns warehouse record details.

---

# React Monitoring Dashboard

The dashboard displays pipeline health information in real time.

Features:

- Freshness Indicator
- Pipeline Lag Display
- Last Processed Timestamp

Freshness rules:

| Lag | Status |
|--------|--------|
| < 300 seconds | Fresh |
| >= 300 seconds | Stale |

The dashboard exposes:

```html
data-testid="freshness-indicator"
```

for automated verification.

---
# Data Generation Utilities

## Initial Dataset Seeding

A Faker-based seed script was implemented to generate an initial dataset of 100,000 transaction records.

File:

```text
scripts/seed_data.py




# Testing Performed

## CDC Event Validation

Verified:

- INSERT events
- UPDATE events
- DELETE events

---

## Upsert Validation

Verified:

- Existing records updated
- No duplicate rows created

---

## Soft Delete Validation

Verified:

- deleted_at populated
- Row remains in warehouse

---

## PII Hashing Validation

Verified:

- customer_email not stored
- SHA256 hash stored instead

---

## Currency Conversion Validation

Verified:

- EUR → USD
- GBP → USD

---

## Quarantine Validation

Verified:

- Events older than one hour routed to quarantined_events

---

## SLA Violation Validation

Verified:

- Delayed processing generates violation records

---

## Monitoring API Validation

Verified:

- /api/status
- /api/quarantine
- /api/violations
- /api/record/{id}

---

## React Dashboard Validation

Verified:

- Freshness indicator
- API integration
- Status rendering

---

# Challenges Encountered

## 1. DuckDB File Locking

Issue:

```
Could not set lock on warehouse.duckdb
```

Cause:

- Multiple processes attempting write access

Resolution:

- Accessed warehouse through application APIs rather than direct concurrent connections.

---

## 2. Kafka Consumer Offset Handling

Issue:

Potential duplicate processing after restarts.

Resolution:

Implemented:

```python
enable.auto.commit = False
consumer.commit(msg)
```

after successful processing.

---

## 3. Debezium Startup Dependencies

Issue:

Connector initialization before Kafka/PostgreSQL readiness.

Resolution:

Added:

- Docker healthchecks
- Service dependencies

---

## 4. Poison Messages

Issue:

Malformed Kafka messages could crash processing.

Resolution:

Implemented exception handling and quarantine routing.

---

### Delivery Semantics Analysis

The implemented pipeline provides:

## At-Least-Once Delivery

Reason:

Kafka offsets are committed only after successful processing and DuckDB writes.

Current Flow:

```
Read Event
    ↓
Transform
    ↓
Write To DuckDB
    ↓
Commit Kafka Offset
```

If the service crashes after the DuckDB write but before offset commit:

- Kafka re-delivers the message
- Message may be processed again

Therefore:

- Messages are never lost
- Duplicate processing is possible

This matches the definition of At-Least-Once delivery.

---

## At-Most-Once

Not implemented.

Would require:

```
Commit Offset
    ↓
Process Event
```

Risk:

Messages could be lost after commit.

---

## Exactly-Once

Not implemented.

Would require:

- Transactional Kafka consumers
- Transactional warehouse writes
- Atomic offset and database commits

This is significantly more complex and beyond the scope of this project.

---

# How To Run

Build and start all services:

```bash
docker compose up -d --build
```

Verify:

```bash
docker compose ps
```

Open dashboard:

```text
http://localhost:3000
```

Open API:

```text
http://localhost:8000/docs
```

Check connector:

```bash
curl http://localhost:8083/connectors/transactions-connector/status
```

---

# Conclusion

This project demonstrates a complete real-time CDC data platform using PostgreSQL, Debezium, Kafka, Python, DuckDB, FastAPI, React, Docker, and Docker Compose.

The solution captures database changes in real time, applies business transformations, enforces data quality controls, monitors SLA compliance, and exposes operational visibility through APIs and a monitoring dashboard.

The architecture follows modern event-driven data engineering principles and provides a strong foundation for scalable analytical data platforms.
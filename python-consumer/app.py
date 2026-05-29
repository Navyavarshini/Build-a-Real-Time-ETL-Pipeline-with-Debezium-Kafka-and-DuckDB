import os
import json
import time
import hashlib
import threading
from datetime import datetime, timezone

import duckdb
from confluent_kafka import Consumer
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware



DUCKDB_PATH = os.getenv("DUCKDB_PATH", "/app/data/warehouse.duckdb")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "pg-server-1.public.transactions")

LATE_THRESHOLD = int(os.getenv("LATE_EVENT_THRESHOLD_SECONDS", "3600"))
SLA_THRESHOLD = int(os.getenv("SLA_THRESHOLD_SECONDS", "300"))

app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
db_lock = threading.Lock()
db_conn = duckdb.connect(DUCKDB_PATH)

pipeline_state = {
    "pipeline_lag_seconds": 0.0,
    "status": "HEALTHY",
    "last_processed_at": None
}


def init_duckdb():
    with db_lock:
        db_conn.execute("""
        CREATE TABLE IF NOT EXISTS analytics_transactions (
            transaction_id VARCHAR PRIMARY KEY,
            customer_id VARCHAR,
            customer_email_hash VARCHAR,
            amount DOUBLE,
            currency VARCHAR,
            amount_usd DOUBLE,
            transaction_date TIMESTAMP,
            updated_at TIMESTAMP,
            deleted_at TIMESTAMP
        )
        """)

        db_conn.execute("""
        CREATE TABLE IF NOT EXISTS quarantined_events (
            transaction_id VARCHAR,
            raw_payload TEXT,
            quarantined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)

        db_conn.execute("""
        CREATE TABLE IF NOT EXISTS sla_violations (
            transaction_id VARCHAR,
            lag_seconds DOUBLE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """)


def sha256_hash(value):
    if not value:
        return None
    return hashlib.sha256(value.encode()).hexdigest()


def convert_to_usd(amount, currency):
    rates = {
        "EUR": 1.10,
        "GBP": 1.25
    }
    return round(float(amount) * rates.get(currency, 1.0), 2)


def quarantine_event(transaction_id, payload):
    with db_lock:
        db_conn.execute("""
            INSERT INTO quarantined_events (
                transaction_id,
                raw_payload
            )
            VALUES (?, ?)
        """, [transaction_id, json.dumps(payload)])


def log_sla_violation(transaction_id, lag):
    with db_lock:
        db_conn.execute("""
            INSERT INTO sla_violations (
                transaction_id,
                lag_seconds
            )
            VALUES (?, ?)
        """, [transaction_id, lag])


def upsert_transaction(record):
    with db_lock:
        db_conn.execute("""
            INSERT INTO analytics_transactions (
                transaction_id,
                customer_id,
                customer_email_hash,
                amount,
                currency,
                amount_usd,
                transaction_date,
                updated_at,
                deleted_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL)
            ON CONFLICT(transaction_id)
            DO UPDATE SET
                customer_id=excluded.customer_id,
                customer_email_hash=excluded.customer_email_hash,
                amount=excluded.amount,
                currency=excluded.currency,
                amount_usd=excluded.amount_usd,
                transaction_date=excluded.transaction_date,
                updated_at=excluded.updated_at,
                deleted_at=NULL
        """, [
            record["transaction_id"],
            record["customer_id"],
            sha256_hash(record.get("customer_email")),
            float(record["amount"]),
            record["currency"],
            convert_to_usd(record["amount"], record["currency"]),
            record["transaction_date"],
            record.get("updated_at")
        ])


def soft_delete(transaction_id):
    with db_lock:
        db_conn.execute("""
            UPDATE analytics_transactions
            SET deleted_at = CURRENT_TIMESTAMP
            WHERE transaction_id = ?
        """, [transaction_id])


def process_message(payload):
    op = payload.get("op")

    if op == "d":
        before = payload.get("before")
        if before:
            soft_delete(before["transaction_id"])
        return

    if op not in ("c", "u", "r"):
        return

    after = payload.get("after")
    if not after:
        quarantine_event(None, payload)
        return

    required_fields = [
        "transaction_id",
        "customer_id",
        "amount",
        "currency",
        "transaction_date"
    ]

    for field in required_fields:
        if not after.get(field):
            quarantine_event(after.get("transaction_id"), payload)
            return

    event_time = datetime.fromisoformat(
        after["transaction_date"].replace("Z", "+00:00")
    )

    now = datetime.now(timezone.utc)
    lag = (now - event_time).total_seconds()

    pipeline_state["pipeline_lag_seconds"] = lag
    pipeline_state["last_processed_at"] = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    if lag >= SLA_THRESHOLD:
        pipeline_state["status"] = "DEGRADED"
        log_sla_violation(after["transaction_id"], lag)
    else:
        pipeline_state["status"] = "HEALTHY"

    if lag > LATE_THRESHOLD:
        quarantine_event(after["transaction_id"], payload)
        return

    upsert_transaction(after)

def kafka_consumer_loop():
    init_duckdb()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "python-consumer-group-v3",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })

    consumer.subscribe([KAFKA_TOPIC])

    processed = 0

    while True:
        msg = None
        try:
            msg = consumer.poll(0.2)

            if msg is None:
                continue

            if msg.error():
                continue

            raw_value = msg.value()

            if raw_value is None:
                consumer.commit(msg)
                continue

            raw = json.loads(raw_value.decode("utf-8"))

            payload = raw.get("payload")
            if not payload:
                consumer.commit(msg)
                continue

            process_message(payload)

            processed += 1

            consumer.commit(msg)

            if processed >= 100:
                processed = 0

        except Exception as e:
              print("Consumer error:", e)


@app.on_event("startup")
def startup():
    thread = threading.Thread(
        target=kafka_consumer_loop,
        daemon=True
    )
    thread.start()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/status")
def api_status():
    return pipeline_state


@app.get("/api/quarantine")
def api_quarantine():
    with db_lock:
        rows = db_conn.execute("""
            SELECT *
            FROM quarantined_events
            ORDER BY quarantined_at DESC
            LIMIT 100
        """).fetchall()

    return [
        {
            "transaction_id": r[0],
            "raw_payload": r[1],
            "quarantined_at": str(r[2])
        }
        for r in rows
    ]


@app.get("/api/violations")
def api_violations():
    with db_lock:
        rows = db_conn.execute("""
            SELECT *
            FROM sla_violations
            ORDER BY created_at DESC
            LIMIT 100
        """).fetchall()

    return [
        {
            "transaction_id": r[0],
            "lag_seconds": r[1],
            "created_at": str(r[2])
        }
        for r in rows
    ]

@app.get("/api/record/{transaction_id}")
def api_record(transaction_id: str):
    with db_lock:
        rows = db_conn.execute("""
            SELECT
                transaction_id,
                amount,
                currency,
                amount_usd,
                deleted_at
            FROM analytics_transactions
            WHERE transaction_id = ?
        """, [transaction_id]).fetchall()

    return [
        {
            "transaction_id": r[0],
            "amount": r[1],
            "currency": r[2],
            "amount_usd": r[3],
            "deleted_at": str(r[4]) if r[4] else None
        }
        for r in rows
    ]
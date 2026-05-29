import os
import time
import requests

CONNECT_URL = "http://debezium-connect:8083/connectors"

payload = {
    "name": "transactions-connector",
    "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": os.getenv("POSTGRES_USER"),
        "database.password": os.getenv("POSTGRES_PASSWORD"),
        "database.dbname": os.getenv("POSTGRES_DB"),
        "database.server.name": "pg-server-1",
        "table.include.list": "public.transactions",
        "plugin.name": "pgoutput",
        "topic.prefix": "pg-server-1",
        "decimal.handling.mode": "double",
        "snapshot.mode": "never"
    }
}

for _ in range(30):
    try:
        r = requests.get("http://debezium-connect:8083/connectors")
        if r.status_code == 200:
            break
    except:
        pass
    time.sleep(5)

try:
    existing = requests.get(CONNECT_URL)
    if existing.status_code == 200:
        names = existing.json()
        if "transactions-connector" not in names:
            requests.post(CONNECT_URL, json=payload)
except Exception as e:
    print("Connector registration failed:", e)
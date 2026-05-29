import os
import uuid
import random
from datetime import datetime, timedelta, timezone

import psycopg2
from psycopg2.extras import execute_batch
from faker import Faker

fake = Faker()

DB_NAME = "transactions_db"
DB_USER = "cdc_user"
DB_PASSWORD = "cdc_password"
DB_HOST = "postgres"
DB_PORT = "5432"

TOTAL_ROWS = 100000
BATCH_SIZE = 5000

CURRENCIES = ["USD", "EUR", "GBP"]


def random_timestamp():
    now = datetime.now(timezone.utc)
    seconds_back = random.randint(0, 120)
    return now - timedelta(seconds=seconds_back)


def generate_row():
    return (
        str(uuid.uuid4()),
        str(uuid.uuid4()),
        fake.email(),
        round(random.uniform(10, 5000), 2),
        random.choice(CURRENCIES),
        random_timestamp()
    )


def main():
    conn = psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT
    )

    cur = conn.cursor()

    insert_sql = """
    INSERT INTO transactions (
        transaction_id,
        customer_id,
        customer_email,
        amount,
        currency,
        transaction_date
    )
    VALUES (%s, %s, %s, %s, %s, %s)
    """

    inserted = 0

    while inserted < TOTAL_ROWS:
        batch = [generate_row() for _ in range(BATCH_SIZE)]

        execute_batch(cur, insert_sql, batch)
        conn.commit()

        inserted += BATCH_SIZE
        print(f"Inserted {inserted}/{TOTAL_ROWS}")

    cur.close()
    conn.close()

    print("Seed complete.")


if __name__ == "__main__":
    main()
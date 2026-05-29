import random
import time
import uuid
from datetime import datetime, timezone

import psycopg2
from faker import Faker

fake = Faker()

DB_NAME = "transactions_db"
DB_USER = "cdc_user"
DB_PASSWORD = "cdc_password"
DB_HOST = "localhost"
DB_PORT = "5432"

CURRENCIES = ["USD", "EUR", "GBP"]


def get_connection():
    return psycopg2.connect(
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        host=DB_HOST,
        port=DB_PORT
    )


def insert_transaction(cur):
    cur.execute(
        """
        INSERT INTO transactions (
            transaction_id,
            customer_id,
            customer_email,
            amount,
            currency,
            transaction_date
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (
            str(uuid.uuid4()),
            str(uuid.uuid4()),
            fake.email(),
            round(random.uniform(10, 5000), 2),
            random.choice(CURRENCIES),
            datetime.now(timezone.utc)
        )
    )
    print("INSERT")


def update_transaction(cur):
    cur.execute(
        """
        SELECT transaction_id
        FROM transactions
        ORDER BY RANDOM()
        LIMIT 1
        """
    )

    row = cur.fetchone()

    if not row:
        return

    transaction_id = row[0]

    cur.execute(
        """
        UPDATE transactions
        SET amount = %s,
            updated_at = NOW(),
            currency = %s
        WHERE transaction_id = %s
        """,
        (
            round(random.uniform(10, 5000), 2),
            random.choice(CURRENCIES),
            transaction_id
        )
    )

    print(f"UPDATE {transaction_id}")


def delete_transaction(cur):
    cur.execute(
        """
        SELECT transaction_id
        FROM transactions
        ORDER BY RANDOM()
        LIMIT 1
        """
    )

    row = cur.fetchone()

    if not row:
        return

    transaction_id = row[0]

    cur.execute(
        """
        DELETE FROM transactions
        WHERE transaction_id = %s
        """,
        (transaction_id,)
    )

    print(f"DELETE {transaction_id}")


def main():
    conn = get_connection()
    conn.autocommit = False

    cur = conn.cursor()

    print("Change simulator started...")

    while True:
        try:
            operation = random.choice(
                ["insert", "update", "delete"]
            )

            if operation == "insert":
                insert_transaction(cur)

            elif operation == "update":
                update_transaction(cur)

            else:
                delete_transaction(cur)

            conn.commit()

        except Exception as e:
            conn.rollback()
            print("ERROR:", e)

        time.sleep(5)


if __name__ == "__main__":
    main()
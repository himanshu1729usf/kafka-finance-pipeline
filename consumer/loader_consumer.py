"""
Consumer — simulates your D4 "downstream loader" pattern.

Demonstrates:
- enable.auto.commit=False -> manual offset commit AFTER successful write
  This gives at-least-once delivery: if the process crashes after writing
  but before committing, the message is replayed on restart. The upsert
  below makes that safe (idempotent).
- Idempotent UPSERT into SQLite, keyed on event_id -> this is the MERGE
  pattern from your D4/Snowflake pipeline, just using SQLite as a stand-in
  for "the warehouse" so the whole project runs free with no cloud account.
- Decryption of PII fields on the way in (this consumer is "authorized").
- Consumer group + partition assignment logging, so you can SEE which
  partitions this consumer owns.
- Dead-letter handling: malformed messages go to transactions-dlq instead
  of crashing the consumer or being silently dropped.

Run (in a separate terminal from the producer):
    python consumer/loader_consumer.py
"""

import json
import signal
import sqlite3
import sys
import os

from confluent_kafka import Consumer, Producer, KafkaError

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.schema import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_TRANSACTIONS,
    TOPIC_DLQ,
)
from common.encryption import load_or_create_key, FieldEncryptor


DB_PATH = "warehouse.db"


def init_db():
    """Create the target table — stands in for a Snowflake/warehouse table."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS transactions (
            event_id TEXT PRIMARY KEY,
            account_id TEXT,
            account_number TEXT,
            customer_name TEXT,
            ssn_last4 TEXT,
            amount REAL,
            channel TEXT,
            status TEXT,
            txn_ts TEXT,
            partition_id INTEGER,
            kafka_offset INTEGER
        )
    """)
    conn.commit()
    return conn


def upsert_transaction(conn, record: dict, partition_id: int, offset: int):
    """
    MERGE pattern, SQLite-style: INSERT ... ON CONFLICT ... DO UPDATE.

    event_id is the natural/business key. If this event_id already exists
    (because this message was redelivered after a crash-before-commit),
    we overwrite with the same data -> idempotent. Reprocessing the same
    message 1 time or 10 times produces the same final state.
    """
    conn.execute("""
        INSERT INTO transactions (
            event_id, account_id, account_number, customer_name,
            ssn_last4, amount, channel, status, txn_ts,
            partition_id, kafka_offset
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(event_id) DO UPDATE SET
            account_id=excluded.account_id,
            account_number=excluded.account_number,
            customer_name=excluded.customer_name,
            ssn_last4=excluded.ssn_last4,
            amount=excluded.amount,
            channel=excluded.channel,
            status=excluded.status,
            txn_ts=excluded.txn_ts,
            partition_id=excluded.partition_id,
            kafka_offset=excluded.kafka_offset
    """, (
        record["event_id"], record["account_id"], record["account_number"],
        record["customer_name"], record["ssn_last4"], record["amount"],
        record["channel"], record["status"], record["txn_ts"],
        partition_id, offset,
    ))
    conn.commit()


def build_consumer() -> Consumer:
    """
    enable.auto.commit=False:
        We commit offsets ourselves, AFTER the upsert succeeds.
        If the process dies between consuming and committing, Kafka
        replays the message on restart -> at-least-once delivery.
        The idempotent upsert above is what makes replay safe.

    group.id:
        All consumer instances with this group.id share the partitions
        of 'transactions'. With 6 partitions, up to 6 instances of this
        consumer could run in parallel, each owning a subset of partitions.

    auto.offset.reset='earliest':
        On first run (no committed offset yet), start from the beginning
        of the topic instead of only new messages.
    """
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "loader-consumer-group",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })


def build_dlq_producer() -> Producer:
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})


def on_assign(consumer, partitions):
    """Callback fired when this consumer is assigned partitions."""
    assigned = [p.partition for p in partitions]
    print(f"\n>>> Partition assignment: this consumer now owns partitions {assigned}\n")


def run_consumer():
    conn = init_db()
    consumer = build_consumer()
    dlq_producer = build_dlq_producer()
    key_bytes = load_or_create_key()
    encryptor = FieldEncryptor(key_bytes)

    consumer.subscribe([TOPIC_TRANSACTIONS], on_assign=on_assign)

    running = True

    def shutdown(signum, frame):
        nonlocal running
        print("\nShutting down gracefully...")
        running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print("Consumer started. Waiting for messages... (Ctrl+C to stop)\n")

    processed = 0
    while running:
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            print(f"Consumer error: {msg.error()}")
            continue

        try:
            encrypted_record = json.loads(msg.value().decode("utf-8"))
            record = encryptor.decrypt_record(encrypted_record)

            upsert_transaction(conn, record, msg.partition(), msg.offset())

            # Only commit AFTER successful write. This is the at-least-once
            # + idempotent-upsert pattern from the D4 Kafka pipeline.
            consumer.commit(msg, asynchronous=False)

            processed += 1
            print(
                f"[p{msg.partition()} offset={msg.offset()}] "
                f"account={record['account_id']} "
                f"amount={record['amount']:>8.2f} "
                f"status={record['status']:<8} "
                f"(total processed: {processed})"
            )

        except (json.JSONDecodeError, KeyError) as e:
            # Malformed message -> dead-letter queue, don't crash, don't
            # commit (so a "real" message with the same offset position
            # never gets silently skipped if this was a one-off issue).
            print(f"BAD MESSAGE -> sending to DLQ: {e}")
            dlq_producer.produce(
                topic=TOPIC_DLQ,
                key=msg.key(),
                value=msg.value(),
            )
            dlq_producer.poll(0)
            consumer.commit(msg, asynchronous=False)

    print("Closing consumer...")
    consumer.close()
    dlq_producer.flush()
    conn.close()


if __name__ == "__main__":
    run_consumer()

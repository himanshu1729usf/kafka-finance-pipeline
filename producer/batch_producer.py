"""
Batch Producer — simulates your D4 daily batch publish pattern.

Demonstrates:
- enable.idempotence=True + acks=all  -> broker dedupes producer retries
- Keying messages by account_id       -> same account always lands in
                                          the same partition (ordering)
- Field-level encryption of PII before the message hits the wire
- Delivery callbacks for observability (success/failure per message)
- Graceful flush at the end (don't lose buffered messages on exit)

Run:
    python producer/batch_producer.py --count 1000
"""

import argparse
import json
import sys
import os

from confluent_kafka import Producer

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.schema import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_TRANSACTIONS,
    transaction_key,
    generate_fake_transaction,
)
from common.encryption import load_or_create_key, FieldEncryptor


def build_producer() -> Producer:
    """
    Producer config for financial data:

    enable.idempotence=True:
        Assigns a producer ID + per-message sequence number. If a send
        is retried due to a transient network error, the broker detects
        the duplicate sequence number and discards it. This prevents
        PRODUCER-SIDE duplicates (not consumer-side reruns - that's
        handled separately via MERGE on event_id downstream).

    acks=all:
        Leader waits for ALL in-sync replicas to acknowledge before
        confirming the write. Strongest durability guarantee.
        (With replication-factor=1 locally there's only one replica,
        but the config is what you'd say in an interview for a
        multi-broker production cluster.)

    retries + retry.backoff.ms:
        How many times / how long to retry on transient errors before
        giving up. Combined with idempotence, retries are SAFE.
    """
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 200,
        "linger.ms": 10,        # small batching window for throughput
        "compression.type": "snappy",
    })


def delivery_callback(err, msg):
    """Called once per message, asynchronously, when delivery succeeds or fails."""
    if err is not None:
        print(f"DELIVERY FAILED: key={msg.key()} error={err}")
    else:
        print(
            f"delivered -> topic={msg.topic()} "
            f"partition={msg.partition()} "
            f"offset={msg.offset()} "
            f"key={msg.key().decode()}"
        )


def run_batch(count: int):
    producer = build_producer()
    key_bytes = load_or_create_key()
    encryptor = FieldEncryptor(key_bytes)

    print(f"Publishing {count} transactions to '{TOPIC_TRANSACTIONS}'...\n")

    for i in range(count):
        record = generate_fake_transaction()

        # Encrypt PII fields before the record ever touches the network
        encrypted_record = encryptor.encrypt_record(record)

        producer.produce(
            topic=TOPIC_TRANSACTIONS,
            key=transaction_key(record["account_id"]),
            value=json.dumps(encrypted_record).encode("utf-8"),
            callback=delivery_callback,
        )

        # poll() triggers delivery callbacks for previously sent messages
        # and keeps the producer's internal queue from filling up
        producer.poll(0)

    # Block until all messages are delivered (or fail) before exiting.
    # Without this, buffered messages could be lost on process exit.
    print("\nFlushing remaining messages...")
    remaining = producer.flush(timeout=30)
    if remaining > 0:
        print(f"WARNING: {remaining} messages were not delivered before timeout")
    else:
        print("All messages flushed successfully.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--count", type=int, default=100,
                         help="Number of transactions to publish")
    args = parser.parse_args()
    run_batch(args.count)

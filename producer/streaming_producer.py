"""
Streaming Producer — simulates your always-on Spark Structured Streaming
producer project (continuous, not a discrete batch job).

Same idempotent producer config as batch_producer.py, but runs forever,
publishing one transaction every `--interval` seconds until killed.

This is the "always-on Deployment" side of your architecture — in a real
K8s setup this would run as a Deployment with restartPolicy=Always, with
no Airflow involved (Airflow models discrete DAG runs; this has no end).

Run:
    python producer/streaming_producer.py --interval 0.5
"""

import argparse
import json
import signal
import sys
import time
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
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 200,
        "linger.ms": 10,
        "compression.type": "snappy",
    })


def delivery_callback(err, msg):
    if err is not None:
        print(f"DELIVERY FAILED: {err}")
    # Don't print every successful delivery in streaming mode - too noisy.


def run_streaming(interval: float):
    producer = build_producer()
    key_bytes = load_or_create_key()
    encryptor = FieldEncryptor(key_bytes)

    running = True

    def shutdown(signum, frame):
        nonlocal running
        print("\nShutting down streaming producer...")
        running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print(f"Streaming producer started. Publishing every {interval}s. Ctrl+C to stop.\n")

    count = 0
    while running:
        record = generate_fake_transaction()
        encrypted_record = encryptor.encrypt_record(record)

        producer.produce(
            topic=TOPIC_TRANSACTIONS,
            key=transaction_key(record["account_id"]),
            value=json.dumps(encrypted_record).encode("utf-8"),
            callback=delivery_callback,
        )
        producer.poll(0)

        count += 1
        if count % 10 == 0:
            print(f"Published {count} streaming messages so far...")

        time.sleep(interval)

    print("Flushing...")
    producer.flush(timeout=10)
    print(f"Total published: {count}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=float, default=1.0,
                         help="Seconds between messages")
    args = parser.parse_args()
    run_streaming(args.interval)

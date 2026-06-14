"""
Shared schema and configuration for the transaction pipeline.
"""

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_TRANSACTIONS = "transactions"
TOPIC_DLQ = "transactions-dlq"

# Number of partitions for the transactions topic.
# Must match what's created in docker/create_topics.sh
TRANSACTIONS_PARTITIONS = 6


def transaction_key(account_id: str) -> bytes:
    """
    The Kafka MESSAGE KEY for a transaction.

    Kafka guarantees: all messages with the same key go to the SAME
    partition, and within a partition, order is preserved.

    By keying on account_id, every transaction for a given account
    lands in the same partition and is processed IN ORDER by whichever
    consumer owns that partition. This matters for financial data —
    you don't want "withdrawal" and "deposit" for the same account
    processed out of order across different consumers.
    """
    return account_id.encode("utf-8")


import random
import uuid
from datetime import datetime, timezone


SAMPLE_ACCOUNTS = [f"ACC{1000+i}" for i in range(20)]
SAMPLE_CHANNELS = ["mobile", "web", "atm", "branch", "card"]
SAMPLE_STATUSES = ["posted", "pending", "reversed"]


def generate_fake_transaction(account_id: str = None) -> dict:
    """Generate a single realistic-looking fake transaction record."""
    account_id = account_id or random.choice(SAMPLE_ACCOUNTS)
    return {
        "event_id": str(uuid.uuid4()),
        "account_id": account_id,
        "account_number": f"4111-1111-1111-{random.randint(1000,9999)}",
        "customer_name": f"Customer_{account_id}",
        "ssn_last4": f"{random.randint(1000,9999)}",
        "amount": round(random.uniform(-500, 2000), 2),
        "channel": random.choice(SAMPLE_CHANNELS),
        "status": random.choice(SAMPLE_STATUSES),
        "txn_ts": datetime.now(timezone.utc).isoformat(),
    }

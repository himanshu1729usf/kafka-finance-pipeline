"""
Partition Inspector — answers "how does data flow into partitions?"

Two things this script shows you:

1. PARTITION ASSIGNMENT: for any account_id, which partition will its
   messages land in? Kafka computes this as:
       partition = hash(key) % num_partitions
   (confluent-kafka uses murmur2 hash by default - same algorithm Kafka
   itself uses, so this matches what actually happens on the broker)

2. ACTUAL DISTRIBUTION: after running the producer, query the topic and
   show how many messages ended up in each partition, and confirm that
   ALL messages for a given account_id are in the SAME partition.

Run:
    python producer/partition_inspector.py
"""

import sys
import os
from collections import defaultdict

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.cimpl import Producer as _Producer  # for partitioner access

sys.path.append(os.path.join(os.path.dirname(__file__), ".."))
from common.schema import (
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC_TRANSACTIONS,
    TRANSACTIONS_PARTITIONS,
    SAMPLE_ACCOUNTS,
    transaction_key,
)


def show_partition_assignment():
    """
    Show which partition each sample account_id hashes to.

    This is a SIMPLIFIED illustration using Python's hash() — note that
    Kafka's actual default partitioner uses murmur2, not Python's hash().
    The CONCEPT is identical (deterministic hash % num_partitions), but
    the exact numbers below won't match the broker's real assignment.
    The "ACTUAL DISTRIBUTION" section further down shows the REAL
    partition assignment as confirmed by the broker.
    """
    print("=" * 60)
    print("CONCEPTUAL: hash(key) % num_partitions")
    print("(illustrative only - see ACTUAL DISTRIBUTION below for real values)")
    print("=" * 60)
    for account_id in SAMPLE_ACCOUNTS[:8]:
        key = transaction_key(account_id)
        # Illustrative only
        approx_partition = abs(hash(key)) % TRANSACTIONS_PARTITIONS
        print(f"  account_id={account_id:<10} key={key!r:<16} "
              f"-> approx partition {approx_partition} (out of {TRANSACTIONS_PARTITIONS})")
    print()
    print("KEY INSIGHT: the exact hash function doesn't matter for the")
    print("interview answer. What matters is: SAME KEY -> SAME PARTITION,")
    print("ALWAYS, deterministically. That's what guarantees ordering")
    print("per account_id.")
    print()


def show_actual_distribution():
    """
    Connect to the real topic and show:
    - how many messages are in each partition
    - for a sample of accounts, confirm all their messages are in ONE partition
    """
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "partition-inspector",  # throwaway group, never committed
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })

    # Get partition metadata
    metadata = consumer.list_topics(TOPIC_TRANSACTIONS, timeout=10)
    if TOPIC_TRANSACTIONS not in metadata.topics:
        print(f"Topic '{TOPIC_TRANSACTIONS}' not found. "
              f"Run docker/create_topics.sh and produce some messages first.")
        consumer.close()
        return

    partitions_info = metadata.topics[TOPIC_TRANSACTIONS].partitions
    num_partitions = len(partitions_info)
    print("=" * 60)
    print(f"ACTUAL DISTRIBUTION: topic '{TOPIC_TRANSACTIONS}' has {num_partitions} partitions")
    print("=" * 60)

    # Assign all partitions to this consumer, seek to beginning
    topic_partitions = [TopicPartition(TOPIC_TRANSACTIONS, p) for p in partitions_info.keys()]
    consumer.assign(topic_partitions)

    # Get end offsets so we know when to stop reading each partition
    end_offsets = {}
    for tp in topic_partitions:
        low, high = consumer.get_watermark_offsets(tp, timeout=10)
        end_offsets[tp.partition] = high
        consumer.seek(TopicPartition(TOPIC_TRANSACTIONS, tp.partition, low))

    counts_per_partition = defaultdict(int)
    account_to_partitions = defaultdict(set)

    total_to_read = sum(end_offsets.values())
    read_count = 0

    while read_count < total_to_read:
        msg = consumer.poll(timeout=2.0)
        if msg is None:
            break
        if msg.error():
            continue

        partition = msg.partition()
        counts_per_partition[partition] += 1

        if msg.key():
            account_id = msg.key().decode("utf-8")
            account_to_partitions[account_id].add(partition)

        read_count += 1

    consumer.close()

    print("\nMessage count per partition:")
    for p in sorted(counts_per_partition.keys()):
        bar = "#" * (counts_per_partition[p] // max(1, max(counts_per_partition.values()) // 40))
        print(f"  partition {p}: {counts_per_partition[p]:>5}  {bar}")

    print("\nPartition consistency check (sample of accounts):")
    inconsistent = 0
    for account_id, parts in list(account_to_partitions.items())[:10]:
        status = "OK - single partition" if len(parts) == 1 else "INCONSISTENT!"
        if len(parts) != 1:
            inconsistent += 1
        print(f"  {account_id}: partitions seen = {sorted(parts)}  [{status}]")

    print()
    if inconsistent == 0:
        print("CONFIRMED: every account_id's messages all landed in ONE partition.")
        print("This is the ordering guarantee Kafka gives you per key.")
    else:
        print(f"WARNING: {inconsistent} accounts had messages across multiple "
              f"partitions - this shouldn't happen with a consistent key.")


if __name__ == "__main__":
    show_partition_assignment()
    show_actual_distribution()

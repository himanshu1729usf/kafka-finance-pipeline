# Kafka Financial Transaction Pipeline

A local, production-pattern Kafka pipeline for financial transaction data.
Runs entirely free via Docker on a single machine — no cloud account needed —
but every design decision mirrors patterns used in production fintech data
platforms (idempotent producers, partition-key design, field-level PII
encryption, at-least-once delivery with idempotent loading, dead-letter
queues, and both batch and streaming producer patterns).

## Architecture

```
                    ┌─────────────────────────────────────────┐
                    │              Kafka (Docker)              │
                    │                                           │
  batch_producer ───┼──> topic: transactions (6 partitions) ───┼──> loader_consumer ──> warehouse.db
  (one-shot run)    │       keyed by account_id                │    (manual commit,
                    │       PII fields encrypted               │     idempotent UPSERT
  streaming_producer┼──>                                        │     on event_id)
  (always-on loop)  │                                           │
                    │    topic: transactions-dlq (1 partition) │
                    │       <── malformed messages              │
                    └─────────────────────────────────────────┘

         Kafka UI (http://localhost:8080) - inspect topics/partitions/messages
```

## Why each design choice maps to production fintech patterns

| This project | Production equivalent |
|---|---|
| `account_id` as message key | Same pattern as a 60M msg/day producer keying by account — guarantees per-account ordering and consistent partition assignment |
| `enable.idempotence=True`, `acks=all` | Broker-level dedup of producer retries; strongest durability guarantee |
| `enable.auto.commit=False` + idempotent UPSERT | At-least-once delivery + MERGE pattern — the same combination used to make a Snowflake load idempotent under reruns |
| Field-level encryption (Fernet) before producing | PII encrypted before crossing a trust boundary, same as encrypting before data leaves on-prem for a cloud warehouse |
| `transactions-dlq` topic | Dead-letter queue — malformed messages are quarantined, not dropped or crash-looping the consumer |
| `batch_producer.py` (one-shot) | A daily batch publish job (e.g. triggered by Airflow) |
| `streaming_producer.py` (infinite loop) | An always-on Spark Structured Streaming-style producer deployed as a long-running K8s Deployment |
| `warehouse.db` (SQLite) | Stand-in for Snowflake — same MERGE/UPSERT semantics, zero cost |

## Prerequisites

- Docker Desktop (free)
- Python 3.9+
- `pip install -r requirements.txt`

## Setup

```bash
# 1. Start Kafka + Kafka UI
docker-compose up -d

# Wait ~20s for Kafka to be healthy, then check:
docker-compose ps

# 2. Create topics with explicit partition counts
chmod +x docker/create_topics.sh
./docker/create_topics.sh

# 3. Install Python deps
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Running the batch pattern

```bash
# Publish 1000 fake transactions (one-shot, like a daily Airflow job)
python producer/batch_producer.py --count 1000

# In another terminal, consume and load them
python consumer/loader_consumer.py
# Ctrl+C to stop after it catches up
```

## Running the streaming pattern

```bash
# Terminal 1: always-on producer (Ctrl+C to stop)
python producer/streaming_producer.py --interval 0.5

# Terminal 2: consumer running continuously
python consumer/loader_consumer.py
```

Watch both terminals — you'll see messages flow continuously, partition
assignment logged on consumer startup, and the SQLite row count growing.

## Inspecting partitions (the "how does data flow into partitions" question)

```bash
python producer/partition_inspector.py
```
![alt text](<Screenshot 2026-06-14 at 4.42.53 PM.png>)

This will:
1. Show the conceptual `hash(key) % num_partitions` formula
2. Connect to the real topic and show the actual message count per partition
3. Confirm that every `account_id` had ALL its messages land in exactly
   ONE partition — proving the ordering guarantee

## Testing the dead-letter queue

The consumer sends malformed JSON to `transactions-dlq`. To trigger this
manually:

```bash
# Produce a deliberately broken message
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic transactions \
  --property "parse.key=true" \
  --property "key.separator=:"
# Then type:  bad-key:not-valid-json{{{
# Press Ctrl+D
```

Run the consumer and watch it route this to `transactions-dlq` instead of
crashing.

## Inspecting the "warehouse"

```bash
sqlite3 warehouse.db "SELECT account_id, amount, status, partition_id FROM transactions LIMIT 10;"
sqlite3 warehouse.db "SELECT COUNT(*) FROM transactions;"
sqlite3 warehouse.db "SELECT COUNT(DISTINCT event_id) FROM transactions;"
# These two counts should always be EQUAL even after redelivery/reruns -
# that's the idempotent UPSERT proving itself.
```

## Kafka UI

Open http://localhost:8080 to visually browse:
- Topic list and partition counts
- Per-partition message counts and offsets
- Consumer group lag (`loader-consumer-group`)
- Individual message contents (you'll see PII fields as encrypted strings)

## Cleanup

```bash
docker-compose down -v   # removes all Kafka data
rm warehouse.db secret.key
```

## Project structure

```
kafka-finance-pipeline/
├── docker-compose.yml          # Kafka (KRaft mode, no Zookeeper) + Kafka UI
├── docker/
│   └── create_topics.sh        # creates 'transactions' (6 partitions) and DLQ
├── common/
│   ├── schema.py                # shared config, fake data generator, key fn
│   └── encryption.py            # field-level Fernet encryption for PII
├── producer/
│   ├── batch_producer.py        # one-shot batch publish
│   ├── streaming_producer.py    # always-on publish loop
│   └── partition_inspector.py   # visualize partition assignment/distribution
├── consumer/
│   └── loader_consumer.py       # manual-commit consumer, idempotent UPSERT, DLQ
└── requirements.txt
```
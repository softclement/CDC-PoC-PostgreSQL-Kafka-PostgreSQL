# CDC PoC — PostgreSQL → Kafka → PostgreSQL

A fully containerised **Change Data Capture** proof-of-concept that streams every INSERT, UPDATE, and DELETE from a source PostgreSQL database to a target PostgreSQL database in near real-time.

```
pg_source (livedb)
      │  WAL / logical replication
      ▼
  Debezium Connect
      │  JSON events
      ▼
Apache Kafka (3 topics)
      │  consumer group
      ▼
  consumer.py (Python)
      │  psycopg2
      ▼
pg_target (targetdb)
```

---

## Stack

| Component | Image / Version | Role |
|---|---|---|
| PostgreSQL (source) | `postgres:17` | Live OLTP database; WAL logical replication enabled |
| PostgreSQL (target) | `postgres:17` | Replica / analytics database; populated entirely by CDC |
| Apache Zookeeper | `confluentinc/cp-zookeeper:7.6.1` | Kafka coordination |
| Apache Kafka | `confluentinc/cp-kafka:7.6.1` | Event streaming backbone |
| Debezium Connect | `debezium/connect:2.6` | Reads Postgres WAL, publishes change events to Kafka |
| CDC Consumer | Python 3.12 (custom image) | Consumes Kafka topics, applies changes to target DB |

---

## Project Structure

```
cdc-poc-fixed/
├── docker-compose.yml              # Full stack definition
├── init/
│   ├── source_init.sql             # Source schema + seed data
│   └── target_init.sql             # Target schema only (no data)
├── consumer/
│   ├── consumer.py                 # Python CDC consumer
│   ├── requirements.txt
│   └── Dockerfile
└── scripts/
    ├── register_connector.sh       # Registers Debezium connector via REST API
    ├── verify.sh                   # Compares row counts source vs target
    └── step2_insert_customer2.sql  # Sample DML for live CDC testing
```

---

## Prerequisites

- Docker ≥ 24 with the Compose plugin (`docker compose version`)
- Ports `5433`, `5434`, `8083`, `9092` free on the host

---

## Quick Start

### 1. Clone and start the stack

```bash
git clone <repo-url> cdc-poc-fixed
cd cdc-poc-fixed
docker compose up -d
```

All containers start in dependency order. The healthcheck chain ensures each service is ready before the next one starts:

```
zookeeper (healthy) → kafka (healthy) → debezium (healthy)
pg_source (healthy) → debezium
pg_target (healthy) → consumer
```

Wait until all containers report `healthy`:

```bash
docker ps -a
```

### 2. Register the Debezium connector

```bash
./scripts/register_connector.sh
```

Expected output:
```
✅ Debezium is up.
📡 Registering connector 'pg-source-connector'...
✅ Connector registered.
State: RUNNING
```

Debezium immediately takes an **initial snapshot** of the source tables and publishes them to Kafka. The consumer picks these up and inserts them into the target.

### 3. Verify sync

```bash
./scripts/verify.sh
```

Expected output:
```
============================================
  CDC PoC — Source vs Target Verification
============================================
  customers:    source=1  target=1  ✅
  accounts:     source=1  target=1  ✅
  transactions: source=1  target=1  ✅
```

---

## Testing Live CDC

Open two terminals side by side.

**Terminal A — watch the target:**
```bash
watch -n1 'docker exec pg_target psql -U dbuser -d targetdb -c "select * from customers order by id"'
```

**Terminal B — make changes on the source:**
```bash
docker exec -it pg_source psql -U dbuser -d livedb
```

```sql
-- INSERT: new row appears in target within ~1 second
INSERT INTO customers (name, city) VALUES ('suresh', 'bangalore');

-- UPDATE: change propagates to target
UPDATE customers SET city = 'pune' WHERE id = 1;

-- DELETE: row removed from target
DELETE FROM customers WHERE id = 2;
```

### Check consumer logs

```bash
docker logs -f cdc_consumer
```

You'll see each operation logged as it's applied:
```
[INFO] SNAPSHOT → customers | {'id': 1, 'name': 'Customer1', 'city': 'Bangalore', ...}
[INFO] INSERT   → customers | {'id': 2, 'name': 'suresh', 'city': 'bangalore', ...}
[INFO] UPDATE   → customers | id=1
[INFO] DELETE   → customers | id=2
```

---

## How It Works

### Debezium & the `ExtractNewRecordState` transform

The connector is configured with the `unwrap` transform (`io.debezium.transforms.ExtractNewRecordState`). This flattens Debezium's nested change event envelope into a simple row:

```json
// Raw Debezium envelope (without unwrap)
{ "before": {...}, "after": {...}, "op": "u", "source": {...} }

// After ExtractNewRecordState (what arrives on the Kafka topic)
{ "id": 1, "name": "Customer1", "city": "pune", "__deleted": "false" }
```

The consumer derives the operation type from the `__deleted` metadata field (or `__op` if configured).

### Type coercions in `consumer.py`

Debezium serialises some Postgres types in non-obvious ways over Kafka JSON:

| Postgres type | Debezium wire format | Consumer fix |
|---|---|---|
| `TIMESTAMP` | Microseconds since Unix epoch (bigint) | Divide by 1,000,000 → `datetime` |
| `NUMERIC(p,s)` | Base64-encoded Postgres binary | Base64 decode → big-endian int → divide by 10² |

### Kafka topics

Three topics are created automatically (one per replicated table):

| Topic | Table |
|---|---|
| `livedb.public.customers` | `customers` |
| `livedb.public.accounts` | `accounts` |
| `livedb.public.transactions` | `transactions` |

List topics:
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Inspect raw messages:
```bash
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic livedb.public.customers \
  --from-beginning \
  --max-messages 5
```

---

## Connector Configuration

The Debezium connector is registered via REST (`scripts/register_connector.sh`). Key settings:

```json
{
  "connector.class":                        "io.debezium.connector.postgresql.PostgresConnector",
  "plugin.name":                            "pgoutput",
  "snapshot.mode":                          "initial",
  "table.include.list":                     "public.customers,public.accounts,public.transactions",
  "transforms":                             "unwrap",
  "transforms.unwrap.type":                 "io.debezium.transforms.ExtractNewRecordState",
  "transforms.unwrap.drop.tombstones":      "false",
  "transforms.unwrap.delete.handling.mode": "rewrite"
}
```

Check connector status at any time:
```bash
curl -s http://localhost:8083/connectors/pg-source-connector/status | python3 -m json.tool
```

---

## Teardown

```bash
# Stop and remove all containers + volumes (full reset)
docker compose down -v

# Stop but keep volumes (preserve DB data)
docker compose down
```

---

## Known Limitations & Production Notes

| Concern | This PoC | Production recommendation |
|---|---|---|
| Target writeable | Yes — direct writes cause drift | Revoke write access from all users except the CDC consumer role |
| Single Kafka broker | Yes | 3+ brokers with replication factor ≥ 2 |
| No schema registry | JSON with inline schema | Use Confluent Schema Registry + Avro for schema evolution |
| Single consumer | Yes | Kafka consumer group with multiple instances for throughput |
| Error handling | Reconnects on DB error | Add a dead-letter queue (DLQ) topic for poison messages |
| Secrets in env vars | Yes (plain text) | Use Docker secrets or a vault |
| Zookeeper healthcheck | `cub zk-ready` via Admin HTTP API (port 8080) | Replace Zookeeper with KRaft mode (Kafka ≥ 3.3) |

---

## Troubleshooting

**Zookeeper stays `unhealthy`**

The `confluentinc/cp-zookeeper` image does not include `nc` (netcat). The healthcheck uses Zookeeper's built-in HTTP Admin Server on port 8080 instead:
```yaml
test: ["CMD-SHELL", "curl -sf http://localhost:8080/commands/ruok || exit 1"]
```

**Target rows are 0 after connector registration**

Check consumer logs for errors:
```bash
docker logs cdc_consumer 2>&1 | grep -E "ERROR|WARNING"
```

Common causes:
- Type mismatch (`NUMERIC` or `TIMESTAMP` columns) — already handled in `consumer.py`
- Consumer group offset not reset — run `docker compose down -v && docker compose up -d` to replay from the beginning

**Connector in FAILED state**

```bash
curl -s http://localhost:8083/connectors/pg-source-connector/status
# Re-register:
./scripts/register_connector.sh
```

---

## Connect to Databases Directly

```bash
# Source
psql -h localhost -p 5433 -U dbuser -d livedb

# Target
psql -h localhost -p 5434 -U dbuser -d targetdb
```

Or via Docker:
```bash
docker exec -it pg_source psql -U dbuser -d livedb
docker exec -it pg_target psql -U dbuser -d targetdb
```

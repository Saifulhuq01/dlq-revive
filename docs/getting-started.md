# Getting Started with DLQ Revive

## Prerequisites

- Docker & Docker Compose v2 (plugin)
- For local development only: Java 17+ and Node.js 20.19+ (Maven is not needed — use `./mvnw`)

## Quick Start

### 1. Start Infrastructure

```bash
docker compose up -d kafka postgres
```

Wait for all containers to become healthy (~15–20 seconds):

```bash
docker ps --filter name=dlq-
```

This starts:
- **Kafka** (single-node KRaft) on `localhost:9092` (external) / `kafka:29092` (internal Docker network)
- **PostgreSQL** on `localhost:5432` (database: `dlqrevive`)

### 2. Create a Test DLQ Topic

```bash
docker exec dlq-kafka /opt/kafka/bin/kafka-topics.sh --create \
  --topic payments.dlq \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092

# The redrive target must exist too — the broker does not auto-create topics.
docker exec dlq-kafka /opt/kafka/bin/kafka-topics.sh --create \
  --topic payments.retry \
  --partitions 3 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

### 3. Produce Sample DLQ Messages

```bash
for i in $(seq 1 10); do
  echo "{\"orderId\": \"ORD-$i\", \"amount\": $((RANDOM % 1000)), \"status\": \"FAILED\", \"error\": \"Schema mismatch v2\"}" | \
  docker exec -i dlq-kafka /opt/kafka/bin/kafka-console-producer.sh \
    --topic payments.dlq \
    --bootstrap-server localhost:9092
done
```

### 4. Start the Backend

```bash
cd backend
./mvnw spring-boot:run
```

The database schema is created and upgraded automatically on startup (Flyway migrations in
`backend/src/main/resources/db/migration`).

API is now available at `http://localhost:8080`

> **Important:** Always run Maven from the `backend/` directory. There is no root-level `pom.xml`.

### 5. Start the Frontend

```bash
cd frontend
npm ci
npx ng serve
```

Dashboard is now available at `http://localhost:4200`

## Environment Configuration

When running the backend **locally** (outside Docker), the defaults work out of the box:
- `KAFKA_BOOTSTRAP_SERVERS` defaults to `localhost:9092`
- `DB_URL` defaults to `jdbc:postgresql://localhost:5432/dlqrevive`

When running the backend **inside Docker**, override with:
```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
DB_URL=jdbc:postgresql://postgres:5432/dlqrevive
```

See `.env.example` for all available environment variables.

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/dlq/{topic}/partitions?bootstrapServers=...` | List partitions with beginning/end offsets and message counts |
| GET | `/dlq/{topic}/messages?bootstrapServers=...&partition=0&fromOffset=0&limit=50` | One page of messages (max 100). Returns `messages`, `nextOffset` and `hasMore` — pass `nextOffset` as the next `fromOffset` |
| POST | `/dlq/transform/preview` | Preview JSONata transformation |
| POST | `/dlq/redrive` | Execute redrive (max 100 msgs free) |
| GET | `/dlq/audit` | View audit trail |
| GET | `/dlq/templates` | List saved templates |
| POST | `/dlq/templates` | Save a transform template |

## Example: JSONata Transformation

**Input (broken message):**
```json
{"orderId": "ORD-123", "amount": 500, "status": "FAILED"}
```

**JSONata Expression:**
```
{ "order_id": orderId, "total": amount, "state": "RETRY" }
```

**Output (fixed message):**
```json
{"order_id": "ORD-123", "total": 500, "state": "RETRY"}
```

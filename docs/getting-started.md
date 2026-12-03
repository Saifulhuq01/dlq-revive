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

API is now available at `http://localhost:8080`. Outside Docker Compose the `admin` password
is generated at startup and printed in the log (look for `Generated one for this run`), unless you set
`DLQ_REVIVE_ADMIN_PASSWORD` first.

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
- `KAFKA_BOOTSTRAP_SERVERS` defaults to `localhost:9092` (the `local` cluster)
- `DB_URL` defaults to `jdbc:postgresql://localhost:5432/dlqrevive`

`ng serve` proxies `/dlq` to `http://localhost:8080` (`frontend/proxy.conf.mjs`), and in
Docker nginx proxies it to the backend, so no CORS setup is needed.

### Port 8080 or 4200 already taken?

- Docker Compose: set `BACKEND_PORT` / `FRONTEND_PORT` in `.env` (e.g. `BACKEND_PORT=8090`).
- Local backend: `SERVER_PORT=8090 ./mvnw spring-boot:run`, then start the frontend with
  `BACKEND_URL=http://localhost:8090 npx ng serve`.

### `invalid flag: --release` or "DLQ Revive needs Java 17"

Maven is running on an older Java. Point `JAVA_HOME` at a JDK 17+ for the backend, e.g.
`JAVA_HOME=/opt/homebrew/opt/openjdk@17 ./mvnw spring-boot:run` with Homebrew's
`openjdk@17`. With jenv: `jenv add /opt/homebrew/opt/openjdk@17`, then `jenv local 17` in
`backend/`.

To connect to other clusters — including SASL/SSL ones like MSK, Confluent Cloud or Aiven —
see [configuration.md](configuration.md). See `.env.example` for the Compose variables.

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/dlq/clusters` | Configured clusters (name + bootstrap servers) |
| GET | `/dlq/clusters/{cluster}/topics` | Topics on a cluster — also the connection test |
| GET | `/dlq/{topic}/partitions?cluster=local` | Partitions with beginning/end offsets and message counts |
| GET | `/dlq/{topic}/messages?cluster=local&partition=0&fromOffset=0&limit=50` | One page of messages (max 100). Returns `messages`, `nextOffset` and `hasMore` — pass `nextOffset` as the next `fromOffset` |
| POST | `/dlq/transform/preview` | Preview JSONata transformation |
| GET | `/dlq/me` | The signed-in user and their roles |
| POST | `/dlq/redrive` | Redrive messages by coordinates: `{"cluster", "targetTopic", "expression", "messages": [{"topic","partition","offset"}]}` (up to `max-messages-per-request`, default 1000) |
| POST | `/dlq/redrive/stream` | Same, with progress as Server-Sent Events |
| POST | `/dlq/jobs` | Start a background redrive job over partitions / an offset range, optionally filtered and as a dry run (202) |
| GET | `/dlq/jobs`, `/dlq/jobs/{id}` | Job list / one job with progress, first failures and dry-run samples |
| POST | `/dlq/jobs/{id}/cancel`, `/dlq/jobs/{id}/retry` | Cancel a running job; run a finished one again (already-redriven messages are skipped) |
| GET | `/dlq/audit?topic=&action=&user=&limit=` | Audit trail |
| GET | `/dlq/templates` | List saved templates |
| POST | `/dlq/templates` | Save a transform template |
| DELETE | `/dlq/templates/{id}` | Delete a template (its author or an admin) |

`cluster` defaults to `local` on GET requests. Every call needs HTTP Basic credentials
(see [configuration.md](configuration.md#users-and-roles)). Errors are RFC 7807
`application/problem+json` with the human-readable message in `detail`.

### Example: redrive a whole partition, dry run first

```bash
curl -u admin:admin -H 'Content-Type: application/json' localhost:8080/dlq/jobs -d '{
  "cluster": "local", "sourceTopic": "payments.dlq", "partitions": [0],
  "targetTopic": "payments.retry", "filter": "status = '\''FAILED'\''",
  "expression": "$merge([$, {\"retried\": true}])", "dryRun": true }'
# poll GET /dlq/jobs/{id}; when happy, POST the same body with "dryRun": false
```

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

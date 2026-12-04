# Configuration

## Kafka clusters

DLQ Revive only talks to Kafka clusters configured on the server. The UI and API select a
cluster **by name**; a client can never send a broker address, so the backend cannot be
used to make connections to arbitrary hosts.

Out of the box there is one cluster, `local`, whose address comes from
`KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`; `kafka:29092` in Docker Compose).

### Adding clusters (YAML)

Create a file, e.g. `clusters.yml`:

```yaml
dlq-revive:
  clusters:
    local:
      bootstrap-servers: kafka:29092

    prod-eu:
      bootstrap-servers: b-1.prod:9096,b-2.prod:9096
      properties:                      # any Kafka client property
        "[security.protocol]": SASL_SSL
        "[sasl.mechanism]": SCRAM-SHA-512
        "[sasl.jaas.config]": >-
          org.apache.kafka.common.security.scram.ScramLoginModule required
          username="dlq-revive" password="${PROD_EU_KAFKA_PASSWORD}";

    confluent-cloud:
      bootstrap-servers: pkc-xxxxx.eu-west-1.aws.confluent.cloud:9092
      properties:
        "[security.protocol]": SASL_SSL
        "[sasl.mechanism]": PLAIN
        "[sasl.jaas.config]": >-
          org.apache.kafka.common.security.plain.PlainLoginModule required
          username="${CC_API_KEY}" password="${CC_API_SECRET}";

    mtls:
      bootstrap-servers: kafka.internal:9093
      properties:
        "[security.protocol]": SSL
        "[ssl.truststore.location]": /certs/truststore.jks
        "[ssl.truststore.password]": ${TRUSTSTORE_PASSWORD}
        "[ssl.keystore.location]": /certs/keystore.jks
        "[ssl.keystore.password]": ${KEYSTORE_PASSWORD}
```

Keys containing dots must be wrapped in `"[...]"` so Spring keeps them as one key.
`${...}` placeholders are resolved from environment variables, so secrets never have to be
in the file.

Point the backend at it, for example in `docker-compose.yml`:

```yaml
  backend:
    environment:
      SPRING_CONFIG_ADDITIONAL_LOCATION: file:/config/clusters.yml
      PROD_EU_KAFKA_PASSWORD: ${PROD_EU_KAFKA_PASSWORD}
    volumes:
      - ./clusters.yml:/config/clusters.yml:ro
      - ./certs:/certs:ro
```

### Adding clusters (environment variables only)

Spring Boot drops dashes in environment variable names, so the form is
`DLQREVIVE_CLUSTERS_<NAME>_BOOTSTRAPSERVERS` and
`DLQREVIVE_CLUSTERS_<NAME>_PROPERTIES_<PROPERTY_WITH_UNDERSCORES>`:

```bash
DLQREVIVE_CLUSTERS_SECURE_BOOTSTRAPSERVERS=kafka-sasl:9094
DLQREVIVE_CLUSTERS_SECURE_PROPERTIES_SECURITY_PROTOCOL=SASL_PLAINTEXT
DLQREVIVE_CLUSTERS_SECURE_PROPERTIES_SASL_MECHANISM=PLAIN
DLQREVIVE_CLUSTERS_SECURE_PROPERTIES_SASL_JAAS_CONFIG='org.apache.kafka.common.security.plain.PlainLoginModule required username="dlq" password="...";'
```

Cluster names become lowercase this way (`SECURE` → `secure`).

### Schema Registry (Avro, JSON Schema, Protobuf)

Give a cluster a Confluent-compatible Schema Registry (Confluent Platform / Cloud, Redpanda,
Karapace, Apicurio in ccompat mode):

```yaml
dlq-revive:
  clusters:
    prod-eu:
      bootstrap-servers: b-1.prod:9096
      schema-registry:
        url: https://schema-registry.prod:8081
        basic-auth-user-info: ${PROD_SR_USER_INFO}   # "user:password" / "API_KEY:API_SECRET"
```

For the built-in `local` cluster set `SCHEMA_REGISTRY_URL` (and `SCHEMA_REGISTRY_USER_INFO`);
`docker compose --profile schema-registry` starts one (see the top of `docker-compose.yml`).
As environment variables for other clusters: `DLQREVIVE_CLUSTERS_<NAME>_SCHEMAREGISTRY_URL`.

Values in the Schema Registry wire format (magic byte `0`, 4-byte schema id) are handled like this:

| Format | Browse / preview / filters | Redrive with a transform | Redrive without a transform |
|---|---|---|---|
| Avro | decoded to plain JSON (unions unwrapped, enums as strings, bytes as base64, decimals as numbers) | result is **re-encoded with the same schema id** the message was written with; a field the schema doesn't have, a missing required field or a wrong type fails that message with the JSON path | bytes unchanged |
| JSON Schema | the JSON payload | the 5-byte header is kept | bytes unchanged |
| Protobuf | shown as base64, not decoded (yet) | refused | bytes unchanged |

Without a registry, or if the registry is unreachable or doesn't know the id, such values are
shown as base64 with the reason, and can still be redriven unchanged. Any other value that is not
valid UTF-8 is shown as base64 too. DLQ Revive only reads schemas; it never registers them, so a
transform cannot change a message's schema.

### What DLQ Revive enforces regardless of your properties

Your properties are applied first; these are always set on top, because DLQ Revive's
safety depends on them:

| Client | Enforced |
|---|---|
| Consumers (browse, redrive re-read) | no `group.id` (assign()+seek() only), `enable.auto.commit=false`, `allow.auto.create.topics=false`, `max.poll.records=100` |
| Producer (redrive) | byte-array serializers, `acks=all`, `enable.idempotence=true`, bounded `max.block.ms` / `request.timeout.ms` / `delivery.timeout.ms`, no `transactional.id` |

### Kafka permissions (ACLs)

For browsing: `Describe` and `Read` on the DLQ topics. For redrive: additionally `Write`
on the target topics and `IdempotentWrite` on the cluster. No consumer-group permissions are
needed — DLQ Revive never joins a group or commits offsets.

### Checking a cluster

`GET /dlq/clusters` lists names and bootstrap addresses (never properties).
`GET /dlq/clusters/{name}/topics` lists topics; it is what the Connect page uses to test
a connection, and returns a 502/504 problem with the reason if the cluster is unreachable
or rejects the credentials.

## Users and roles

Every API call needs a user (HTTP Basic). There are three roles; each includes the ones below it:

| Role | Can |
|---|---|
| `VIEWER` | list clusters and topics, browse messages, preview transforms, read templates and the audit trail |
| `OPERATOR` | + redrive messages, start/cancel/retry redrive jobs, save templates and delete their own |
| `ADMIN` | + delete anyone's template, everything else |

A built-in `admin` user (role `ADMIN`) always exists unless you define a user with that name.
Its password is `DLQ_REVIVE_ADMIN_PASSWORD`; if that is empty, a random password is generated
at startup and printed in the backend log. Docker Compose sets it to `admin` for local use only
(all ports are bound to `127.0.0.1`).

More users go in the same YAML file as your clusters:

```yaml
dlq-revive:
  security:
    users:
      - username: alice
        password: "{bcrypt}$2a$10$..."         # from the htpasswd command below
        role: OPERATOR
      - username: auditor
        password: ${AUDITOR_PASSWORD}        # plain text is hashed with bcrypt at startup
        role: VIEWER
```

Passwords may be plain text (hashed at startup) or pre-hashed with a `{bcrypt}` / `{argon2}` /
`{pbkdf2}` prefix. Generate a bcrypt hash with
`htpasswd -bnBC 10 "" 'the-password' | tr -d ':\n' | sed 's/^/{bcrypt}/'`.

The audit trail and the redrive log always record the signed-in user — the API ignores any
user name a client sends.

## Redrive jobs and limits

Selecting messages in the UI (or listing them in `POST /dlq/redrive`) is meant for tens or
hundreds of messages. For a whole DLQ, some partitions or an offset range, start a **redrive
job** (Jobs page, or `POST /dlq/jobs`):

- The range is fixed when the job starts (`fromOffset`..`toOffset`, inclusive, clamped to what
  is still in the topic); messages arriving later are not included.
- `filter` is a JSONata predicate; only messages for which it is true are redriven.
- `dryRun: true` produces nothing: it reports how many messages would be produced or skipped
  and shows a few before/after samples.
- Jobs run in the backend, so closing the browser does not stop them. Every message goes
  through the same idempotency log as an interactive redrive, so **retrying** a cancelled,
  failed or interrupted job only redrives what is missing.
- If the backend restarts while a job runs, the job is marked `INTERRUPTED`; retry it.

| Property | Default | |
|---|---|---|
| `dlq-revive.limits.max-messages-per-request` | `1000` | Messages in one `POST /dlq/redrive` call; more → use a job (`0` = unlimited) |
| `dlq-revive.limits.max-messages-per-job` | `0` | A job covering more messages fails before producing anything (`0` = unlimited) |
| `dlq-revive.limits.job-threads` | `2` | Jobs running at the same time; more are queued |
| `dlq-revive.limits.max-templates` | `0` | Saved templates in total (`0` = unlimited) |

As environment variables: `DLQREVIVE_LIMITS_MAXMESSAGESPERREQUEST`, `DLQREVIVE_LIMITS_JOBTHREADS`, etc.

## Database

| Variable | Default |
|---|---|
| `DB_URL` | `jdbc:postgresql://localhost:5432/dlqrevive` |
| `DB_USERNAME` | `dlqrevive` |
| `DB_PASSWORD` | `dlqrevive` |

The schema is created and upgraded automatically on startup by Flyway
(`backend/src/main/resources/db/migration`).

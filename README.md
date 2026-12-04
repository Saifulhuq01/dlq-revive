# DLQ Revive

Kafka Dead Letter Queue recovery that doesn't require a throwaway script.

![DLQ Revive Demo](docs/media/demo.gif)

## The Problem

We posted on Reddit asking how engineers deal with failed Kafka messages, and the response was unanimous: everyone hates writing one-off throwaway scripts just to parse and replay dead letters. Developers waste hours writing custom consumers and producers for every new DLQ scenario, risking production data with untested scripts. DLQ Revive was built to provide a permanent, safe, and visual interface to inspect, transform, and redrive these messages instantly.

## Quick Start

```bash
# Clone the repo
git clone https://github.com/Saifulhuq01/dlq-revive.git
cd dlq-revive

# Run the full stack (backend + frontend + infrastructure)
docker compose up -d

# Dashboard opens at http://localhost:4200 — sign in as admin / admin
# (set DLQ_REVIVE_ADMIN_PASSWORD in .env before exposing it anywhere)
```

For local development (infrastructure only):
```bash
docker compose up -d kafka postgres
# Then run backend: cd backend && ./mvnw spring-boot:run
# And frontend: cd frontend && npm ci && npx ng serve
```

## What It Does

* **Connect** — Pick a Kafka cluster configured on the server (plaintext, SASL or SSL — MSK, Confluent Cloud, Aiven, self-hosted). See [configuration](docs/configuration.md).
* **Browse** — Page through a DLQ partition by partition, without joining a consumer group or committing offsets. Avro and JSON Schema values are decoded through your Schema Registry; other binary values are shown as base64.
* **Transform** — Write a JSONata expression and preview the result against real messages. Avro values are re-encoded with the schema they were written with.
* **Redrive** — Republish selected messages (key and headers kept), or a whole partition or offset range as a background **job** with an optional filter and a **dry run** first. Every message is recorded in PostgreSQL, so retrying never sends a message twice to the same target (see [delivery guarantees](docs/security.md#redrive-mode)).
* **Roles** — Sign-in required; viewers can look, operators can redrive. See [users and roles](docs/configuration.md#users-and-roles).
* **Audit** — Browse, preview, redrive, job and template actions are recorded with the signed-in user, counts and the expression used.

## Architecture

```text
┌───────────────────────────────────────────────────┐
│               Angular 21 dashboard                │
│  Connect │ Browse │ Transform │ Jobs │ Audit      │
└─────────────────────────┬─────────────────────────┘
                          │ REST + SSE, HTTP Basic (nginx in Docker)
┌─────────────────────────▼─────────────────────────┐
│                Spring Boot 3 API                  │
│  JSONata (sandboxed) │ Avro/JSON Schema codec     │
│  Redrive + jobs      │ Idempotency │ Audit │ Roles │
└───┬──────────────────────┬───────────────┬────────┘
    │ assign()+seek()       │ GET schema    │ JDBC (Flyway)
    │ idempotent producer   │ by id         │
┌───▼──────────────┐ ┌──────▼──────────┐ ┌──▼──────────────┐
│ Kafka clusters   │ │ Schema Registry │ │ PostgreSQL      │
│ (configured on   │ │ (optional, per  │ │ redrive_log,    │
│ the server)      │ │ cluster)        │ │ redrive_job,    │
│                  │ │                 │ │ templates, audit│
└──────────────────┘ └─────────────────┘ └─────────────────┘
```

## Limitations

* **Protobuf** values are recognised but not decoded: they can be browsed as base64 and redriven unchanged, not transformed.
* A transform cannot change an Avro message's schema: the result is encoded with the schema the message was written with, and fields that schema doesn't have are rejected.
* Delivery is **at-least-once** in one narrow case (the backend dies between Kafka's ack and the database update); every redriven record carries a `dlq-revive-origin` header for de-duplication.
* Run **one backend instance**: redrive jobs run inside the backend process, and a restarted backend marks jobs it was running as interrupted (retrying them is safe).
* Users are configured in YAML/environment (HTTP Basic). There is no SSO/OIDC yet; put TLS in front of it before exposing it beyond localhost.
* Only message values are transformed; keys and headers are kept as they are (DLQ error headers are dropped).

## Documentation

* [Getting started](docs/getting-started.md) — local setup, sample data, API endpoints
* [Configuration](docs/configuration.md) — clusters, SASL/SSL, Schema Registry, users and roles, limits
* [Security model](docs/security.md) — JSONata sandboxing, read-only browsing, redrive guarantees
* [Changelog](CHANGELOG.md)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines, architecture rules, and code quality standards.

## License

MIT

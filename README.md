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
* **Browse** — View stuck DLQ messages with paginated, memory-safe browsing.
* **Transform** — Write JSONata expressions to map old schema to new schema seamlessly.
* **Preview** — See before/after JSON side by side before committing changes.
* **Redrive** — Safely replay corrected messages to the target topic with built-in idempotency constraints.
* **Audit** — Every action is strictly logged to PostgreSQL with full traceability and session monitoring.

## Architecture

```text
┌──────────────────────────────────────────┐
│         Angular 21 Dashboard             │
│  Connect │ Browse │ Transform │ Audit    │
└──────────────────┬───────────────────────┘
                   │ REST + SSE (paginated)
┌──────────────────▼───────────────────────┐
│         Spring Boot 3 API                │
│  JSONata Engine │ Idempotency │ Audit    │
└────┬──────────────────┬──────────┬───────┘
     │ assign()+seek()  │          │
┌────▼────┐    ┌────────▼──┐  ┌───▼────────┐
│ Kafka   │    │ Schema    │  │ PostgreSQL │
│ DLQ     │    │ Registry  │  │ redrive_log│
│ Topics  │    │ (v1.1)    │  │ templates  │
└─────────┘    └───────────┘  └────────────┘
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines, architecture rules, and code quality standards.

## License

MIT

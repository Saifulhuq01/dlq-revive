# Security Model — DLQ Revive

## Transformation Security

DLQ Revive uses **JSONata** exclusively for message transformations.

### Why JSONata (and NOT Groovy/JavaScript)

| | JSONata | Groovy | JavaScript eval() |
|---|---------|--------|-------------------|
| System access | ❌ None | ✅ Full | ✅ Full |
| File access | ❌ None | ✅ Full | ✅ Full |
| Network access | ❌ None | ✅ Full | ✅ Full |
| Code-execution (RCE) risk | ❌ None known | 🔴 CRITICAL | 🔴 CRITICAL |
| Turing-complete | ⚠️ Yes (recursive functions) | ✅ Yes | ✅ Yes |
| Bounded by DLQ Revive | ✅ 2 s timeout, max depth 200 | — | — |

JSONata is a JSON query and transformation language. It cannot:
- Execute system commands
- Read/write files
- Make network requests
- Access environment variables
- Import libraries

It **can** loop forever or recurse deeply through user-defined recursive functions
(e.g. `($f := function($x) { $f($x) }; $f(1))`). DLQ Revive therefore evaluates every
expression — previews and redrives — with a **2-second timeout** and a **maximum call
depth of 200**. An expression that exceeds either limit fails with a clear error; it
cannot hang a request thread or crash the backend.

## Kafka Consumer Security

### View Mode (Browsing DLQ)
- Uses `consumer.assign()` + `consumer.seek()` — does NOT join consumer groups
- Never calls `commitSync()` or `commitAsync()`
- Cannot interfere with production consumers
- Read-only: no state is modified on the Kafka cluster

### Redrive Mode
- Only activated by explicit user confirmation
- The client sends only message **coordinates** (topic, partition, offset). The server
  re-reads each original record from Kafka and republishes it — nothing a client sends
  is produced verbatim, and binary payloads (Avro, Protobuf, ...) are copied byte-for-byte
  when no transform is given
- The original key and headers are kept; DLQ failure headers (`kafka_dlt-*` from Spring Kafka,
  `__connect.errors.*` from Kafka Connect) are dropped
- Every message is claimed in `redrive_log` (key: source topic **and its Kafka topic ID**,
  partition, offset, target topic) before producing. The topic ID means a deleted-and-recreated
  topic — whose offsets restart at 0 — is never confused with the old one
- Each claim is committed immediately and moves `PENDING → DONE` after Kafka acknowledges the send, or `PENDING → FAILED` so it can be retried
- A message already `DONE` for a target topic is never redriven to it again; concurrent redrives of the same message are safe
- Delivery is **at-least-once**: if a pod dies after Kafka acknowledges a send but before the row is marked `DONE`, that message is retried after a 5-minute stale window. Every redriven record carries a `dlq-revive-origin: <topic>/<partition>/<offset>` header so consumers can de-duplicate
- Producer uses `acks=all` with idempotence enabled, and bounded timeouts so an unreachable cluster fails in seconds
- Messages that fail (deleted by retention, bad transform, send error) are reported back with a reason

### Redrive Jobs
- A job is a redrive of a whole partition or offset range that runs in the backend. Every
  message goes through the same claim → produce → mark path as an interactive redrive, so the
  guarantees above apply per message, and retrying a cancelled, failed or interrupted job only
  redrives what is missing
- A dry run reads and transforms but never produces, and does not claim anything
- Starting, cancelling and retrying jobs needs `OPERATOR`; jobs are audited with their filter,
  expression and counts

## Schema Registry

- Registry URLs and credentials come only from server configuration, like Kafka clusters;
  clients cannot point the backend at another URL. Only `http(s)` URLs are accepted, and
  redirects are not followed
- DLQ Revive only calls `GET /schemas/ids/{id}`; it never registers or changes schemas
- `basic-auth-user-info` is never logged or returned by the API

## Data Security

- No API keys or secrets in code — use environment variables
- PostgreSQL credentials via `DB_USERNAME` / `DB_PASSWORD` env vars
- No data leaves the user's infrastructure (self-hosted)
- Every API call is authenticated (HTTP Basic, stateless) and authorized by role:
  `VIEWER` can browse and preview, `OPERATOR` can also redrive, run redrive jobs and manage templates
  (see [configuration.md](configuration.md#users-and-roles))
- The audit trail records the authenticated user — never a client-supplied name — for every
  browse, preview, redrive (with produced / skipped / failed counts and the expression used)
  and template change
- Clients choose a Kafka cluster by name from a server-side list; they cannot make the backend
  connect to arbitrary addresses
- Docker Compose binds every port to `127.0.0.1`

## Reporting Vulnerabilities

If you discover a security vulnerability, **do NOT open a public GitHub issue**.

Report it privately through GitHub:
[Security → Report a vulnerability](https://github.com/Saifulhuq01/dlq-revive/security/advisories/new).

We will respond within 48 hours and coordinate disclosure.

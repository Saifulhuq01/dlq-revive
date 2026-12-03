# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added
- **Bulk redrive**: select messages across pages and partitions and redrive them together.
- **Redrive jobs** (`/dlq/jobs`, Jobs page): a whole topic, some partitions or an offset range,
  with an optional JSONata filter, a dry run with before/after samples, progress, cancel and
  retry. Retrying only redrives what is missing.
- **Avro and JSON Schema** support through a per-cluster Schema Registry: values are decoded for
  browsing, filters and transforms, and transformed Avro is re-encoded with the original schema.
  Protobuf is recognised (shown as base64, redriven unchanged). Optional `schema-registry`
  Compose profile.
- **Multiple Kafka clusters** configured on the server, including SASL and SSL (MSK, Confluent
  Cloud, Aiven); the UI picks a cluster by name.
- **Authentication and roles** (VIEWER / OPERATOR / ADMIN, HTTP Basic); the audit trail and the
  redrive log record the signed-in user.
- Partition picker and offset-based paging in Browse.
- Template validation and deletion (author or admin); templates are a shared library.
- Configurable limits: `dlq-revive.limits.*` (messages per request, per job, job threads, templates).
- Flyway database migrations; RFC 7807 problem responses with the field that failed validation.
- Dockerfiles that build from a fresh clone, nginx in front of the frontend, Maven wrapper, CI for backend and frontend.

### Changed
- Redrive re-reads each original record from Kafka by coordinates and republishes its exact key,
  value bytes and headers (minus DLQ error headers), adding a `dlq-revive-origin` header. Clients
  no longer send message contents.
- Idempotency is keyed by source topic **and topic ID**, partition, offset and target topic, with
  a `PENDING → DONE / FAILED` state machine that commits each claim immediately.
- JSONata evaluation has a 2-second timeout and a maximum call depth of 200.
- Single-node KRaft Kafka in Compose; topic auto-creation is off, so a typo in a target topic
  fails instead of creating a topic. All Compose ports are bound to 127.0.0.1.

### Removed
- The hard-coded "free tier" limits (100 messages per redrive, 1 template) and their pricing link.

### Removed (API)
- `GET /dlq/{topic}/messages/stream` (unused by the UI; it kept a consumer thread per open tab).

### Fixed
- Browsing a topic with null header values, more than one partition, or a `fromOffset` past the
  end; Load More no longer repeats or skips messages.
- Binary values (Avro, Protobuf, ...) were mangled through UTF-8 strings on redrive; they are now
  copied byte-for-byte when no transform is given.
- Redrive reports a reason for each message that fails (missing offset, tombstone with a
  transform, bad transform, send error); an unreachable cluster is a 502/504, not a 500.

## Week 1
- Kafka connector, DLQ reader, paginated REST API, audit logging.

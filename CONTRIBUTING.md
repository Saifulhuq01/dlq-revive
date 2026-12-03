# Contributing to DLQ Revive

Thank you for your interest in contributing to DLQ Revive!

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/YOUR_USERNAME/dlq-revive.git`
3. Create a feature branch: `git checkout -b feat/your-feature`
4. Make your changes
5. Run tests: `cd backend && ./mvnw test` and `cd frontend && npx ng test --watch=false`
6. Commit: `git commit -m "feat: describe your change"`
7. Push: `git push origin feat/your-feature`
8. Open a Pull Request

## Architecture Rules (Non-Negotiable)

Before contributing code, you **must** understand these rules. PRs violating them will be rejected immediately:

### 1. JSONata Only for Transformations
- **NEVER** use Groovy, JavaScript `eval()`, or any Turing-complete language for user-provided transformations
- Use `JsonataEngine.transform(json, expression)` — it parses with JSONata4Java and evaluates with a timeout and depth limit; never call `Expressions.evaluate` without them
- Why: Groovy/JS = Remote Code Execution vulnerability as a feature

### 2. Paginated Kafka Reads
- **NEVER** load all messages from a topic into memory
- API enforces `limit` parameter (max 100)
- Use `consumer.seek(partition, fromOffset)` and stop after `limit` records
- Redrive jobs stream: poll a batch, process it, move on — never collect a partition in a list

### 3. Idempotent Redrives
- Before producing any message: claim it in `redrive_log` via `IdempotencyGuard.claim()` (key: source topic and its topic ID, partition, offset, target topic). Interactive redrives and jobs both go through `RedriveEngine.redriveOne`
- Not `CLAIMED` → skip. Claimed → produce, wait for the ack, then `markDone()`; on any failure `markFailed()` so it can be retried
- **Never** wrap a redrive batch in one `@Transactional` — claims must commit immediately, or a crash mid-batch rolls them back and the retry produces duplicates
- Semantics are at-least-once; the `dlq-revive-origin` header lets consumers de-duplicate

### 4. No subscribe() in View Mode
- View mode uses `consumer.assign()` + `consumer.seek()` ONLY
- **NEVER** call `subscribe()`, `commitSync()`, or `commitAsync()` in view mode
- These steal partitions and corrupt consumer group state

### 5. Code Quality
- No `@SuppressWarnings("unchecked")`
- No `System.out.println` — use SLF4J
- All Kafka consumers wrapped in try-finally for `close()`
- Database writes that must be atomic together use `@Transactional` — but never around redrive claims (rule 3)
- Error responses use RFC 7807 ProblemDetail format

## What Belongs Here (and What Doesn't)

| ✅ Belongs in this repo | ❌ Does NOT belong |
|------------------------|-------------------|
| Kafka connection/read (any SASL/SSL setup) | SSO/SAML code |
| JSONata transformation | Billing |
| Redrive: selected messages and background jobs | Multi-tenancy |
| Schema Registry decoding (Avro, JSON Schema) | Terraform/K8s |
| Idempotency guard | |
| Users and roles (VIEWER / OPERATOR / ADMIN) | |
| Audit logging | |
| Docker Compose setup | |

Enterprise and SaaS features are maintained in a separate private repository.

## Reporting Issues

- Use GitHub Issues
- Include: Kafka version, Spring Boot version, steps to reproduce
- For security vulnerabilities: report them privately through
  [GitHub security advisories](https://github.com/Saifulhuq01/dlq-revive/security/advisories/new) (do NOT open a public issue)

## Code of Conduct

Be respectful. Be constructive. Focus on the code, not the person.

# FlowForge

[![build-and-unit](https://github.com/MelihOzaslan01/flowforge/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/MelihOzaslan01/flowforge/actions/workflows/ci.yml)
[![integration](https://github.com/MelihOzaslan01/flowforge/actions/workflows/integration.yml/badge.svg)](https://github.com/MelihOzaslan01/flowforge/actions/workflows/integration.yml)

> **Distributed Job Orchestration Platform** — a from-scratch implementation of Kafka, the Outbox Pattern, choreography Sagas, and Kubernetes-based failover in .NET 9.
>
> I previously designed and ran a production orchestrator on a single-server, SQL-backed queue (80+ RPA bots). FlowForge is my redesign of the **same problem for distributed scale** — built to learn the trade-offs by living them, not by reading about them.

## What it demonstrates

| Concern | How it's solved here |
|---|---|
| Reliable messaging | Kafka (KRaft), key=`runId` for per-run ordering |
| Dual-write problem | Transactional **Outbox** + background publisher |
| Duplicate delivery | **Inbox** table → idempotent consumers (at-least-once, safe) |
| Multi-step failure | **Choreography Saga** with reverse compensation chain |
| Worker crash | Consumer-group rebalancing + heartbeat-based zombie recovery |
| Searchable history | Structured logs → Elasticsearch (monthly indices) |
| Operations | Logs-first observability with structured worker logs → Elasticsearch + Kibana |
| Scale | Kubernetes HPA (2→6 workers under load) |
| Confidence | xUnit + **Testcontainers** integration tests (real Kafka & Postgres in tests) |

## Architecture

```mermaid
flowchart LR
    User["Dashboard / REST client"] -->|HTTP| ControlPlane["ControlPlane API\n.NET 9 + Blazor"]
    ControlPlane -->|transactional write| ControlDb[("PostgreSQL\ncontrol_db")]
    ControlPlane -->|OutboxPublisher| Kafka["Kafka KRaft\nflowforge.job.events"]
    Kafka -->|consumer group: flowforge-workers| Worker["Worker replicas\nretry + DLQ + saga"]
    Worker -->|transactional write| WorkerDb[("PostgreSQL\nworker_db\ninbox + outbox")]
    Worker -->|OutboxPublisher| Kafka
    Kafka -->|projection group| ControlPlane
    Worker -->|structured logs| LogTopic["Kafka\nflowforge.job.logs"]
    LogTopic -->|bulk indexing| LogIndexer["LogIndexer"]
    LogIndexer --> Elasticsearch[("Elasticsearch\nflowforge-logs-*")]
    Elasticsearch --> Kibana["Kibana timeline"]
    Worker -.->|HPA + pod kill demo| K8s["k3d / Kubernetes"]
```

The key ordering rule is simple and deliberate: **work + inbox + outbox commit first, Kafka offset commit last**. That gives FlowForge at-least-once delivery without pretending to be exactly-once; duplicate delivery is handled by the inbox table and idempotent step execution.

Architecture decision records:

- [ADR-001 — Choreography vs. orchestration sagas](docs/adr/001-choreography-vs-orchestration-sagas.md)
- [ADR-002 — Outbox vs. direct publish](docs/adr/002-outbox-vs-direct-publish.md)
- [ADR-003 — SQL-backed queue vs. Kafka: what changes at which scale](docs/adr/003-sql-backed-queue-vs-kafka.md)

## Failover Demo

Run the live demo against the k3d cluster from [`k8s/README-k8s.md`](k8s/README-k8s.md): `scripts/chaos-pod-kill.sh`

Expected result: a worker pod is deleted while step 2 is running, Kafka rebalances the partition, and the run ends as either `Completed` or `Failed` with the reverse compensation chain fully recorded.

## Quick start

```bash
docker compose up -d --build
./scripts/smoke.sh          # triggers a run, waits for Completed
# Kafka UI → http://localhost:8080 | API/Swagger → http://localhost:5000
# Kibana → http://localhost:5601 | Elasticsearch → http://localhost:9200
```

## Step types

Each step's `stepType` is handled by an `IStepHandler` registered in the worker
(`src/FlowForge.Worker/Steps`). Adding a step type means adding a handler; the
consumer, retry, DLQ and saga code do not change. Unknown types and invalid
configs are rejected by `POST /api/jobs` with a 400.

| Step type | What it does |
|---|---|
| `ExtractData`, `TransformData`, `GenerateReport`, `NotifyUsers` | Simulated work (`duration_ms`, `chaos_fail_rate`) for exercising retries, DLQ and compensation. |
| `HttpRequest` | Calls an external HTTP API, with an optional compensating request. |

`HttpRequest` config:

```json
{
  "method": "POST",
  "url": "https://api.example.com/orders",
  "headers": { "X-Source": "flowforge" },
  "body": { "orderId": 42 },
  "timeout_ms": 30000,
  "expected_status": [200, 201],
  "compensate": { "method": "DELETE", "url": "https://api.example.com/orders/42" }
}
```

Only `url` is required. Defaults: `GET`, 30 s timeout (max 5 min), any 2xx counts as success.

- **Idempotency:** every request carries `Idempotency-Key: {runId}:{stepNo}`
  (`…:compensate` for the undo call), because delivery is at-least-once and
  a step can be sent twice. A key set in `headers` takes precedence.
- **Retries:** 5xx, 408, 429, network errors and timeouts are retried with the
  step's `maxRetries`. Other 4xx, 3xx and invalid configs fail at once and start
  compensation; retrying cannot change their outcome.
- **Compensation:** if the run fails later, the `compensate` request is sent;
  without one the step is treated as needing no undo.
- **Outbound allow-list:** the worker only calls hosts listed in
  `Steps:Http:AllowedHosts` (`api.example.com`, `*.example.com` or `*`). The
  list is empty by default, so every host is denied until you add it. Redirects
  are not followed. This matters because the API has no authentication: without
  the list, anyone who can create a job could make workers call internal
  endpoints. Docker Compose and k8s allow `controlplane`, which the seeded
  `http-health-check` job calls:

```bash
curl -X POST http://localhost:5000/api/jobs/http-health-check/run
```

## Searching logs in Kibana

After `docker compose up -d --build` and a successful smoke run, open Kibana at
`http://localhost:5601`. Create a data view from **Stack Management → Data Views**
with:

- Name: `FlowForge Logs`
- Index pattern: `flowforge-logs-*`
- Timestamp field: `timestamp`

Example KQL queries in Discover:

```text
runId : "014b84f8-8b30-484d-b1d5-ca131f7b4e41"
```

```text
level : "Error" or message : "compensated"
```

## Tests

FlowForge keeps tests close to the reliability promises it makes:

| Command | What it proves |
|---|---|
| `dotnet build ./flowforge.sln -warnaserror` | The whole solution builds cleanly with warnings treated as errors. |
| `dotnet test ./tests/FlowForge.UnitTests/FlowForge.UnitTests.csproj --no-build` | Contract serialization, retry behavior, DLQ payloads, compensation chain logic, and worker log payloads stay stable. |
| `dotnet test ./tests/FlowForge.IntegrationTests/FlowForge.IntegrationTests.csproj --no-build` | Real Kafka + PostgreSQL flows work through Testcontainers. |
| `docker compose up -d --build && ./scripts/smoke.sh` | A local end-to-end run reaches `Completed`. |
| `./scripts/chaos-pod-kill.sh` | Kubernetes failover survives a worker pod deletion during a running step. |

Critical integration tests:

- `Outbox_event_survives_kafka_downtime`
- `Duplicate_message_is_processed_exactly_once`
- `Failed_step_triggers_full_compensation_chain`

## Design docs

See [`docs/architecture.md`](docs/architecture.md) for the full design. The accepted ADR set in [`docs/adr/`](docs/adr) captures the three decisions that shape the system:

- [ADR-001 — Choreography vs. orchestration sagas](docs/adr/001-choreography-vs-orchestration-sagas.md)
- [ADR-002 — Outbox vs. direct publish](docs/adr/002-outbox-vs-direct-publish.md)
- [ADR-003 — SQL-backed queue vs. Kafka: what changes at which scale](docs/adr/003-sql-backed-queue-vs-kafka.md)

## Project status

Current status: Phase 5 is complete and the project is ready at tag `v0.5`.
The runtime path is implemented through Kafka, Outbox, retry/DLQ, saga
compensation, Elasticsearch indexing, Kubernetes manifests, HPA, failover
scripts, CI, README polish, and ADRs.

Development was AI-assisted under a strict protocol: a phased task backlog,
an append-only progress log, and a decision record for every deviation from the
design. The decisions that shaped the system are published as the ADRs above;
each commit references its task (`type(scope): message (task X.Y)`).

**Deliberately out of scope:** authentication, exactly-once semantics
(at-least-once + idempotency is the honest model), schema registry,
metrics/tracing — logs-first observability via Elasticsearch was chosen for this run-based workload.

## License

MIT

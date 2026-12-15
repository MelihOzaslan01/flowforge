# ADR-004 - Tracing and Metrics Alongside Logs

Status: Accepted  
Date: 2026-12-15  
Supersedes: the "metrics/tracing out of scope" note in the README (v0.5)

## Context

Up to v0.5, FlowForge was observable through structured worker logs only: every step attempt published a log event to `flowforge.job.logs`, the LogIndexer bulk-indexed it into Elasticsearch, and Kibana searched it by `runId`. The README listed metrics and tracing as deliberately out of scope, on the grounds that a run-based workload is best explained by its log timeline.

Two changes made that position too narrow:

1. **Steps now do real work.** Phase 6 added `HttpRequest` steps that call external APIs. When one is slow or fails, the question is no longer only "what happened in this run" but "where did the time go across services". That includes the called API, which a FlowForge log line cannot see into.
2. **A choreography saga has no single place to look.** A run hops between the ControlPlane, the outbox, Kafka and any of the worker replicas, and each step is picked up by whichever worker owns the partition. Logs can be filtered by `runId`, but they do not show causality (which event triggered which step), how long an event waited in the outbox or in Kafka, or what retry and compensation did to the critical path.

The event envelope already had a `TraceParent` field, reserved in the original design (architecture §9) but never populated.

## Decision

Add OpenTelemetry tracing and metrics **next to** the existing logs, not instead of them.

- **Trace context travels in the event envelope.** `EventEnvelope.From` stamps the current W3C activity into `TraceParent`. The envelope is what the outbox row stores and what Kafka carries, so context survives the database round-trip and any amount of time in the outbox. Every consumer (worker, outbox publisher, ControlPlane projection) starts its span from the envelope's `TraceParent`. As a result, one run is one trace across all services, retries and compensations. `HttpRequest` steps forward `traceparent` to the called API through the instrumented `HttpClient`.
- **Kafka headers were not used for propagation.** The outbox publisher produces long after the transaction that created the event, and the envelope is already the unit that is stored, published and deduplicated. One carrier is simpler than keeping headers and envelope in sync.
- **A small, domain-specific metric set:** `flowforge.steps` and `flowforge.step.duration` (by `step_type` and `outcome`), `flowforge.runs` (by final `status`, counted only on the status transition so redelivery does not double count) and the `flowforge.outbox.pending` gauge. The last one is specific to this architecture: it is the number of events committed but not yet in Kafka, and it is the first signal that Kafka is unreachable.
- **Opt-in at runtime.** Telemetry is registered only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Tests and the k8s manifests run without it. Docker Compose points at a `grafana/otel-lgtm` container behind the `observability` profile, because it needs about 1 GB of RAM on top of Elasticsearch and Kibana.
- **Logs stay the record of what happened.** Worker logs gain `traceId` and `spanId`, so a log line found in Kibana opens as its trace in Grafana and the other way round.

## Consequences

- One trace shows the whole saga: the outbox wait (gap between the span that wrote an event and its `publish` span), Kafka and partition queueing (gap between `publish` and `process`), each attempt, the failure, and the reverse compensation chain, with the worker instance on every span.
- Npgsql is deliberately not traced. Outbox publishers poll twice a second in every process, and each poll would become its own root trace.
- Spans from runs started before an upgrade, and `StepFailed` events written by `ZombieStepCleaner` (which runs outside any consumed message), start new traces. The zombie cleaner can be linked to the original run later by storing the trace context on `job_step_runs`.
- OpenTelemetry is pinned to 1.20.x, the last line that supports `net9.0`. Moving to .NET 10 LTS lifts that pin.

## Alternatives Considered

**Keep logs only.** Rejected for the reasons in Context. Reconstructing causality and queueing time from timestamps across replicas is possible, but it is the work a trace already does.

**Prometheus scraping plus Jaeger.** Rejected for this project. That is two or three more containers and a scrape configuration. `otel-lgtm` takes OTLP for both signals in one container and comes with Grafana, Tempo and Prometheus already wired together, which fits a local demo stack. Production would use a Collector and separate backends; the services would not change, because they only speak OTLP.

**Trace context in Kafka headers.** Rejected as described in Decision.

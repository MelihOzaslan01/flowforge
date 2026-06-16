# ADR-002 - Outbox vs. Direct Publish

Status: Accepted  
Date: 2026-06-12

## Context

FlowForge changes durable database state and publishes Kafka events in the same logical operation. A run is scheduled in `control_db`, a worker records step progress in `worker_db`, and saga events move the pipeline forward through Kafka. Those are not a single transactional system. If the code writes to PostgreSQL and then directly produces to Kafka, a crash between the two actions can leave the system permanently inconsistent.

This is the dual-write problem in the smallest form: the database commit can succeed while the Kafka produce is lost, or the Kafka produce can succeed while the database state is not committed.

## Decision

FlowForge uses a transactional outbox plus a background publisher. The application writes business state and an `outbox_messages` row in the same PostgreSQL transaction. A hosted publisher polls unpublished rows using the partial index on `published_at IS NULL`, publishes to Kafka with the aggregate id as the key, then marks the row as published.

The publisher uses the fail-fast batch behavior recorded in `.ai/DECISIONS.md` as D-001. If one publish fails, the batch stops, the failed row remains unpublished, and ordering for the same aggregate is protected instead of skipping ahead. DLQ copies also go through the outbox as recorded in D-003, so retry exhaustion and the corresponding `StepFailed` event are durably coupled.

## Consequences

The system is explicitly at-least-once. A message may be published more than once if the publisher sends to Kafka and crashes before marking the row as published. Consumers therefore use inbox/idempotency tables and commit Kafka offsets only after their local transaction succeeds.

This adds a table, a polling service, and cleanup/monitoring concerns, but it removes the more dangerous failure mode: an event required for saga progression disappearing after a successful database commit. The extra machinery is visible in the code because reliability is part of the project, not hidden infrastructure.

## Alternatives Considered

Direct Kafka produce from the Worker or ControlPlane was rejected. It is simpler in the happy path, but it creates a crash window where the database says a run or step changed and Kafka never receives the event that should advance the saga.

Kafka transactions were also not used. They would not make PostgreSQL and Kafka one atomic resource, and they would add conceptual weight beyond the project's at-least-once plus idempotency model.

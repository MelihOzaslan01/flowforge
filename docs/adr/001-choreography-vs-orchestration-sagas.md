# ADR-001 - Choreography vs. Orchestration Sagas

Status: Accepted  
Date: 2026-06-12

## Context

FlowForge runs a four-step job pipeline: extract data, transform data, generate a report, and notify users. Each step publishes an event when it completes or fails, and the next step reacts to that event. The workflow has to survive duplicate delivery, worker crashes, and partial failure without hiding the actual distributed-system mechanics behind a large framework.

The central design question was whether to make one component own the whole saga state machine, or let each step advance the workflow by publishing and consuming events. The project is intentionally small enough to understand end to end, but realistic enough to show the trade-offs of distributed coordination.

## Decision

FlowForge uses choreography sagas. `JobRunRequested`, `StepCompleted`, `StepFailed`, `CompensateStep`, `StepCompensated`, `JobRunCompleted`, and `JobRunFailed` events move the run forward. A worker consumes the current event, performs its local transaction, writes inbox/outbox state, and publishes the next event through the outbox.

This avoids a central saga orchestrator service and avoids making one process a runtime single point of failure for all run progression. Flow visibility is handled outside the control path: the ControlPlane projection shows run state, the dashboard shows step timeline data, and Elasticsearch/Kibana provides the event/log timeline for a run.

## Consequences

The runtime path stays small: ControlPlane, Worker, LogIndexer, PostgreSQL, Kafka, and Elasticsearch. There is no separate state-machine service to deploy, recover, or scale.

The cost is that the flow is less obvious from one source file. You understand the saga by reading event handlers and the event contract, not by opening a single orchestrator class. FlowForge accepts that trade-off because the whole point of the project is to expose event-driven coordination rather than abstract it away. The dashboard and Elasticsearch timeline are part of the design, not a cosmetic add-on.

If the number of job types, branches, timers, manual interventions, or compensation variants grows significantly, this decision should be reopened. At that point, a dedicated orchestration model may be worth the central state it introduces.

## Alternatives Considered

Orchestration with a saga state machine, for example MassTransit Saga, was considered and rejected for this scale. It would make the control flow easier to inspect in one place, but it would also add a central state owner, another framework surface, and more operational weight than this four-step pipeline needs.

Keeping the flow inside ControlPlane was also rejected. It would couple job execution to the API process and weaken the demonstration of independent workers reacting to events.

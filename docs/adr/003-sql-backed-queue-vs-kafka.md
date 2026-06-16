# ADR-003 - SQL-Backed Queue vs. Kafka: What Changes at Which Scale

Status: Accepted  
Date: 2026-06-12

## Context

Before FlowForge, I operated a production orchestrator built around a SQL-backed queue and a single control plane for 80+ bots. At that scale, SQL queueing was the right decision. There was one main consumer path, the infrastructure was simple, the operational burden was low, and the team could reason about state with familiar database tools.

FlowForge is the same family of problem under a different scale assumption. The pipeline is not just a single queue feeding a single executor. It has saga consumers, ControlPlane projections, structured log indexing, and future consumers such as alerting or archival. The design needs fan-out, partitioned parallelism, replay, and looser coupling between producers and consumers.

## Decision

FlowForge uses Kafka as the event backbone. Events are keyed by `runId`, so one run keeps partition-local ordering while different runs can be processed in parallel. The same event stream can feed workers, projections, and indexing without making the producer know every downstream use case.

This is not a claim that Kafka is always better than a SQL queue. It is the choice that fits this project once the number of independent consumers and the need for replayable event history become central to the architecture.

## Consequences

Kafka gives FlowForge pub/sub fan-out, producer-consumer decoupling, offset replay, and partitioned ordering/scale. A failed or redesigned projection can consume from an earlier offset. A log indexer can be added without changing the worker. More worker replicas can share partitions while preserving order within a run.

The price is real. Kafka brings broker operations, advertised listener pitfalls, topic and partition design, consumer offsets, group rebalancing, and a new class of local-development failure modes. FlowForge keeps that cost visible in compose, Kubernetes manifests, and tests because those operational details are part of the learning target.

My rule of thumb from this project: a SQL-backed queue remains a good default when there is one main consumer, moderate throughput, and the team wants minimal infrastructure. Kafka starts to make sense when there are three or more independent consumers, when event/log volume begins to strain SQL polling and retention, or when replay and fan-out become product requirements rather than nice-to-have features.

## Alternatives Considered

Staying with a SQL-backed queue was rejected for FlowForge because the project deliberately exercises multi-consumer event streams and partitioned processing. A SQL queue could still run the four job steps, but it would make projections, log indexing, replay, and consumer independence feel bolted on.

Using a higher-level workflow platform was also out of scope. The point here is to compare the queueing and messaging trade-off directly, with the implementation mechanics visible.

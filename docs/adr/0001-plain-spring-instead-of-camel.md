# 1. Plain Spring instead of Camel

## Status

Accepted, 2026-12-24

## Context

This change covers five services that use Apache Camel: channel, ams-mifosx, mm-gsma, bulk-processor and zeebe-ops (in data-pipeline).
Developers who work on them do not know Camel. Most routes are straight-line code: set a value, call a URL, check the
status, complete the job.

## Decision

The five services drop Camel and become ordinary Spring Boot applications, with services, controllers and HTTP clients.
One shared class in core, `StepHandler`, turns a workflow step's result or exception into the answer to Zeebe. A step is a
plain Java method.

## Consequences

- Readers need to know Java and Spring, not Camel.
- The retry rule exists once and is tested once.
- Five services now depend on a new class in core.
- Core keeps its Camel helper classes for now, because connectors outside this change still use them.

## Rejected

- Camunda's `@JobWorker` annotations. The Spring Zeebe starter creates workers from annotated methods, which is the least
  worker code. But ams-mifosx creates one worker per bank at start-up (`payee-quote-<bank>`), which fixed annotations do
  not express. The retry rule would still need its own class.
- Spring Integration. It is the closest one-to-one replacement for Camel. But it is another flow syntax that few developers
  know, which is the problem being solved.

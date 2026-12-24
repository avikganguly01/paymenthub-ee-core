# 2. Steps report failures as exceptions

## Status

Accepted, 2026-12-24

## Context

Camel hides failures from Zeebe. A worker calls `producerTemplate.send(...)`, which never throws. If the route fails, the
exception stays on the Camel exchange and somebody has to look for it. Many workers do not. The job is then handed out
again after it times out without using up a retry, or the workflow is told that the step worked.

## Decision

A step returns the variables the workflow continues with, or it throws. `StepHandler` decides what Zeebe is told. The
table in [How a step fails](../../README.md#how-a-step-fails) says what each exception leads to.

## Consequences

- A step can run more than once, so every money step needs an ID that the receiver recognises.
- One known exception: channel's `VoucherTransferJob` does not use `StepHandler`. An unclear result leaves its claim on the
  transfer ID in place, so another try would only find that claim. It also completes the job before it releases the claim,
  which `StepHandler` cannot do.

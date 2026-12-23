# 2. Steps report failures as exceptions

## Status

Accepted, 2026-12-24

## Context

Camel hides failures from Zeebe. A worker calls `producerTemplate.send(...)`, which never throws. If the route fails, the
exception stays on the Camel exchange and somebody has to look for it. Many workers do not. The job is then handed out
again after it times out without using up a retry, or the workflow is told that the step worked.

## Decision

A step returns the variables the workflow continues with, or it throws. `StepHandler` decides what Zeebe is told.

| What happened | What the step throws | What the workflow sees |
| --- | --- | --- |
| It worked | nothing | The job completes with the returned variables. |
| Network error, timeout, 5xx, 409 "still being processed", an answer we do not recognise, or a bug | any other exception | Zeebe runs the step again: 3 tries in all, 10 seconds and then 60 seconds apart. |
| The other side clearly said no | `TransactionFailedException` | No retry. The job completes on the step's failure branch with `errorCode` and `errorInformation`. |
| Trying again can never help | `CannotRetryException` | Stops for a person (a Zeebe incident). |
| All tries used up, and the step moves no money | | The transaction fails, through the same failure branch. |
| All tries used up on a money step, without a clear answer | | Stops for a person. The money may have moved. |

A step without a failure branch stops for a person on every failure that it does not retry, and after its last try.

## Consequences

- A step can run more than once, so every money step needs an ID that the receiver recognises.
- One known exception: channel's `VoucherTransferJob` does not use `StepHandler`. An unclear result leaves its claim on the
  transfer ID in place, so another try would only find that claim. It also completes the job before it releases the claim,
  which `StepHandler` cannot do.

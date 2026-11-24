# Contract provenance — read this first

**Status:** `Proposed`, recording a **gap in the control repository**. Next action:
someone with authority over `aegis-project` creates `contracts/`, or this record
is superseded by a decision not to.

## The problem

`AEGIS-052` instructs this service to implement the proto contract and the event
schemas, and forbids changing a subject or a field. Two independent statements in
`aegis-project` say where those contracts live:

- `coordination/repositories.yaml` — `contracts: [{name: protobuf, path:
  aegis-project/contracts/proto}, {name: events, path: aegis-project/contracts/events}]`
- `docs/REPOSITORY_MAP.md` §4 — the same paths, as the canonical location
- `docs/adr/0003-contract-ownership.md` — "canonical contracts live in
  `aegis-project/contracts/`… One source of truth"

**None of those paths exist in the repository.** Verified 2026-11-24:

```
$ cd aegis-project && ls contracts
ls: contracts: No such file or directory
$ find . -path ./.git -prune -o -type f -name '*.proto' -print
$ 
$ find . -path ./.git -prune -o -type f -name '*.avsc' -print
$ 
```

So the task as written cannot be followed literally: there is no contract to
consume, and there is also no pin to hold (ADR-0003 is `Proposed`, and its own
rule is a tag or commit SHA, never a relative path).

## What was done instead

The shapes were derived from the only authoritative description that does exist,
`aegis-project/docs/architecture/DATA_AND_MESSAGING.md`:

| Contract file | Derived from |
| --- | --- |
| `contracts/proto/aegis/shipment/v1/shipment.proto` | §2 (method names, package, deadline and trace requirements) and §1 (fields) |
| `contracts/events/aegis.shipment.created.v1.json` | §3, row 1 |
| `contracts/events/aegis.shipment.status_changed.v1.json` | §3, row 2 |

Every file carries a provenance header naming this state. Every choice the
design document does **not** state is marked `PROVISIONAL` in place. The
provisional choices are:

| Choice | Why it had to be invented |
| --- | --- |
| `page_size` / `page_token` / `next_page_token` on `ListEvents` | §2 says the timeline is paginated and does not say how |
| `replayed` flag on `CreateShipmentResponse` and `AdvanceStatusResponse` | the edge must answer a duplicate without guessing; behavioural, not contractual |
| `from_status` on `AdvanceStatusResponse` | the edge needs the previous status for its response body |
| Everything on the wire is `string`, timestamps RFC 3339 | avoids inventing `google.protobuf` imports the canonical contract may or may not use |
| JSON Schema rather than Avro | §3 names subjects and payloads, not an encoding; JSON is what NATS carries without a schema registry |

## What this costs, stated plainly

`aegis-api` must not generate its client from this copy. If it does, and the real
contract differs, the two services disagree in a way no test in either repository
can see — exactly the failure ADR-0003 exists to prevent. The REST edge should
wait for the canonical contract or be reviewed against this document.

## When the real contract lands

1. Copy the canonical proto over `contracts/proto/aegis/shipment/v1/shipment.proto`,
   verbatim. Do not merge the two.
2. Copy the canonical event schemas over `contracts/events/`.
3. Record the pinned commit in `aegis-project/coordination/repositories.yaml`.
4. `cargo test --features integration -p shipment-contract` — the contract tests
   compare this service's serialised output against the schemas.
5. Expect the provisional fields to be wrong. That is the point of marking them.

## Why the contract is vendored rather than fetched at build time

ADR-0003 forbids a relative path across repositories at build time, and a
submodule is explicitly rejected. A vendored copy plus an explicit provenance
header is the only option available that still builds offline in CI. The header
is what keeps it honest.

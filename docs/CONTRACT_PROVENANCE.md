# Contract provenance — read this first

**Status:** `Implemented`, superseded in part. **Next action:** re-run
`scripts/verify-contract-pin.sh` after any contract bump.

## The problem is resolved (AEGIS-062)

`aegis-project/contracts/` now exists and is canonical as of 2026-11-25. This
repository no longer resolves its contract against a private copy: it vendors the
canonical files and pins them.

| File | Status |
| --- | --- |
| `contracts/PINNED_CONTRACT` | the `aegis-project` commit and the verified file list |
| `scripts/verify-contract-pin.sh` | recomputes the SHA-256 of each file against that commit and fails on any difference |

The later sections are kept because they record how the shapes were derived and
which choices are still provisional. They are history, not current state.

## Bumping the pin

1. Change the contract in `aegis-project` first (ADR-0003 rule 6: contract,
   producer, consumer, GitOps).
2. Copy the changed files over the vendored copies. Do not merge by hand.
3. Update `commit=` in `contracts/PINNED_CONTRACT` in the same commit.
4. AEGIS_PROJECT_DIR=<clone> ./scripts/verify-contract-pin.sh must print `OK`.
5. `cargo test -p shipment-contract` — the contract tests compare this service's
   serialised output against the event schemas.

Never edit a vendored file without moving the pin.

## Why vendoring plus a checksum, and not something else

ADR-0003 forbids a relative path across repositories (rule 2) and a submodule
(rule 7). Fetching the contract in `build.rs` would make a network call part of
every offline `cargo build`. A published crate is a new trust boundary for three
files. Vendoring plus a pinned commit plus a checksum check is the option that
builds offline, works in CI, and still makes an edited copy visible.

This service **produces** the proto and both event schemas, so its vendored copies
are the input to a contract change, not a follower of one. The check still applies:
a producer whose generated server disagrees with the published contract is exactly
the drift this project forbids.

## Limitation, recorded rather than hidden

The pinned commit `8333673` existed **only in local history** when this pin was
written: `aegis-project` had not been pushed with `contracts/`. The script's
fetch-from-remote route therefore fails today:

```
$ git fetch <origin> 8333673f518ce266792c31f3890edc64c6d37068
fatal: remote error: upload-pack: not our ref 8333673f518ce266792c31f3890edc64c6d37068
```

Only the on-disk route has been run, and only locally. The CI workflow job that
uses the other route is written but has never executed.

## How the shapes were derived (historical)

The shapes were derived from the only authoritative description that existed on
2026-11-24, `aegis-project/docs/architecture/DATA_AND_MESSAGING.md`:

| Contract file | Derived from |
| --- | --- |
| `contracts/proto/aegis/shipment/v1/shipment.proto` | §2 (method names, package, deadline and trace requirements) and §1 (fields) |
| `contracts/events/aegis.shipment.created.v1.json` | §3, row 1 |
| `contracts/events/aegis.shipment.status_changed.v1.json` | §3, row 2 |

Every choice the design document does **not** state is marked `PROVISIONAL` in
place:

| Choice | Why it had to be invented |
| --- | --- |
| `page_size` / `page_token` / `next_page_token` on `ListEvents` | §2 says the timeline is paginated and does not say how |
| `replayed` flag on `CreateShipmentResponse` and `AdvanceStatusResponse` | the edge must answer a duplicate without guessing; behavioural, not contractual |
| `from_status` on `AdvanceStatusResponse` | the edge needs the previous status for its response body |
| Everything on the wire is `string`, timestamps RFC 3339 | avoids inventing `google.protobuf` imports the canonical contract may or may not use |
| JSON Schema rather than Avro | §3 names subjects and payloads, not an encoding; JSON is what NATS carries without a schema registry |

The `PROVISIONAL` markers are now contract-level questions awaiting confirmation,
not one service's local guesses. Resolving them is a contract change under
ADR-0003 rule 6 and is **not** part of AEGIS-062.

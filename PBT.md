# Property-based and fuzz tests

> Fleet rule: `.claude/rules/fleet/property-and-fuzz-testing.md`. Run: `make prop` (rapid, 1000 checks), `make fuzz-smoke` (every `Fuzz*`, 10s each).

## Fuzz targets (Go native fuzzing)

| Target | Package | Contract |
|---|---|---|
| `FuzzParseSkillRequestText` | `internal/adapters/inbound/a2a` | FuzzParseSkillRequestText: any text part either parses into a skill request with a non-empty skill name or is answered as a malformed-request problem; never a panic and never both. |
| `FuzzParsePathId` | `internal/adapters/inbound/a2a` | FuzzParsePathId: the A2A path-id argument is accepted exactly when non-empty. |
| `FuzzParseBacklogURI` | `internal/adapters/inbound/mcp` | FuzzParseBacklogURI: an accepted URI names exactly one non-empty path segment and rebuilds to the same URI, so what a client sends is exactly what was parsed; everything else is an error. |
| `FuzzParsePathId` | `internal/adapters/inbound/mcp` | FuzzParsePathId: a tool argument is accepted exactly when it is non-empty, and an accepted one round-trips through String. |
| `FuzzDecodeJSON` | `internal/adapters/inbound/http` | FuzzDecodeJSON: any request body either decodes (nothing written) or is answered 400 as RFC 7807 problem+json; never a panic. An accepted body starts with one valid JSON value. |
| `FuzzContainsNULAgreesWithJSONStrings` | `internal/adapters/inbound/http` | FuzzContainsNULAgreesWithJSONStrings: containsNUL never panics on any bytes, and for a JSON string it agrees with the string itself (raw NUL byte or the \u0000 escape found; an escaped backslash followed by "u0000" is not a NUL). |
| `FuzzDecodeCursor` | `internal/adapters/inbound/http/page` | FuzzDecodeCursor: any string is either rejected with ErrInvalidCursor or decodes to a position with a non-empty id that re-encodes to a cursor decoding to the same position. |
| `FuzzLimitAndCursorQuery` | `internal/adapters/inbound/http/page` | FuzzLimitAndCursorQuery: any raw query string never panics the query readers, and Limit only ever returns a value inside 1..MaxLimit. |
| `FuzzConsumerHandlersEventData` | `internal/adapters/inbound/kafka` | FuzzConsumerHandlersEventData: a well-formed CloudEvents envelope around ANY data payload never panics a stream handler, and an event type a handler does not act on is ignored (nil). A handler error for a payload it does act on is |
| `FuzzConsumerDispatchRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumerDispatchRawMessage: any bytes on a topic never panic the consumer and never make it return an error; a message that is not a valid CloudEvent is dead-lettered byte-for-byte exactly once and never reaches a handler, a v |
| `FuzzConsumersSettleEventData` | `internal/adapters/inbound/kafka` | FuzzConsumersSettleEventData: a well-formed CloudEvents envelope around ANY data payload never panics a consumer and is always committable (nil); whatever is dead-lettered is the original message, byte-for-byte, at most once. |
| `FuzzConsumersSettleRawMessage` | `internal/adapters/inbound/kafka` | FuzzConsumersSettleRawMessage: any bytes on the topic never panic a consumer and never make it return an error; a message that is not a CloudEvent is skipped, not dead-lettered. |
| `FuzzAnalyticsConsumerHandleMessage` | `internal/adapters/inbound/kafka` | FuzzAnalyticsConsumerHandleMessage: any bytes never panic the projector; the only errors are deterministic poison (not a CloudEvent, undecodable data); and redelivering the same message never projects it a second time. |

## Properties (pgregory.net/rapid)

| Test | Package | Property |
|---|---|---|
| `TestIdempotencyKeyShapeProp` | `internal/adapters/inbound/http` | TestIdempotencyKeyShapeProp: 1..128 printable ASCII characters are valid; an empty key, one longer than 128, or any key holding a control, DEL or non-ASCII character is not. |
| `TestCursorRoundTripProp` | `internal/adapters/inbound/http/page` | TestCursorRoundTripProp: Decode(Encode(p)) == p for every position with a non-empty id. |
| `TestPagesConcatenateToTheFullListProp` | `internal/adapters/inbound/http/page` | TestPagesConcatenateToTheFullListProp: walking a keyset-ordered collection page by page returns every row once, in order, never more than `limit` per page, and ends on a page without a cursor. |
| `TestLimitProp` | `internal/adapters/inbound/http/page` | TestLimitProp: Limit accepts exactly the integers 1..MaxLimit and rejects everything else. |
| `TestWorkUnitLifecycleModelProp` | `internal/domain/workunit` | TestWorkUnitLifecycleModelProp: any command sequence follows Pending -> Released -> Completed (Pending -> Cancelled), with the model's exact errors and timestamps. |
| `TestRehydrateRoundTripProp` | `internal/domain/workunit` | TestRehydrateRoundTripProp: rehydrating a snapshot of a unit's lifecycle gives a unit that refuses and accepts exactly what the original would. |
| `TestParseStateRoundTripProp` | `internal/domain/workunit` | TestParseStateRoundTripProp: every state's name parses back to it; any other string is refused. |
| `TestValidateLineNoProp` | `internal/domain/workunit` | TestValidateLineNoProp: exactly 0..MaxLineNo is accepted. |
| `TestRelocationMoveNormalisationProp` | `internal/domain/workunit` | TestRelocationMoveNormalisationProp: an accepted move has trimmed fields, the shape its kind requires, and never moves a slot onto itself; a refused one reports ErrInvalidRelocationMove or ErrUnknownRelocationKind. |
| `TestReplenishmentMoveProp` | `internal/domain/workunit` | TestReplenishmentMoveProp: an accepted move has a trimmed request id within the limit, distinct bins, a positive quantity and a known priority; ReplenishmentWorkUnitId is injective in the id. |
| `TestLookupProp` | `internal/domain/pathcatalog` | TestLookupProp: against a naive oracle, Lookup returns the definition with the longest matching prefix (case-insensitive; an id matches a prefix only exactly or at a "-" boundary), the first of equals wins, definitions without a p |
| `TestAdmitsProp` | `internal/domain/pathcatalog` | TestAdmitsProp: a definition with no intake restriction admits every source; otherwise exactly the listed ones. |
| `TestWorkPoolModelProp` | `internal/domain/release` | TestWorkPoolModelProp: any sequence of commands leaves the pool in the state the naive model predicts, with the same errors: earliest-CPT-first handout, at-most-once release, the WIP ceiling on release-fed pools (never on flow-fed |
| `TestWorkPoolReleaseOrderProp` | `internal/domain/release` | TestWorkPoolReleaseOrderProp: draining a release-fed pool with room for everything hands the work out in non-decreasing CPT order, each unit exactly once. |
| `TestSetAutomationBindingsProp` | `internal/domain/release` | TestSetAutomationBindingsProp: more than MaxAutomationBindings or any invalid binding is refused and leaves the pool untouched; an accepted list is stored de-duplicated in first-seen order; repeating it reports no change; the gett |
| `TestParseRoundTripProp` | `internal/domain/release` | TestParseRoundTripProp: the persisted forms of FeedMode and entry state parse back to what produced them, and any other string is refused. |
| `TestQuantityProp` | `internal/domain/shared` | TestQuantityProp: a quantity is accepted exactly when non-negative; Add is commutative and has 0 as identity; Subtract is refused exactly when it would go negative and otherwise inverts Add. |
| `TestPathIdProp` | `internal/domain/shared` | TestPathIdProp: a path id is accepted exactly when non-empty and then round-trips; equality is string equality. |
| `TestCPTOrderProp` | `internal/domain/shared` | TestCPTOrderProp: Before is a strict order consistent with Equals. |
| `TestPredecessorsProp` | `internal/domain/relocation` | TestPredecessorsProp: for any valid plan the predecessor relation is a forest: every edge links two distinct in-range moves, the predecessor vacates the slot the move wants, and following predecessors always terminates (no deadloc |
| `TestPlanMovesAreSequencedProp` | `internal/domain/relocation` | TestPlanMovesAreSequencedProp: a plan keeps its moves in input order with consecutive move sequence numbers, and its receipt reports the count; WorkUnitId is injective in (plan, seq). |
| `TestDecideProp` | `internal/domain/relocation` | TestDecideProp: for two distinct plans of one site exactly one supersedes the other (a total order independent of delivery order), a replay of the latest plan is AlreadyApplied, and a site with no plan applies anything. |
| `TestVerdictProp` | `internal/domain/automation` | TestVerdictProp: the verdict holds iff some subsystem is unavailable, or (when the factor is positive) saturated; the first holding subsystem in input order is the one reported; with the factor off, only UNAVAILABLE holds; a held  |
| `TestEnumParsersProp` | `internal/domain/automation` | TestEnumParsersProp: ParseKind and ParseStatus accept exactly their documented spellings and round-trip them. |
| `TestParseModeProp` | `internal/domain/automation` | TestParseModeProp: blank and "off" are off, "observe"/"enforce" parse case- and space-insensitively, anything else is ErrUnknownMode. |
| `TestParseFactorAndBindingProp` | `internal/domain/automation` | TestParseFactorAndBindingProp: ParseFactor never returns a negative, NaN or infinite value; NewBinding accepts exactly a known kind with a non-blank id. |
| `TestLatchesModelProp` | `internal/domain/flowsignal` | per-kind latch model: raise on the rising edge, silent while held, re-raise only after the reassert interval, clear when the condition ends; Due follows the minimum gap |
| `TestPolicyClampsProp` | `internal/domain/flowsignal` | TestPolicyClampsProp: the policy never reports a negative gap or reassert interval. |
| `TestRestorePathLatchesProp` | `internal/domain/flowsignal` | TestRestorePathLatchesProp: restoring ignores latches of unknown kinds and keeps the known ones. |

## Not covered, and why

- `WorkUnit` pick plans / case breaks / transfer legs (only the lifecycle, relocation and replenishment value objects have properties), the use cases, and the HTTP handlers beyond `decodeJSON`, `containsNUL`, pagination and the idempotency-key shape: example, BDD and httptest tests only.
- Postgres adapters, the projector replay and the Kafka testcontainers flows: the integration tests cover them; Docker was not available locally, so `make integration` was not run here.
- Kafka consumers are fuzzed against the in-memory repositories and the real use cases (not fakes), because their contract here is dead-letter or skip, not "always nil" (see Observations).

## Findings

- `parseBacklogURI("telemetry://backlog")` returned the pathId `backlog`: the `telemetry://` prefix and `/backlog` suffix share the slash, so the URI with no `{pathId}` segment passed both checks. Found by `FuzzParseBacklogURI`; fixed with a length guard in its own commit (`fix(mcp)`), regression seed `testdata/fuzz/FuzzParseBacklogURI/overlapping-prefix-suffix`.

## Observations (no behaviour changed)

- `decodeJSON` in the HTTP adapter uses `json.NewDecoder(r.Body).Decode(dst)`: trailing data after the first JSON value (`{} {}`, `{}}`) is accepted, and unknown fields are ignored. The fleet's strict decoders (`decodeStrict`, `dec.More()` fix) do not exist in this repo, so the kit fix had nothing to patch. `FuzzDecodeJSON` therefore pins only: no panic, rejection is a 400, acceptance means the body starts with one valid JSON value. Tightening it is a contract change for the owners to decide.
- The main `Consumer` stream handlers (workforce, inventory, fulfillment, order-management, network-demand, slotting) return plain errors for deterministic poison (undecodable `data`, unknown path, domain rejection); `dispatch` retries them `maxHandlerAttempts` (3) times with 100 ms+ backoff before dead-lettering. A poison message therefore costs about 300 ms of consumer time before it is parked. `FuzzConsumerHandlersEventData` accepts the error and asserts no panic and that events of a type a handler does not act on return nil; `FuzzConsumerDispatchRawMessage` asserts the non-CloudEvent path (dead-lettered once, byte-identical, never reaches a handler).
- `AnalyticsConsumer.HandleMessage` marks the event processed before decoding `data`, so an undecodable payload returns `analytics: decode data: ...` and the id is already recorded; `Run` logs and continues. `FuzzAnalyticsConsumerHandleMessage` allows exactly that error and `ErrNotCloudEvent`, and checks a redelivery never projects twice.

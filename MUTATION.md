# Mutation testing — internal/domain

Tool: [gremlins](https://github.com/go-gremlins/gremlins) v0.6.0, scoped to
`internal/domain/...` only, per QUALITY.md Stage 4.

## Mutation on every PR (model-based wave, 2026-12-19)

The `mutation-fast` CI job runs `make mutation`, which loops `gremlins unleash`
over every class-A (stateful aggregate) domain package — `MUTATION_FAST_PKGS` in
the Makefile — under `ulimit -v 4000000`, timeout 30 min. Before this wave it
mutated `./internal/domain/release` only. Thresholds are unchanged (plain
numbers in `.gremlins.yaml`: efficacy 99, mutant-coverage 99).

Measured locally per package with the repo's `.gremlins.yaml`, a private
`GOCACHE` and `go clean -testcache` first. "Before" = origin/develop at
`323c1d3`; "after" = this branch.

| Package | Class | In `mutation-fast` | Before (killed / lived / not covered, efficacy) | After |
|---|---|---|---|---|
| `./internal/domain/release` | A | yes (already) | 55 / 0 / 0, 100.00% | 55 / 0 / 0, 100.00% |
| `./internal/domain/workunit` | A | yes (new) | 77 / 1 / 0, 98.72% — below the gate | 78 / 0 / 0, 100.00% |
| `./internal/domain/flowsignal` | A | yes (new) | 14 / 0 / 0, 100.00% | 14 / 0 / 0, 100.00% |
| `./internal/domain/automation` | B | no (nightly) | 16 / 1 / 0, 94.12% — below the gate | 17 / 0 / 0, 100.00% |
| `./internal/domain/pickload` | B | no (nightly) | 15 / 0 / 0, 100.00% | 15 / 0 / 0, 100.00% |
| `./internal/domain/productclassificationview` | B | no (nightly) | 9 / 0 / 0, 100.00% | 9 / 0 / 0, 100.00% |
| `./internal/domain/relocation` | B | no (nightly) | 20 / 0 / 0, 100.00% | 20 / 0 / 0, 100.00% |
| `./internal/domain/pathcatalog` | B | no (nightly) | 11 / 0 / 0, 100.00% | 11 / 0 / 0, 100.00% |
| `./internal/domain/shared` | B | no (nightly) | 7 / 0 / 0, 100.00% | 7 / 0 / 0, 100.00% |

Mutant coverage is 100.00% everywhere; no TIMED OUT mutants. The two LIVED
mutants on develop were weak oracles, killed by tests (no source change):

1. `workunit/pick.go:61:26` CONDITIONALS_BOUNDARY (`len(id) > maxLPNLen` ->
   `>=`): no test used a 64-character container id. Killed by
   `TestPickPlanContainerIDProp`, which draws lengths 63/64/65 explicitly.
2. `automation/capacity.go:129:58` CONDITIONALS_BOUNDARY (`f < 0` -> `f <= 0`):
   no test parsed `ParseFactor("0")`. Killed by the strengthened
   `TestParseFactorAndBindingProp` (every finite non-negative decimal, 0
   included, is accepted).

No equivalent mutants; no package was left out of the loop.

## History (before the model-based wave)

## Command used

```sh
gremlins unleash ./internal/domain --workers 1 --timeout-coefficient 20
```

Note on flags: the default concurrent-worker mode produced spurious
`TIMED OUT` verdicts for nearly every mutant (each worker recompiles/reruns
the test binary, and concurrent `go test` invocations contend on the local
build cache badly enough to blow the default per-mutant timeout on this
machine). Running with `--workers 1` (serialized) and a larger
`--timeout-coefficient` eliminated all spurious timeouts and produced a
clean, deterministic result — this is a local build-cache-contention
artifact, not a code issue.

## Final result

```
Killed: 73, Lived: 0, Not covered: 0
Timed out: 0, Not viable: 0, Skipped: 0
Test efficacy: 100.00%
Mutator coverage: 100.00%
```

73 mutants generated across `charge`, `plan`, `release`, `shared`, and
`workunit`; all 73 killed. (Grew from 51 to 73 with ADR-0018's
`WorkPool.RemainingCapacity` and `PathCapacityChanged` domain code, all of
which is fully killed.)

## Survived mutants triaged

Two mutants survived on the first run (before triage) and were fixed by
adding a missing boundary-value test — both are documented here for the
record even though the final state above shows them killed:

1. **`shared/quantity.go:10:11`** — `CONDITIONALS_BOUNDARY` mutated
   `value < 0` to `value <= 0` in `NewQuantity`. Survived because no
   existing test constructed `NewQuantity(0)` and asserted success — the
   zero-quantity boundary was genuinely untested. Fixed by adding
   `TestQuantity/NewQuantity_zero` in `internal/domain/shared/shared_test.go`
   asserting `NewQuantity(0)` succeeds with `Value() == 0`. Mutant now
   killed.

2. **`shared/station_count.go:11:11`** — same `CONDITIONALS_BOUNDARY`
   mutation (`value < 0` → `value <= 0`) in `NewStationCount`, same root
   cause: no test for the zero-station-count boundary. Fixed by adding
   `TestStationCount/NewStationCount_zero` asserting `NewStationCount(0)`
   succeeds with `Value() == 0`. Mutant now killed.

No mutant was judged equivalent/unkillable and left un-triaged — every
mutant reported across all runs was either killed outright or killed after
adding the one missing boundary test above. No source code was changed to
chase a mutant; only tests were added.

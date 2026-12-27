# Makefile — local quality gate for wes-work-planning.
#
# These targets mirror the sensors in .github/workflows/ci.yml so the same
# feedback is available BEFORE a commit leaves the machine ("keep quality
# left"). `make check` is the fast self-correction loop; `make check-all` is
# the fuller pre-push gate.

GOLANGCI_LINT_VERSION := v2.13.1
GOLANGCI_LINT_INSTALL := go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
GREMLINS_VERSION      := v0.6.0
GREMLINS_INSTALL      := go install github.com/go-gremlins/gremlins/cmd/gremlins@$(GREMLINS_VERSION)
GOVULNCHECK_INSTALL   := go install golang.org/x/vuln/cmd/govulncheck@v1.10.0

# Coverage gate — same profile, -coverpkg set and threshold as the CI `test` job.
COVERPKG          := ./internal/domain/...,./internal/application/...
COVERAGE_THRESHOLD := 90

# Mutation testing — MUTATION_FAST_PKGS is the blocking set run by the CI
# `mutation-fast` job on every PR: every class-A (stateful aggregate) domain
# package, one gremlins run each (see PBT.md "Model-based coverage" and
# MUTATION.md). MUTATION_ALL_PKG is the exhaustive, scheduled `mutation` job.
# Thresholds/workers/timeout-coefficient live in .gremlins.yaml.
MUTATION_FAST_PKGS := ./internal/domain/release ./internal/domain/workunit ./internal/domain/flowsignal
MUTATION_ALL_PKG   := ./internal/domain

.DEFAULT_GOAL := help

.PHONY: help build vet fmt fmt-check lint test coverage integration bdd contract arch-test chart-test mutation mutation-all vuln check check-all

help: ## Print the available targets
	@echo "wes-work-planning — make targets:"
	@echo "  help         Print this help"
	@echo "  build        go build ./..."
	@echo "  vet          go vet ./..."
	@echo "  fmt          gofmt -w . (formats in place)"
	@echo "  fmt-check    Fail if gofmt -l . is non-empty (CI-style check)"
	@echo "  lint         golangci-lint run ./... (pinned $(GOLANGCI_LINT_VERSION))"
	@echo "  test         go test ./... -race (unit + httptest + bdd layers)"
	@echo "  coverage     Coverage profile + $(COVERAGE_THRESHOLD)% gate (same command as CI)"
	@echo "  integration  go test -tags=integration ./... -race -count=1 (testcontainers; needs only Docker)"
	@echo "  bdd          go test ./... -run TestFeatures -v (godog acceptance tests)"
	@echo "  contract     scripts/contract-test.sh — Schemathesis vs apis/openapi.yaml"
	@echo "               (boots the real service against Postgres + Kafka: export"
	@echo "                DATABASE_URL and KAFKA_BROKERS, see the script header;"
	@echo "                needs st: pip install 'schemathesis==4.28.0')"
	@echo "  arch-test    go test ./internal/architecture/... -v (hexagonal fitness tests)"
	@echo "  chart-test   Helm chart render + Service selector tests (helm + PyYAML)"
	@echo "  mutation     gremlins on each of $(MUTATION_FAST_PKGS) — the blocking set CI runs"
	@echo "  mutation-all gremlins on $(MUTATION_ALL_PKG) — the exhaustive scheduled run (slow)"
	@echo "  vuln         govulncheck ./... (supply-chain / CVE sensor)"
	@echo "  prop           property tests (rapid) at 1000 checks per property"
	@echo "  fuzz-smoke     every Fuzz* target for $(FUZZTIME) each (CI prop-fuzz job; not in check)"
	@echo "  check        FAST pre-commit bundle: fmt-check vet build lint test"
	@echo "  check-all    check + coverage arch-test bdd (pre-push gate; no DB needed)"

build: ## go build ./...
	go build ./...

vet: ## go vet ./...
	go vet ./...

fmt: ## gofmt -w .
	gofmt -w .

fmt-check: ## Fail if any file is not gofmt-clean
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "gofmt found unformatted files:"; \
		echo "$$unformatted"; \
		echo "run 'make fmt' to fix"; \
		exit 1; \
	fi; \
	echo "gofmt: clean"

lint: ## golangci-lint run ./...
	@if ! command -v golangci-lint >/dev/null 2>&1; then \
		echo "golangci-lint is not installed."; \
		echo "install the version CI pins with:"; \
		echo "  $(GOLANGCI_LINT_INSTALL)"; \
		exit 1; \
	fi
	golangci-lint run ./...

test: ## go test ./... -race
	go test ./... -race

# The ONLY definition of the coverage scope and gate: the CI `test` job runs
# `make coverage` (gap 16d). Harness repo_lint rule R11 (coverage-scope)
# forbids a workflow running `go test -coverpkg=...` itself, so the package
# set cannot drift again. Change the scope or threshold here only.
coverage: ## Coverage profile + gate (mirrors the CI `test` job)
	go test ./... -race -coverprofile=coverage.out -coverpkg=$(COVERPKG)
	@COVERAGE=$$(go tool cover -func=coverage.out | awk '/^total:/ {print $$3}' | tr -d '%'); \
	echo "Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: $(COVERPKG))"; \
	if [ -n "$$GITHUB_STEP_SUMMARY" ]; then \
		echo "### Coverage: $${COVERAGE}% (gate: $(COVERAGE_THRESHOLD)%, scope: \`$(COVERPKG)\`)" >> "$$GITHUB_STEP_SUMMARY"; \
	fi; \
	if awk -v c="$$COVERAGE" -v t="$(COVERAGE_THRESHOLD)" 'BEGIN { exit !(c < t) }'; then \
		echo "::error::coverage $${COVERAGE}% is below the $(COVERAGE_THRESHOLD)% gate"; \
		exit 1; \
	fi

integration: ## Integration tests — testcontainers boots its own Postgres/Kafka (needs only Docker)
	go test -tags=integration ./... -race -count=1

bdd: ## godog/Gherkin acceptance tests
	go test ./... -run TestFeatures -v

# Property-based contract tests against apis/openapi.yaml — mirrors the
# `contract` CI job. Not part of check/check-all (needs Python tooling
# installed); CI runs it as its own job on every push and PR.
contract: ## Schemathesis contract tests (boots the real service on Postgres + Kafka)
	./scripts/contract-test.sh

arch-test: ## Architecture fitness tests
	go test ./internal/architecture/... -v

# Helm chart render and Service selector tests — mirrors the `chart-tests` CI
# job. Needs helm and Python 3 with PyYAML on PATH.
chart-test: ## Helm chart render + selector tests
	bash charts/wes-work-planning/tests/render_test.sh
	python3 charts/wes-work-planning/tests/test_service_selectors.py

mutation: ## Blocking mutation set, one gremlins run per class-A package (same as the CI mutation-fast job)
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed. install the version CI pins with:"; \
		echo "  $(GREMLINS_INSTALL)"; \
		exit 1; \
	fi
	@for p in $(MUTATION_FAST_PKGS); do \
		echo "== gremlins unleash $$p"; \
		gremlins unleash "$$p" || exit 1; \
	done

mutation-all: ## Exhaustive mutation run over the whole domain (slow; scheduled in CI)
	@if ! command -v gremlins >/dev/null 2>&1; then \
		echo "gremlins is not installed. install the version CI pins with:"; \
		echo "  $(GREMLINS_INSTALL)"; \
		exit 1; \
	fi
	gremlins unleash $(MUTATION_ALL_PKG)

vuln: ## govulncheck ./... — known CVEs in deps and the Go stdlib
	@if ! command -v govulncheck >/dev/null 2>&1; then \
		echo "govulncheck is not installed. install it with:"; \
		echo "  $(GOVULNCHECK_INSTALL)"; \
		exit 1; \
	fi
	govulncheck ./...

# --- property-based and fuzz tests (harness-template v4, fleet rule property-and-fuzz-testing) ---------
# Property tests use pgregory.net/rapid (`rapid.Check`, `rapid.T.Repeat`); fuzz tests are native Go `Fuzz*`.
# Both already run under `make test` (rapid at its default 100 checks, fuzz targets on their committed seed
# corpus), so these two targets only turn the volume up.
FUZZTIME ?= 10s
prop: ## property tests at 1000 checks per property (only the packages that import rapid)
	GO=$(GO) ./scripts/prop.sh 1000

fuzz-smoke: ## every Fuzz* target for $(FUZZTIME) each (the CI prop-fuzz job and the nightly run this)
	GO=$(GO) ./scripts/fuzz-smoke.sh $(FUZZTIME)

check: fmt-check vet build lint test ## Fast pre-commit bundle
	@echo "make check: OK"

check-all: check coverage arch-test bdd ## Fuller pre-push gate
	@echo "make check-all: OK"

# --- agent harness (harness-template v3) -----------------------------------
.PHONY: check-fast guide-lint harness-test
# Fast local gate used by the agent Stop hook: format, vet, fitness tests, and the tests of
# the packages changed vs HEAD. The full gate stays `make check` / `make check-all`.
check-fast: fmt-check vet arch-test
	@pkgs="$$(python3 scripts/harness/hook.py changed-pkgs)"; \
	if [ -n "$$pkgs" ]; then go test $$pkgs; else echo "check-fast: no changed Go packages"; fi

guide-lint: ## lint agent guides: skills load, references resolve, context budget
	python3 scripts/harness/guide_lint.py

harness-test: ## unit-test the agent hooks (pre/post/stop)
	python3 scripts/harness/test_contract_hooks.py
	python3 scripts/harness/test_hook.py
	python3 scripts/harness/test_red_issue.py
	python3 scripts/harness/test_contract_allowance.py

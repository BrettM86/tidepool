GOLANGCI_LINT_VERSION := v2.15.0
GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: help build run test test-db-up test-db-down test-s3-up test-s3-down db-migrate db-migrate-down dev-up dev-down plc-up plc-down jetstream-up jetstream-down lint fmt fmt-check clean e2e e2e-up e2e-test e2e-logs e2e-down check-lexicons

.DEFAULT_GOAL := help

CYAN := \033[36m
RESET := \033[0m
GREEN := \033[32m
YELLOW := \033[33m
RED := \033[31m

COMPOSE := docker compose -f docker-compose.dev.yml
E2E_COMPOSE := docker compose -f docker-compose.e2e.yml

DEV_DATABASE_URL ?= postgres://tidepool:tidepool@localhost:5442/tidepool_dev?sslmode=disable
TEST_DATABASE_URL ?= postgres://tidepool_test:tidepool_test@localhost:5443/tidepool_test?sslmode=disable

# Test MinIO (docker-compose.dev.yml minio-test). The fixed project name makes
# every checkout, main or a worktree, start and stop the same container.
TEST_S3_COMPOSE := docker compose -p tidepool-test-s3 -f docker-compose.dev.yml --profile test-s3
TEST_S3_ENDPOINT := http://127.0.0.1:9010
TEST_S3_ENV := TIDEPOOL_TEST_S3_ENDPOINT="$(TEST_S3_ENDPOINT)" \
	TIDEPOOL_TEST_S3_ACCESS_KEY_ID=tidepool_test \
	TIDEPOOL_TEST_S3_SECRET_ACCESS_KEY=tidepool_test_secret \
	TIDEPOOL_TEST_S3_REGION=us-east-1

##@ General

.PHONY: release release-notes
release: ## Create a local milestone tag (VERSION=x.y.z)
release-notes: ## Preview milestone notes (VERSION=x.y.z)
release release-notes:
	@bash scripts/release.sh $@

help: ## Show this help message
	@echo ""
	@echo "$(CYAN)Tidepool Development Commands$(RESET)"
	@echo ""
	@awk 'BEGIN {FS = ":.*##"; printf "Usage: make $(CYAN)<target>$(RESET)\n"} \
		/^[a-zA-Z_-]+:.*?##/ { printf "  $(CYAN)%-15s$(RESET) %s\n", $$1, $$2 } \
		/^##@/ { printf "\n$(YELLOW)%s$(RESET)\n", substr($$0, 5) }' $(MAKEFILE_LIST)
	@echo ""

##@ Build & Run

build: ## Build the tidepool binary
	@echo "$(GREEN)Building tidepool...$(RESET)"
	@go build -tags nodynamic -o tidepool ./cmd/tidepool
	@echo "$(GREEN)✓ Build complete: ./tidepool$(RESET)"

run: ## Run tidepool against the dev database (requires: make dev-up)
	@go run -tags nodynamic ./cmd/tidepool

##@ Local Development

dev-up: ## Start the dev database (port 5442)
	@echo "$(GREEN)Starting Tidepool dev database...$(RESET)"
	@$(COMPOSE) up -d --wait postgres
	@echo "$(GREEN)✓ PostgreSQL (dev) on localhost:5442$(RESET)"

dev-down: ## Stop all dev services (including the test database, PLC, and Jetstream)
	@echo "$(YELLOW)Stopping Tidepool dev stack...$(RESET)"
	@$(COMPOSE) --profile test --profile plc --profile jetstream down --remove-orphans
	@echo "$(GREEN)✓ Stopped$(RESET)"

plc-up: ## Start the local PLC directory (port 3002; first run builds did-method-plc)
	@echo "$(GREEN)Starting local PLC directory (first run takes several minutes)...$(RESET)"
	@$(COMPOSE) --profile plc up -d --wait postgres-plc plc-directory
	@echo "$(GREEN)✓ PLC directory on http://localhost:3002$(RESET)"

plc-down: ## Stop the local PLC directory
	@$(COMPOSE) --profile plc stop plc-directory postgres-plc
	@echo "$(GREEN)✓ PLC directory stopped$(RESET)"

jetstream-up: ## Start Jetstream against the local bridge (run `make run` first; ws on :6018)
	@echo "$(GREEN)Starting Jetstream pointed at the local bridge firehose...$(RESET)"
	@$(COMPOSE) --profile jetstream up -d jetstream
	@echo "$(GREEN)✓ Jetstream on ws://localhost:6018/subscribe (metrics :6019)$(RESET)"

jetstream-down: ## Stop the Jetstream container
	@$(COMPOSE) --profile jetstream stop jetstream
	@echo "$(GREEN)✓ Jetstream stopped$(RESET)"

##@ Database Management

db-migrate: ## Apply migrations to the dev database (goose CLI)
	@echo "$(GREEN)Running migrations...$(RESET)"
	@goose -dir internal/db/migrations postgres "$(DEV_DATABASE_URL)" up
	@echo "$(GREEN)✓ Migrations complete$(RESET)"

db-migrate-down: ## Roll back the last migration on the dev database
	@echo "$(YELLOW)Rolling back last migration...$(RESET)"
	@goose -dir internal/db/migrations postgres "$(DEV_DATABASE_URL)" down
	@echo "$(GREEN)✓ Rollback complete$(RESET)"

##@ Testing

test-db-up: ## Start the test database (port 5443)
	@echo "$(GREEN)Starting test database...$(RESET)"
	@bash scripts/test-db-container.sh up
	@echo "$(GREEN)✓ PostgreSQL (test) on localhost:5443$(RESET)"

test-db-down: ## Stop the test database
	@bash scripts/test-db-container.sh stop
	@echo "$(GREEN)✓ Test database stopped$(RESET)"

test-s3-up: ## Start the test MinIO (S3 API on 127.0.0.1:9010)
	@echo "$(GREEN)Starting test MinIO...$(RESET)"
	@$(TEST_S3_COMPOSE) up -d minio-test
	@for i in $$(seq 1 30); do \
		if curl -fs -o /dev/null "$(TEST_S3_ENDPOINT)/minio/health/live"; then \
			echo "$(GREEN)✓ MinIO (test) on $(TEST_S3_ENDPOINT)$(RESET)"; exit 0; \
		fi; \
		sleep 1; \
	done; \
	echo "$(RED)✗ test MinIO did not answer on $(TEST_S3_ENDPOINT) within 30s$(RESET)" >&2; \
	$(TEST_S3_COMPOSE) logs --tail=50 minio-test >&2 || true; \
	exit 1

test-s3-down: ## Stop the test MinIO
	@$(TEST_S3_COMPOSE) down
	@echo "$(GREEN)✓ Test MinIO stopped$(RESET)"

test: export TIDEPOOL_TEST_DATABASE_URL := $(or $(TIDEPOOL_TEST_DATABASE_URL),$(TEST_DATABASE_URL))
test: test-db-up test-s3-up ## Run the test suite against real postgres and MinIO (migrations run in-process)
	@echo "$(GREEN)Running tests (store tests migrate the test database themselves)...$(RESET)"
	@$(TEST_S3_ENV) go test -tags nodynamic ./...
	@echo "$(GREEN)✓ Tests complete$(RESET)"

##@ End-to-end (real Lemmy + PLC + Jetstream)

# PEER selects the e2e peer lane (default lemmy019). On e2e, e2e-up and
# e2e-test it sets both the compose profiles and TIDEPOOL_E2E_PEER, overriding
# any inherited values (PEER=mbin adds the https profile); e2e-logs and
# e2e-down keep COMPOSE_PROFILES (default lemmy019; tear the mbin lane down
# with COMPOSE_PROFILES=mbin,https). Exported so the suite's own `docker compose` calls see the same
# profiles as the stack. Keep E2E_KNOWN_PEERS in step with knownPeers() in
# tests/e2e/peer_selection.go.
E2E_KNOWN_PEERS := lemmy019 lemmy10 piefed pylova mbin
PEER ?= lemmy019
ifneq ($(filter e2e e2e-up e2e-test,$(MAKECMDGOALS)),)
ifneq ($(words $(PEER)) $(filter $(E2E_KNOWN_PEERS),$(PEER)),1 $(strip $(PEER)))
$(error unknown PEER '$(PEER)'; known peers: $(E2E_KNOWN_PEERS))
endif
endif
COMPOSE_PROFILES ?= lemmy019
e2e-logs e2e-down: export COMPOSE_PROFILES := $(COMPOSE_PROFILES)
e2e e2e-up e2e-test: export TIDEPOOL_E2E_PEER := $(PEER)
# The Mbin lane runs the bridge over https behind tidepool-tls (profile https):
# Mbin refuses http ActivityPub ids. Every other lane runs it on plain http.
ifeq ($(PEER),mbin)
e2e e2e-up e2e-test: export COMPOSE_PROFILES := mbin,https
e2e e2e-up e2e-test: export BRIDGE_E2E_SCHEME := https
else
e2e e2e-up e2e-test: export COMPOSE_PROFILES := $(PEER)
e2e e2e-up e2e-test: export BRIDGE_E2E_SCHEME := http
endif
# AP_USER_ORIGIN's host (docker-compose.e2e.yml), which the suite also reads
# (apUserHost): PieFed rejects a comment ap_id whose host has no top-level
# domain, so the piefed, pylova and mbin lanes name native authors' origin
# coves-users.test. The lemmy019 lane does too: a native-space account
# <label>.coves-users.test is then the Person <label>, which the hosted
# community scenario needs for a user and a community sharing one name.
ifneq ($(filter lemmy019 piefed pylova mbin,$(PEER)),)
e2e e2e-up e2e-test: export AP_USER_E2E_HOST := coves-users.test
endif
# The peer API ports e2e-up reports: each lane's handle-tls loopback ports.
ifeq ($(PEER),lemmy10)
E2E_PEER_PORTS = lemmy10 127.0.0.1:$(or $(LEMMY10_E2E_PORT),8543) (via handle-tls)
else ifeq ($(PEER),piefed)
E2E_PEER_PORTS = piefed 127.0.0.1:$(or $(PIEFED_E2E_PORT),8544) and piefed2 127.0.0.1:$(or $(PIEFED2_E2E_PORT),8547) (via handle-tls, https, SNI and Host piefed.test / piefed2.test)
else ifeq ($(PEER),pylova)
E2E_PEER_PORTS = pylova 127.0.0.1:$(or $(PYLOVA_E2E_PORT),8545) (via handle-tls, https, SNI and Host pylova.test)
else ifeq ($(PEER),mbin)
E2E_PEER_PORTS = mbin 127.0.0.1:$(or $(MBIN_E2E_PORT),8546) (via handle-tls, https, SNI and Host mbin.test), tidepool https://tidepool via tidepool-tls
else
E2E_PEER_PORTS = lemmy 127.0.0.1:$(or $(LEMMY_E2E_PORT),8541) and lemmy2 127.0.0.1:$(or $(LEMMY2_E2E_PORT),8542) (via handle-tls)
endif

# The suite's go test timeout. The lemmy019 lane's go test step took about 11
# minutes on 2026-12-13; the rest is headroom for a loaded host and the slower
# lanes. The relay (indigo cmd/relay) redials the bridge with a 2s, 4s, 6s...
# backoff after each restartTidepool, about 10s per restart.
E2E_TEST_TIMEOUT := 45m

# Where `make e2e` writes the suite's `go test -json` stream: per-test timings
# and every test's log. scripts/e2e-summary.sh prints the failures and the
# slowest tests from it.
E2E_JSON ?= .e2e-last-run.json

e2e: ## Full e2e run: build + start the stack, run the suite, tear down (-v)
	@echo "$(GREEN)Starting e2e stack (first run builds Lemmy from source — grab a coffee)...$(RESET)"
	@up_status=0; $(E2E_COMPOSE) up -d --build --wait --wait-timeout 600 || up_status=$$?; \
	if [ $$up_status -ne 0 ]; then \
		echo "$(RED)✗ e2e stack failed to come up (exit $$up_status); recent logs:$(RESET)" >&2; \
		$(E2E_COMPOSE) logs --tail=100 || true; \
		echo "$(YELLOW)Tearing down half-started e2e stack...$(RESET)"; \
		$(E2E_COMPOSE) down -v --remove-orphans --timeout 1 || true; \
		exit $$up_status; \
	fi; \
	echo "$(GREEN)Stack healthy; running e2e suite...$(RESET)"; \
	status=0; go test -json -tags e2e,nodynamic -count=1 -parallel 8 -timeout $(E2E_TEST_TIMEOUT) ./tests/e2e/... > "$(E2E_JSON)" || status=$$?; \
	./scripts/e2e-summary.sh "$(E2E_JSON)" || echo "$(RED)✗ e2e summary failed; read $(E2E_JSON)$(RESET)" >&2; \
	echo "Full go test -json stream: $(E2E_JSON)"; \
	echo "$(YELLOW)Tearing down e2e stack...$(RESET)"; \
	down_status=0; $(E2E_COMPOSE) down -v --remove-orphans --timeout 1 || down_status=$$?; \
	if [ $$down_status -ne 0 ]; then \
		echo "$(RED)✗ WARNING: e2e teardown failed (exit $$down_status) — the stack may still be running; try 'make e2e-down'$(RESET)" >&2; \
	fi; \
	if [ $$status -ne 0 ]; then exit $$status; fi; \
	exit $$down_status

e2e-up: ## Start the e2e stack and leave it running (for iterating on tests)
	@$(E2E_COMPOSE) up -d --build --wait --wait-timeout 600
	@echo "$(GREEN)✓ e2e stack up: tidepool 127.0.0.1:8092, DNS 127.0.0.1:$(or $(TIDEPOOL_E2E_DNS_PORT),5380) (UDP/TCP), $(E2E_PEER_PORTS), relay 127.0.0.1:2480, reference pds 127.0.0.1:3081, jetstream 127.0.0.1:6028, coves appview 127.0.0.1:$(or $(COVES_APPVIEW_E2E_PORT),8093) (instance admin coves-admin.pds.test)$(RESET)"

e2e-test: ## Run the e2e suite against an already-running stack (make e2e-up)
	@go test -tags e2e,nodynamic -count=1 -parallel 8 -v -timeout $(E2E_TEST_TIMEOUT) ./tests/e2e/...

e2e-logs: ## Tail all e2e stack logs
	@$(E2E_COMPOSE) logs -f

e2e-down: ## Tear down the e2e stack and its volumes
	@$(E2E_COMPOSE) down -v --remove-orphans --timeout 1
	@echo "$(GREEN)✓ e2e stack removed$(RESET)"

##@ Code Quality

check-lexicons: ## Verify vendored lexicons match the manifest (and ~/Code/coves when present)
	@./scripts/check-lexicons.sh

GO_FMT_PATHS ?= .

fmt: ## Format Go code with the .golangci.yml formatters (GO_FMT_FILE=path formats one file)
	@if [ -n "$$GO_FMT_FILE" ]; then $(GOLANGCI_LINT) fmt -- "$$GO_FMT_FILE"; else $(GOLANGCI_LINT) fmt $(GO_FMT_PATHS); fi

fmt-check: ## Check Go formatting against the .golangci.yml formatters
	@$(GOLANGCI_LINT) fmt --diff $(GO_FMT_PATHS) || { echo "$(YELLOW)Run 'make fmt' to fix$(RESET)"; exit 1; }
	@echo "$(GREEN)✓ All files formatted$(RESET)"

lint: fmt-check ## Run golangci-lint (includes format check)
	@echo "$(GREEN)Running linter...$(RESET)"
	@$(GOLANGCI_LINT) run ./...
	@echo "$(GREEN)✓ Linting complete$(RESET)"

##@ Cleanup

clean: ## Remove build artifacts
	@rm -f tidepool
	@go clean
	@echo "$(GREEN)✓ Clean complete$(RESET)"

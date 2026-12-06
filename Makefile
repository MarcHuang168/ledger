# Run `make` or `make help` for the list of targets.

DB_CONTAINER   ?= ledger-db
LEDGER_DB_PORT ?= 5432
PG_URL         := postgres://postgres:postgres@localhost:$(LEDGER_DB_PORT)

# The server's database, and the admin database in which each test creates
# its own throwaway database.
DATABASE_URL             ?= $(PG_URL)/ledger?sslmode=disable
LEDGER_TEST_DATABASE_URL ?= $(PG_URL)/postgres?sslmode=disable

# The chaos targets run on a scratch database that is dropped and created
# again before every run. Two reasons: a run can only be compared with another
# if both start from the same empty state, and the harness's rows can never be
# deleted from an append-only ledger, so they must not pile up in the database
# that holds the loaded benchmark datasets.
CHAOS_DB    ?= ledger_chaos
TRANSFERS   ?= 1000000
CHAOS_FLAGS ?=

.DEFAULT_GOAL := help
.PHONY: help db down build run test lint recon chaos chaos-smoke bench chaos-db

help: ## List the targets
	@awk -F ':.*## ' '/^[a-z-]+:.*## / {printf "  %-12s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# pg_isready asks over TCP (-h localhost) because on first start the image
# runs a temporary server that only listens on the Unix socket and is then
# restarted; over TCP only the real one answers.
db: ## Start PostgreSQL 16 in Docker (creates the container the first time)
	@docker start $(DB_CONTAINER) >/dev/null 2>&1 || docker run -d --name $(DB_CONTAINER) \
		-e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=ledger \
		-p $(LEDGER_DB_PORT):5432 postgres:16 >/dev/null
	@for i in $$(seq 1 60); do \
		docker exec $(DB_CONTAINER) pg_isready -q -h localhost -U postgres -d ledger && exit 0; \
		sleep 1; \
	done; echo "PostgreSQL did not become ready in 60 s" >&2; exit 1
	@echo "PostgreSQL is ready on localhost:$(LEDGER_DB_PORT)"

down: ## Stop PostgreSQL; the container and its data are kept
	docker stop $(DB_CONTAINER)

build: ## Compile server, chaos and recon into bin/
	go build -o bin/ ./cmd/...

run: ## Run the server on :8080 (applies the schema on startup)
	DATABASE_URL='$(DATABASE_URL)' go run ./cmd/server

test: ## Unit and integration tests against real PostgreSQL, with -race
	LEDGER_TEST_DATABASE_URL='$(LEDGER_TEST_DATABASE_URL)' go test -race -count=1 ./...

lint: ## gofmt check and go vet
	@unformatted=$$(gofmt -l .); if [ -n "$$unformatted" ]; then \
		echo "these files need gofmt:" >&2; echo "$$unformatted" >&2; exit 1; fi
	go vet ./...

recon: ## Run the reconciliation checks once against DATABASE_URL
	DATABASE_URL='$(DATABASE_URL)' go run ./cmd/recon

chaos: build chaos-db ## Long fault-injection run (TRANSFERS=1000000)
	bin/chaos -database-url '$(PG_URL)/$(CHAOS_DB)?sslmode=disable' -transfers $(TRANSFERS) $(CHAOS_FLAGS)

# The fault intervals are shortened because 5,000 transfers finish in a few
# seconds: with the harness defaults (5 s and more) the run ended before the
# first SIGKILL or database disconnect and tested neither. The harness now
# reports such a run as INVALID.
chaos-smoke: build chaos-db ## Short fault-injection run: 5,000 transfers
	bin/chaos -database-url '$(PG_URL)/$(CHAOS_DB)?sslmode=disable' -transfers 5000 \
		-kill-every 1s -db-kill-every 1s \
		-db-cut-every 1s -db-cut-for 200ms -db-slow-every 1s -db-slow-for 500ms $(CHAOS_FLAGS)

bench: build chaos-db ## No faults: throughput and latency of 200,000 transfers
	bin/chaos -database-url '$(PG_URL)/$(CHAOS_DB)?sslmode=disable' -transfers 200000 -no-faults $(CHAOS_FLAGS)

# FORCE disconnects a server left behind by a harness run that was interrupted.
chaos-db:
	@if [ "$(CHAOS_DB)" = "ledger" ] || [ "$(CHAOS_DB)" = "postgres" ]; then \
		echo "CHAOS_DB is dropped before every run; refusing to use '$(CHAOS_DB)'" >&2; exit 1; fi
	@docker exec $(DB_CONTAINER) psql -q -v ON_ERROR_STOP=1 -U postgres -d postgres \
		-c 'DROP DATABASE IF EXISTS $(CHAOS_DB) WITH (FORCE)' \
		-c 'CREATE DATABASE $(CHAOS_DB)'

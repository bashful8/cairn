GO        ?= go
PKGS      ?= ./...
COVER_MIN ?= 80
TEST_COMPOSE := docker compose -f deploy/compose.test.yml -p cairn-test

export CAIRN_TEST_PG_URL   ?= postgres://cairn:cairn@localhost:55432/postgres?sslmode=disable
export CAIRN_TEST_NATS_URL ?= nats://localhost:54222
export CAIRN_TEST_S3_ENDPOINT ?= http://localhost:59000
export CAIRN_TEST_DB       ?= test_local
export CAIRN_TEST_STREAM_PREFIX ?= t_local

.PHONY: build test test-int cover fmt vet deps-check check up-test down-test clean-test test-duck

build:
	CGO_ENABLED=1 $(GO) build -o bin/cairn ./cmd/cairn

GOFILES = $(shell find . -name '*.go' -not -path './bin/*')

fmt:
	@[ -z "$(GOFILES)" ] || { out=$$(gofmt -l $(GOFILES)); [ -z "$$out" ] || { echo "gofmt needed:"; echo "$$out"; exit 1; }; }

vet:
	@if [ -z "$(GOFILES)" ]; then echo "vet: no Go files yet"; else $(GO) vet -tags noduckdb $(PKGS); fi

deps-check:
	@scripts/deps-check.sh

test:
	@if [ -z "$(GOFILES)" ]; then echo "test: no Go files yet"; else $(GO) test -race -count=1 -tags noduckdb $(PKGS); fi

test-int: up-test
	@if [ -z "$(GOFILES)" ]; then echo "test-int: no Go files yet"; else $(GO) test -race -count=1 -p 4 -tags "noduckdb integration" $(PKGS); fi

# Unit and integration tests together, DuckDB included, counting calls across packages.
cover: up-test
	@mkdir -p bin
	@if [ -z "$(GOFILES)" ]; then echo "cover: no Go files yet"; exit 0; fi; \
	 CGO_ENABLED=1 $(GO) test -count=1 -p 4 -tags integration -coverpkg=./... -coverprofile=bin/cover.out ./... >bin/cover.log 2>&1 || { cat bin/cover.log; exit 1; }; \
	 if [ $$(wc -l < bin/cover.out) -le 1 ]; then echo "cover: no statements yet"; exit 0; fi; \
	 total=$$($(GO) tool cover -func=bin/cover.out | awk '/^total:/ {sub("%","",$$3); print $$3}'); \
	 echo "coverage: $$total% (min $(COVER_MIN)%)"; \
	 awk -v t=$$total -v m=$(COVER_MIN) 'BEGIN{exit !(t>=m)}'

check: fmt vet deps-check test test-int test-duck cover

up-test:
	@$(TEST_COMPOSE) up -d --wait >/dev/null

down-test:
	@$(TEST_COMPOSE) down

clean-test:
	@$(TEST_COMPOSE) down -v --remove-orphans
	@rm -rf bin/

# Parquet, query, import, privacy and MCP tests need DuckDB, which the other targets build without.
test-duck: up-test
	CGO_ENABLED=1 $(GO) test -race -count=1 -tags integration ./internal/e2e/

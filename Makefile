# Elastic GPU Telemetry Pipeline
MODULE   := gputelemetry
VERSION  ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT   ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
LDFLAGS  := -s -w -X $(MODULE)/internal/version.Version=$(VERSION) -X $(MODULE)/internal/version.Commit=$(COMMIT)
BIN_DIR  := bin
COVER_DIR := coverage
# Generated code under proto/ is left out of coverage.
COVER_PKGS = $(shell go list ./... | grep -v /proto/)
CMDS     := $(notdir $(patsubst %/,%,$(dir $(wildcard cmd/*/main.go))))

.DEFAULT_GOAL := help
.PHONY: help build fmt vet lint test test-db coverage coverage-html tidy clean proto proto-lint openapi

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

build: ## Build every binary in cmd/ into bin/
	@mkdir -p $(BIN_DIR)
	@for c in $(CMDS); do echo "build $$c"; CGO_ENABLED=0 go build -trimpath -ldflags '$(LDFLAGS)' -o $(BIN_DIR)/$$c ./cmd/$$c || exit 1; done

fmt: ## Format code
	gofmt -s -w .

vet: ## Run go vet
	go vet ./...

lint: ## Run golangci-lint (must be installed)
	golangci-lint run ./...

test: ## Run unit tests with the race detector
	go test -race -count=1 ./...

test-db: ## Run the tests that need PostgreSQL (set TELEMETRY_TEST_DATABASE_URL)
	@test -n "$$TELEMETRY_TEST_DATABASE_URL" || { echo "set TELEMETRY_TEST_DATABASE_URL, for example postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"; exit 1; }
	go test -race -count=1 ./internal/store/... ./internal/collector/... ./cmd/... ./test/...

coverage: ## Run tests and print per-function and total coverage
	@mkdir -p $(COVER_DIR)
	go test -race -count=1 -covermode=atomic -coverprofile=$(COVER_DIR)/coverage.out $(COVER_PKGS)
	go tool cover -func=$(COVER_DIR)/coverage.out | tail -n 1

coverage-html: coverage ## Write an HTML coverage report to coverage/coverage.html
	go tool cover -html=$(COVER_DIR)/coverage.out -o $(COVER_DIR)/coverage.html

tidy: ## Tidy go.mod
	go mod tidy

clean: ## Remove build and coverage output
	rm -rf $(BIN_DIR) $(COVER_DIR)

BUF := go tool -modfile=tools/buf/go.mod buf

proto: ## Regenerate Go code from proto/ (tools are pinned in tools/, no protoc needed)
	$(BUF) lint
	$(BUF) generate

openapi: ## Regenerate api/openapi.yaml from the Go types (a unit test fails when it is stale)
	@mkdir -p $(BIN_DIR)
	go run ./cmd/gateway openapi > $(BIN_DIR)/openapi.tmp.yaml
	mv $(BIN_DIR)/openapi.tmp.yaml api/openapi.yaml

# Added in later steps: bench, docker-build, helm-lint, kind-up, deploy.

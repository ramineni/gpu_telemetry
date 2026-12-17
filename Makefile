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
.PHONY: help build fmt vet lint test test-db coverage coverage-html tidy clean proto proto-lint openapi docker-build helm-lint helm-template kind-up kind-down kind-load deploy undeploy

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

IMAGE_REPO ?= gpu-telemetry
IMAGE_TAG  ?= dev

docker-build: ## Build one image per component (IMAGE_REPO/<component>:IMAGE_TAG)
	@for c in $(CMDS); do \
	  target=runtime; [ $$c = streamer ] && target=streamer; \
	  echo "image $$c"; \
	  docker build -q -f deploy/docker/Dockerfile --build-arg COMPONENT=$$c --build-arg VERSION=$(VERSION) --build-arg COMMIT=$(COMMIT) \
	    --target $$target -t $(IMAGE_REPO)/$$c:$(IMAGE_TAG) . >/dev/null || exit 1; \
	done

CHART        := deploy/helm/gpu-telemetry
KIND_CLUSTER ?= gpu-telemetry
RELEASE      ?= telemetry

helm-lint: ## Check the Helm chart
	helm lint $(CHART) -f $(CHART)/values-kind.yaml

helm-template: ## Print the Kubernetes objects the chart makes
	@helm template $(RELEASE) $(CHART) -f $(CHART)/values-kind.yaml --set image.tag=$(IMAGE_TAG)

kind-up: ## Create a local Kubernetes cluster (needs a running Docker, for example Colima)
	kind create cluster --name $(KIND_CLUSTER) --config deploy/kind/kind-config.yaml

kind-down: ## Delete the local cluster, and with it everything deployed there
	kind delete cluster --name $(KIND_CLUSTER)

kind-load: docker-build ## Build the images and copy them into the local cluster
	@for c in $(CMDS); do kind load docker-image --name $(KIND_CLUSTER) $(IMAGE_REPO)/$$c:$(IMAGE_TAG) || exit 1; done

deploy: kind-load ## Install or upgrade the pipeline in the local cluster (replica counts return to those in the chart values)
	helm upgrade --install $(RELEASE) $(CHART) -f $(CHART)/values-kind.yaml --set image.tag=$(IMAGE_TAG) --wait --wait-for-jobs --timeout 6m --force-conflicts

undeploy: ## Remove the pipeline. Its volumes stay until "make kind-down" or kubectl delete pvc
	helm uninstall $(RELEASE)

# Added in later steps: bench, docker-build, helm-lint, kind-up, deploy.

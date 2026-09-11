# Development entry points. `make help` lists them.
.DEFAULT_GOAL := help
SHELL := /bin/bash

VERSION    ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
REDIS_ADDR ?= localhost:6379
LDFLAGS    := -s -w -X main.version=$(VERSION)
COVERPKG   := ./internal/...

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
	  | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## Build the server and demo backend into bin/
	@mkdir -p bin
	go build -trimpath -ldflags="$(LDFLAGS)" -o bin/ ./cmd/server ./demo/backend

.PHONY: run
run: ## Run the middleware against a local Redis
	go run ./cmd/server

.PHONY: dev-redis
dev-redis: ## Start an in-process Redis substitute (no Redis install needed)
	go run ./cmd/devredis

.PHONY: check-config
check-config: ## Validate config.yaml and exit
	go run ./cmd/server -check-config

.PHONY: fmt
fmt: ## Format all Go source
	gofmt -w cmd demo internal test

.PHONY: lint
lint: ## go vet + staticcheck, including the integration build tag
	go vet ./... && go vet -tags=integration ./...
	staticcheck ./... && staticcheck -tags=integration ./...

.PHONY: vuln
vuln: ## Scan dependencies for known vulnerabilities
	govulncheck ./...

.PHONY: test
test: ## Unit tests
	go test -count=1 ./test/unit/...

.PHONY: test-race
test-race: ## Unit tests under the race detector
	go test -count=1 -race ./test/unit/...

.PHONY: test-integration
test-integration: ## Integration tests against a real Redis
	REDIS_ADDR=$(REDIS_ADDR) go test -count=1 -tags=integration -timeout 15m ./test/integration/...

.PHONY: cover
cover: ## Full coverage report across every internal package
	REDIS_ADDR=$(REDIS_ADDR) go test -count=1 -tags=integration \
	  -coverpkg=$$(go list ./internal/... | paste -sd, -) \
	  -coverprofile=coverage.out \
	  ./test/unit/... ./test/integration/...
	go tool cover -func=coverage.out | tail -1
	go tool cover -html=coverage.out -o coverage.html
	@echo "report: coverage.html"

.PHONY: bench
bench: ## Benchmarks against a real Redis
	BENCH_REDIS_ADDR=$(REDIS_ADDR) go test -run XXX -bench . -benchmem \
	  -benchtime 3s -count 3 -timeout 60m ./test/bench/...

.PHONY: loadtest
loadtest: ## k6 load test (SCENARIO=overhead|throughput|ceiling|failover)
	k6 run loadtest/k6-script.js

.PHONY: verify
verify: fmt lint test-race test-integration ## Everything CI runs

.PHONY: docker
docker: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t rate-limiter:$(VERSION) .

.PHONY: up
up: ## Start the full demo stack
	docker compose up --build

.PHONY: down
down: ## Stop the demo stack
	docker compose down -v

.PHONY: clean
clean: ## Remove build and coverage artifacts
	rm -rf bin coverage.out coverage.html

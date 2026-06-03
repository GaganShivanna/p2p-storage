# Distributed P2P Storage System — developer tasks.
# macOS note: Control Center squats on :7000, so metadata uses :7100 locally.

MODULE := github.com/GaganShivanna/p2p-storage
GOBIN  := $(shell go env GOPATH)/bin

.PHONY: all build test vet short bench proto run clean tidy \
        docker k8s-render k8s-apply k8s-delete k8s-deploy k8s-smoke

all: vet test build

build: ## build all service binaries into ./bin
	go build -o bin/metadata ./cmd/metadata
	go build -o bin/peer ./cmd/peer
	go build -o bin/gateway ./cmd/gateway

test: ## run the full test suite
	go test ./...

short: ## run tests, skipping the heavy memory benchmark
	go test -short ./...

vet: ## static analysis
	go vet ./...

bench: ## run the streaming-vs-buffered memory test (BENCH_SIZE_MB to scale, e.g. 1024)
	go test ./internal/storage/ -run TestStreamingUsesConstantMemory -v

proto: ## regenerate gRPC stubs from proto/p2p.proto
	PATH="$(PATH):$(GOBIN)" protoc \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		proto/p2p.proto

run: build ## launch a local cluster + upload/download round-trip
	./scripts/run-local.sh

chaos: build ## fault-tolerance demo: kill a peer, verify <30s replica recovery
	./scripts/chaos-test.sh

clean: ## remove build and local runtime artifacts
	rm -rf bin .smoke data

tidy: ## tidy go.mod/go.sum
	go mod tidy

IMAGE ?= p2p-storage:latest

docker: ## build the container image (all three binaries)
	docker build -t $(IMAGE) .

k8s-render: ## render manifests to k8s/rendered.yaml (no cluster required)
	kubectl kustomize k8s/ > k8s/rendered.yaml
	@echo "wrote k8s/rendered.yaml"

k8s-apply: ## apply manifests (cluster must be running; image must be available)
	kubectl apply -k k8s/

k8s-delete: ## remove the p2p namespace and all resources
	kubectl delete -k k8s/ --ignore-not-found

k8s-deploy: ## build image, load into cluster, apply, smoke test
	IMAGE=$(IMAGE) ./scripts/deploy-k8s.sh

k8s-smoke: ## upload/download smoke test via port-forward
	./scripts/k8s-smoke-test.sh

observability: ## start local Prometheus + Grafana (cluster must be running on host)
	docker compose -f monitoring/docker-compose.yml up -d

observability-down: ## stop Prometheus + Grafana stack
	docker compose -f monitoring/docker-compose.yml down

# Edge Object Storage Makefile

CLUSTER_NAME ?= edge-obj
NAMESPACE ?= edge-obj
REGISTRY ?= edge-obj
TAG ?= latest

# Rust components
COMPONENTS = coordinator storage-node gateway repairer

.PHONY: help build test clean docker-build docker-load k3d-up k3d-down deploy undeploy e2e-test

help: ## Show this help message
	@echo "Edge Object Storage - Development Commands"
	@echo ""
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-15s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build all Rust components
	cargo build --release

test: ## Run unit tests
	cargo test

test-storage: ## Test storage-node only
	cargo test -p storage-node

test-coordinator: ## Test coordinator only  
	cargo test -p coordinator

test-gateway: ## Test gateway only
	cargo test -p gateway

clean: ## Clean build artifacts
	cargo clean
	docker system prune -f

# Docker targets
docker-build: ## Build Docker images for all components
	@echo "Building Docker images..."
	@for component in $(COMPONENTS); do \
		echo "Building $$component..."; \
		docker build -f docker/$$component.Dockerfile -t $(REGISTRY)/$$component:$(TAG) .; \
	done

docker-load: ## Load Docker images into k3d cluster
	@echo "Loading images into k3d cluster $(CLUSTER_NAME)..."
	@for component in $(COMPONENTS); do \
		echo "Loading $$component..."; \
		k3d image import $(REGISTRY)/$$component:$(TAG) -c $(CLUSTER_NAME); \
	done

# Create basic Dockerfiles
docker-files: ## Create basic Dockerfiles
	@mkdir -p docker
	@for component in $(COMPONENTS); do \
		echo "Creating Dockerfile for $$component..."; \
		cat > docker/$$component.Dockerfile << 'EOF'; \
FROM rust:1.75-slim as builder; \
WORKDIR /app; \
COPY Cargo.toml Cargo.lock ./; \
COPY crates/ ./crates/; \
RUN apt-get update && apt-get install -y pkg-config libssl-dev; \
RUN cargo build --release --bin $$component; \
FROM debian:bookworm-slim; \
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*; \
COPY --from=builder /app/target/release/$$component /usr/local/bin/$$component; \
EXPOSE 8080; \
CMD ["$$component"]; \
EOF \
	done

# k3d cluster management
k3d-up: ## Create k3d cluster
	./scripts/k3d-up.sh

k3d-down: ## Delete k3d cluster
	./scripts/k3d-down.sh

k3d-restart: k3d-down k3d-up ## Restart k3d cluster

# Deployment
deploy: ## Deploy to k3d cluster using Helm
	helm upgrade --install $(CLUSTER_NAME) deploy/helm/edge-obj \
		--namespace $(NAMESPACE) \
		--create-namespace \
		--wait

undeploy: ## Remove deployment from k3d cluster
	helm uninstall $(CLUSTER_NAME) -n $(NAMESPACE) || true
	kubectl delete namespace $(NAMESPACE) || true

redeploy: undeploy deploy ## Redeploy everything

# Development workflow
dev-up: k3d-up docker-files docker-build docker-load deploy ## Full dev environment setup

dev-down: undeploy k3d-down ## Tear down dev environment

# Testing  
e2e-test: ## Run end-to-end tests (requires running cluster)
	./scripts/run-e2e-tests.sh

e2e-test-basic: ## Run basic e2e tests only
	./scripts/run-e2e-tests.sh basic-operations

e2e-test-chaos: ## Run chaos testing scenarios
	./scripts/run-e2e-tests.sh continuous-chaos

e2e-test-full: ## Run comprehensive e2e tests
	./scripts/run-e2e-tests.sh all

# Show cluster status
status: ## Show cluster and deployment status
	@echo "=== k3d Cluster ==="
	k3d cluster list
	@echo "\n=== Kubernetes Nodes ==="
	kubectl get nodes -o wide
	@echo "\n=== Edge Object Pods ==="
	kubectl get pods -n $(NAMESPACE) -o wide
	@echo "\n=== Services ==="
	kubectl get svc -n $(NAMESPACE)
	@echo "\n=== Helm Releases ==="
	helm list -n $(NAMESPACE)

logs: ## Show logs from all components
	kubectl logs -n $(NAMESPACE) -l app.kubernetes.io/name=edge-obj --tail=100 -f

logs-%: ## Show logs for specific component (e.g. make logs-gateway)
	kubectl logs -n $(NAMESPACE) -l app.kubernetes.io/component=$* --tail=100 -f

# Port forwarding for local access
port-forward-gateway: ## Port forward gateway to localhost:8082
	kubectl port-forward -n $(NAMESPACE) service/$(CLUSTER_NAME)-gateway 8082:8082

port-forward-coordinator: ## Port forward coordinator to localhost:8081  
	kubectl port-forward -n $(NAMESPACE) service/$(CLUSTER_NAME)-coordinator 8081:8081

# Testing with AWS CLI (requires awscli-local)
s3-test: ## Test S3 operations using AWS CLI
	@echo "Creating test bucket..."
	aws --endpoint-url=http://localhost:8082 s3 mb s3://test-bucket || true
	@echo "Uploading test file..."
	echo "Hello Edge Object Storage!" | aws --endpoint-url=http://localhost:8082 s3 cp - s3://test-bucket/hello.txt
	@echo "Listing objects..."
	aws --endpoint-url=http://localhost:8082 s3 ls s3://test-bucket/
	@echo "Downloading file..."
	aws --endpoint-url=http://localhost:8082 s3 cp s3://test-bucket/hello.txt -
	@echo "Deleting file..."
	aws --endpoint-url=http://localhost:8082 s3 rm s3://test-bucket/hello.txt
	@echo "Deleting bucket..."
	aws --endpoint-url=http://localhost:8082 s3 rb s3://test-bucket
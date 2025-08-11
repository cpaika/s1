#!/bin/bash
set -e

CLUSTER_NAME=${CLUSTER_NAME:-edge-obj}
AGENTS=${AGENTS:-3}
NAMESPACE=${NAMESPACE:-edge-obj}

echo "Creating k3d cluster: $CLUSTER_NAME with $AGENTS agent nodes"

# Delete existing cluster if it exists
k3d cluster delete $CLUSTER_NAME 2>/dev/null || true

# Create cluster with 3 agent nodes and 1 server
k3d cluster create $CLUSTER_NAME \
    --servers 1 \
    --agents $AGENTS \
    --port "8082:80@loadbalancer" \
    --k3s-arg "--disable=traefik@server:*" \
    --wait

# Create namespace
kubectl create namespace $NAMESPACE --dry-run=client -o yaml | kubectl apply -f -

# Set context to use our namespace
kubectl config set-context --current --namespace=$NAMESPACE

echo "k3d cluster '$CLUSTER_NAME' is ready!"
echo "Namespace: $NAMESPACE"
echo "Gateway will be available at: http://localhost:8082"

# Show cluster info
kubectl get nodes
kubectl get namespaces

echo ""
echo "Next steps:"
echo "1. Build and load container images: make docker-build docker-load"  
echo "2. Deploy with Helm: helm upgrade --install edge-obj deploy/helm/edge-obj"
echo "3. Run tests: cargo test --test e2e_k3d_smoke"
#!/bin/bash
set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Configuration
CLUSTER_NAME="edge-obj-cluster"
NAMESPACE="edge-obj"
TEST_SUITE="${1:-all}"

echo -e "${BLUE}🚀 Starting Edge Object Store E2E Tests${NC}"
echo -e "${BLUE}Test Suite: ${TEST_SUITE}${NC}"
echo ""

# Function to cleanup on exit
cleanup() {
    echo -e "${YELLOW}🧹 Cleaning up...${NC}"
    if [ "$SKIP_CLEANUP" != "true" ]; then
        kubectl delete namespace $NAMESPACE --ignore-not-found=true
        echo -e "${GREEN}✅ Cleanup completed${NC}"
    else
        echo -e "${YELLOW}⚠️  Skipping cleanup (SKIP_CLEANUP=true)${NC}"
    fi
}
trap cleanup EXIT

# Check if k3d cluster is running
echo -e "${BLUE}🔍 Checking k3d cluster status...${NC}"
if ! k3d cluster list | grep -q $CLUSTER_NAME; then
    echo -e "${RED}❌ k3d cluster '$CLUSTER_NAME' not found${NC}"
    echo -e "${YELLOW}💡 Run './scripts/k3d-up.sh' to create the cluster${NC}"
    exit 1
fi

# Check if cluster is running
if ! k3d cluster list | grep $CLUSTER_NAME | grep -q "running"; then
    echo -e "${YELLOW}⚠️  Starting k3d cluster...${NC}"
    k3d cluster start $CLUSTER_NAME
fi

# Wait for cluster to be ready
echo -e "${BLUE}⏳ Waiting for cluster to be ready...${NC}"
kubectl wait --for=condition=Ready nodes --all --timeout=120s

# Create namespace
echo -e "${BLUE}🔧 Setting up test environment...${NC}"
kubectl create namespace $NAMESPACE --dry-run=client -o yaml | kubectl apply -f -

# Build Docker images if needed
echo -e "${BLUE}🏗️  Building Docker images...${NC}"
cd "$(dirname "$0")/.."

# Check if images exist, build if not
images=("edge-obj-coordinator" "edge-obj-storage-node" "edge-obj-gateway" "edge-obj-repairer")
for image in "${images[@]}"; do
    if ! docker images | grep -q $image; then
        echo -e "${YELLOW}📦 Building $image...${NC}"
        make docker-build
        break
    fi
done

# Import images to k3d if needed
echo -e "${BLUE}📥 Importing images to k3d cluster...${NC}"
for image in "${images[@]}"; do
    k3d image import ${image}:latest -c $CLUSTER_NAME || true
done

# Deploy services using Helm
echo -e "${BLUE}⚙️  Deploying services...${NC}"
helm upgrade --install edge-obj ./deploy/helm/edge-obj \
    --namespace $NAMESPACE \
    --set image.tag=latest \
    --set image.pullPolicy=Never \
    --wait \
    --timeout=300s

# Wait for all pods to be ready
echo -e "${BLUE}⏳ Waiting for all pods to be ready...${NC}"
kubectl wait --for=condition=Ready pods --all -n $NAMESPACE --timeout=300s

# Port forward services for testing
echo -e "${BLUE}🌐 Setting up port forwarding...${NC}"
kubectl port-forward -n $NAMESPACE svc/edge-obj-gateway 8082:8082 &
GATEWAY_PID=$!

kubectl port-forward -n $NAMESPACE svc/edge-obj-coordinator 8081:8081 &
COORDINATOR_PID=$!

# Port forward storage nodes to different ports
kubectl port-forward -n $NAMESPACE svc/edge-obj-storage-node-0 8080:8080 &
STORAGE0_PID=$!

kubectl port-forward -n $NAMESPACE svc/edge-obj-storage-node-1 8083:8080 &
STORAGE1_PID=$!

kubectl port-forward -n $NAMESPACE svc/edge-obj-storage-node-2 8084:8080 &
STORAGE2_PID=$!

# Function to cleanup port forwarding
cleanup_ports() {
    echo -e "${YELLOW}🔌 Stopping port forwarding...${NC}"
    kill $GATEWAY_PID $COORDINATOR_PID $STORAGE0_PID $STORAGE1_PID $STORAGE2_PID 2>/dev/null || true
}
trap 'cleanup_ports; cleanup' EXIT

# Wait a bit for port forwarding to stabilize
sleep 5

# Build and run E2E tests
echo -e "${BLUE}🧪 Building E2E tests...${NC}"
cd e2e-tests
cargo build --release

echo -e "${BLUE}🏃 Running E2E tests...${NC}"
echo ""

# Set environment variables for tests
export RUST_LOG=info
export GATEWAY_URL=http://localhost:8082
export COORDINATOR_URL=http://localhost:8081

# Run the tests
if cargo run --release -- $TEST_SUITE; then
    echo ""
    echo -e "${GREEN}✅ All E2E tests passed!${NC}"
    exit 0
else
    echo ""
    echo -e "${RED}❌ Some E2E tests failed!${NC}"
    
    # Print pod status for debugging
    echo -e "${YELLOW}🔍 Pod status for debugging:${NC}"
    kubectl get pods -n $NAMESPACE -o wide
    
    echo -e "${YELLOW}🔍 Recent pod logs:${NC}"
    for pod in $(kubectl get pods -n $NAMESPACE -o jsonpath='{.items[*].metadata.name}'); do
        echo -e "${BLUE}--- Logs from $pod ---${NC}"
        kubectl logs -n $NAMESPACE $pod --tail=20 || true
        echo ""
    done
    
    exit 1
fi
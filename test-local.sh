#!/bin/bash
# Script to test services locally without k3d

set -e

echo "Starting local test environment..."

# Kill any existing processes
pkill -f storage-node || true
pkill -f coordinator || true
pkill -f gateway || true
pkill -f repairer || true

# Create temp directories
TEMP_DIR=$(mktemp -d)
mkdir -p $TEMP_DIR/storage-{0,1,2}
mkdir -p $TEMP_DIR/coordinator

echo "Starting services..."

# Start storage nodes
cargo run --bin storage-node -- --bind-addr=0.0.0.0:8080 --data-dir=$TEMP_DIR/storage-0 --node-id=node-0 > $TEMP_DIR/storage-0.log 2>&1 &
cargo run --bin storage-node -- --bind-addr=0.0.0.0:8083 --data-dir=$TEMP_DIR/storage-1 --node-id=node-1 > $TEMP_DIR/storage-1.log 2>&1 &
cargo run --bin storage-node -- --bind-addr=0.0.0.0:8084 --data-dir=$TEMP_DIR/storage-2 --node-id=node-2 > $TEMP_DIR/storage-2.log 2>&1 &

# Wait for storage nodes
sleep 5

# Start coordinator
cargo run --bin coordinator -- \
    --bind-addr=0.0.0.0:8081 \
    --db-path=$TEMP_DIR/coordinator/db \
    --storage-nodes=http://localhost:8080,http://localhost:8083,http://localhost:8084 \
    --k=2 --m=1 > $TEMP_DIR/coordinator.log 2>&1 &

# Wait for coordinator
sleep 3

# Start gateway
cargo run --bin gateway -- \
    --bind-addr=0.0.0.0:8082 \
    --coordinator-endpoint=http://localhost:8081 > $TEMP_DIR/gateway.log 2>&1 &

# Wait for gateway
sleep 3

echo "Services started. Testing basic functionality..."

# Test bucket creation
curl -s -X PUT http://localhost:8082/test-bucket
echo

# Test object upload
echo "Hello, world!" | curl -s -X PUT -T - http://localhost:8082/test-bucket/test-object
echo

# Test object download
curl -s http://localhost:8082/test-bucket/test-object
echo

# Test object list
curl -s http://localhost:8082/test-bucket
echo

echo -e "\nLogs are in: $TEMP_DIR"
echo "Press Ctrl+C to stop services..."

# Keep running
wait
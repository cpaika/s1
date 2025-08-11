# Edge Object Storage

A production-ready S3-compatible object store with erasure coding designed for 3-node edge clusters running k3s/k3d.

## Features

- **S3 Compatibility**: Standard S3 API (CreateBucket, PutObject, GetObject, ListObjects, etc.)
- **Erasure Coding**: Reed-Solomon encoding for data durability (configurable k+m shards)
- **Edge Optimized**: Designed for 3+ node clusters with automatic placement and repair
- **No TLS**: Plain HTTP for simplified edge deployments
- **Microservices**: Clean separation of concerns (Gateway, Coordinator, Storage Nodes, Repairer)
- **Kubernetes Native**: Helm charts and k3d testing environment

## Architecture

```
┌─────────────┐    ┌──────────────┐    ┌─────────────────┐
│   Gateway   │───▶│ Coordinator  │───▶│  Storage Nodes  │
│   (S3 API)  │    │ (Metadata +  │    │   (k+m shards)  │
│             │    │  Placement)  │    │                 │
└─────────────┘    └──────────────┘    └─────────────────┘
                           │                      ▲
                           ▼                      │
                   ┌──────────────┐               │
                   │   Repairer   │──────────────┘
                   │ (Background  │
                   │   Healing)   │
                   └──────────────┘
```

### Components

1. **Gateway**: S3-compatible HTTP API, handles erasure encoding/decoding
2. **Coordinator**: Metadata store and placement decisions using embedded database
3. **Storage Nodes**: Fragment storage with atomic writes and range reads (DaemonSet)
4. **Repairer**: Background verification and reconstruction of missing shards

## Quick Start

### Prerequisites

- Docker
- k3d
- kubectl
- Helm
- Rust (for development)

### Development Setup

1. **Start k3d cluster**:
   ```bash
   make k3d-up
   ```

2. **Build and deploy**:
   ```bash
   make dev-up
   ```

3. **Test S3 operations**:
   ```bash
   # Port forward gateway
   make port-forward-gateway &
   
   # Test with AWS CLI
   make s3-test
   ```

### Manual Steps

1. **Create k3d cluster**:
   ```bash
   ./scripts/k3d-up.sh
   ```

2. **Build images**:
   ```bash
   make docker-files
   make docker-build
   make docker-load
   ```

3. **Deploy with Helm**:
   ```bash
   helm upgrade --install edge-obj deploy/helm/edge-obj --namespace edge-obj --create-namespace
   ```

4. **Check status**:
   ```bash
   make status
   ```

## Configuration

### Erasure Coding Settings

Default configuration is k=2, m=1 (2 data + 1 parity shard) for 3-node clusters:

```yaml
storage:
  k: 2  # Data shards
  m: 1  # Parity shards
  nodeCount: 3
```

### Recommended Settings by Node Count

- **3 nodes**: k=2, m=1 (can lose 1 node)
- **4 nodes**: k=2, m=2 (can lose 2 nodes)  
- **5 nodes**: k=3, m=2 (can lose 2 nodes)
- **6+ nodes**: k=n/2, m=n/3 (balanced performance/durability)

## Testing

### Unit Tests
```bash
make test
```

### Integration Tests
```bash
# Test individual components
make test-storage
make test-coordinator
make test-gateway
```

### End-to-End Tests
```bash
# Requires running k3d cluster
make e2e-test
make e2e-test-full
```

### Load Testing with Chaos
```bash
# Enable evaluation job in values.yaml
helm upgrade edge-obj deploy/helm/edge-obj --set eval.enabled=true

# Watch results
kubectl logs -f jobs/edge-obj-eval -n edge-obj
```

## S3 API Support

### Supported Operations

- ✅ CreateBucket, DeleteBucket, ListBuckets
- ✅ PutObject, GetObject, HeadObject, DeleteObject  
- ✅ ListObjectsV2 (prefix, delimiter, continuation tokens)
- ✅ Range GET requests
- ✅ Conditional headers (If-None-Match, If-Modified-Since)
- ✅ Correct S3 error codes and XML responses

### Not Supported

- ❌ Authentication/authorization
- ❌ Multipart uploads
- ❌ Presigned URLs
- ❌ Server-side encryption (SSE)
- ❌ Object versioning
- ❌ CORS, Lifecycle, Notifications

## Development

### Project Structure

```
edge-obj/
├── crates/
│   ├── common/          # Shared types and utilities
│   ├── coordinator/     # Metadata and placement service
│   ├── storage-node/    # Fragment storage service  
│   ├── gateway/         # S3 API service
│   ├── repairer/        # Background repair service
│   └── eval/            # Evaluation and chaos testing
├── deploy/helm/edge-obj/ # Kubernetes Helm chart
├── scripts/             # k3d cluster management
├── e2e-tests/           # End-to-end tests with chaos scenarios
└── tests/               # Integration tests
```

### Adding Features

1. Update `crates/common/src/types.rs` for shared types
2. Implement logic in appropriate service crate
3. Add unit tests in the same crate
4. Add integration tests in `tests/`
5. Update Helm chart if needed

### Debugging

```bash
# Show all logs
make logs

# Show specific component logs
make logs-gateway
make logs-coordinator
make logs-storage

# Port forward for direct access
make port-forward-gateway
make port-forward-coordinator
```

## Testing

### End-to-End Testing

The project includes comprehensive e2e tests that run against a live k3d cluster:

```bash
# Run all e2e tests
make e2e-test

# Run specific test suites
make e2e-test-basic       # Basic operations only
make e2e-test-chaos       # Chaos testing only

# Manual test execution
./scripts/run-e2e-tests.sh
```

**Test Coverage:**
- ✅ Basic S3 operations (bucket/object CRUD, range GET)
- ✅ Concurrent operations and race condition testing
- ✅ Different object sizes (1KB to 10MB)
- ✅ Erasure coding resilience under node failures
- ✅ Coordinator and Gateway failure recovery
- ✅ Continuous chaos testing with pod deletion
- ✅ Read-after-write consistency validation
- ✅ Data integrity verification after repairs

**Chaos Testing Features:**
- Random pod deletion during operations
- Network partition simulation  
- Service restart scenarios
- Real-time operation success rate tracking
- Automatic cluster health verification

### Unit and Integration Tests

```bash
# Unit tests for individual components
make test

# Component-specific tests
make test-storage
make test-coordinator  
make test-gateway

# Integration tests with local processes
cargo test --test integration_test
```

## Monitoring

All components expose Prometheus metrics at `/metrics`:

- **Gateway**: Request rates, erasure coding performance, bytes transferred
- **Coordinator**: Placement decisions, cluster health, metadata operations
- **Storage Nodes**: Shard operations, disk usage, health status
- **Repairer**: Repair operations, missing shards detected

## Production Considerations

### Durability

- **k=2, m=1**: Can lose 1 node, ~66% storage efficiency
- **k=3, m=2**: Can lose 2 nodes, ~60% storage efficiency
- Repairer automatically restores redundancy after failures

### Performance

- Writes require k+m storage nodes to be available
- Reads only need k storage nodes (degraded reads possible)
- Gateway handles erasure coding, coordinator is lightweight
- Storage nodes use atomic writes with fsync for durability

### Scaling

- Add more storage nodes by scaling the DaemonSet
- Multiple gateway replicas for load balancing
- Single coordinator instance (HA not implemented yet)
- Repairer can be replicated but will coordinate work

## License

MIT License - see LICENSE file for details.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Add tests for new functionality
4. Ensure all tests pass: `make test && make e2e-test`  
5. Submit a pull request

## Support

For issues and questions:
- Create GitHub issues for bugs
- Check `make logs` for debugging information
- Review Helm chart values for configuration options
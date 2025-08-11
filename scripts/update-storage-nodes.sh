#!/bin/bash
# Script to update coordinator with actual storage node endpoints

NAMESPACE="edge-obj"

# Get storage node pod IPs
STORAGE_NODES=$(kubectl get pods -n $NAMESPACE -l app.kubernetes.io/component=storage-node -o jsonpath='{range .items[*]}http://{.status.podIP}:8080{","}{end}' | sed 's/,$//')

echo "Storage nodes: $STORAGE_NODES"

# Update the ConfigMap
kubectl create configmap edge-obj-storage-nodes \
  --from-literal=storage-nodes="$STORAGE_NODES" \
  --namespace=$NAMESPACE \
  --dry-run=client -o yaml | kubectl apply -f -

# Restart coordinator to pick up new config
kubectl rollout restart deployment edge-obj-coordinator -n $NAMESPACE
#!/bin/bash
set -e

CLUSTER_NAME=${CLUSTER_NAME:-edge-obj}

echo "Deleting k3d cluster: $CLUSTER_NAME"

# Delete the cluster
k3d cluster delete $CLUSTER_NAME

echo "k3d cluster '$CLUSTER_NAME' has been deleted!"
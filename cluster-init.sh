#!/bin/sh
set -e

echo "--- Checking cluster state ---"
STATE=$(redis-cli -h redis-node-1 -p 7001 CLUSTER INFO | grep "^cluster_state:" | tr -d "\r\n")
echo "State detected: [$STATE]"

if [ "$STATE" = "cluster_state:ok" ]; then
  echo "Cluster already healthy — keeping existing data. Done."
  exit 0
fi

echo "Cluster not ready — resetting all nodes..."
redis-cli -h redis-node-1 -p 7001 FLUSHALL
redis-cli -h redis-node-1 -p 7001 CLUSTER RESET HARD
redis-cli -h redis-node-2 -p 7002 FLUSHALL
redis-cli -h redis-node-2 -p 7002 CLUSTER RESET HARD
redis-cli -h redis-node-3 -p 7003 FLUSHALL
redis-cli -h redis-node-3 -p 7003 CLUSTER RESET HARD
redis-cli -h redis-node-4 -p 7004 FLUSHALL
redis-cli -h redis-node-4 -p 7004 CLUSTER RESET HARD
redis-cli -h redis-node-5 -p 7005 FLUSHALL
redis-cli -h redis-node-5 -p 7005 CLUSTER RESET HARD
redis-cli -h redis-node-6 -p 7006 FLUSHALL
redis-cli -h redis-node-6 -p 7006 CLUSTER RESET HARD

sleep 2

echo "Creating cluster..."
redis-cli --cluster create \
  redis-node-1:7001 \
  redis-node-2:7002 \
  redis-node-3:7003 \
  redis-node-4:7004 \
  redis-node-5:7005 \
  redis-node-6:7006 \
  --cluster-replicas 1 --cluster-yes

echo "Cluster created successfully!"
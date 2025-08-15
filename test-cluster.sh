#!/bin/bash

# Comprehensive test script for the replicated KV store cluster

set -e

echo "KV Store Cluster Test Script"
echo "============================"

# Configuration
CLUSTER_URL="http://localhost"
NODE1_URL="http://localhost:8080"
NODE2_URL="http://localhost:8081"
NODE3_URL="http://localhost:8082"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Function to print colored output
print_status() {
    local status=$1
    local message=$2
    if [ "$status" = "PASS" ]; then
        echo -e "${GREEN}✓ $message${NC}"
    elif [ "$status" = "FAIL" ]; then
        echo -e "${RED}✗ $message${NC}"
    elif [ "$status" = "INFO" ]; then
        echo -e "${YELLOW}ℹ $message${NC}"
    fi
}

# Function to wait for service to be ready
wait_for_service() {
    local url=$1
    local name=$2
    local max_attempts=30
    local attempt=1

    print_status "INFO" "Waiting for $name to be ready..."
    
    while [ $attempt -le $max_attempts ]; do
        if curl -s -f "$url/health" > /dev/null 2>&1; then
            print_status "PASS" "$name is ready"
            return 0
        fi
        
        echo -n "."
        sleep 2
        attempt=$((attempt + 1))
    done
    
    print_status "FAIL" "$name did not become ready within $((max_attempts * 2)) seconds"
    return 1
}

# Function to test basic cluster health
test_cluster_health() {
    print_status "INFO" "Testing cluster health..."
    
    # Test individual nodes
    for i in 1 2 3; do
        local node_url="http://localhost:808$((i-1))"
        if curl -s -f "$node_url/health" > /dev/null; then
            print_status "PASS" "Node $i is healthy"
        else
            print_status "FAIL" "Node $i is not healthy"
        fi
    done
    
    # Test load balancer
    if curl -s -f "$CLUSTER_URL/health" > /dev/null; then
        print_status "PASS" "Load balancer is healthy"
    else
        print_status "FAIL" "Load balancer is not healthy"
    fi
}

# Function to test cluster status
test_cluster_status() {
    print_status "INFO" "Testing cluster status..."
    
    local cluster_status=$(curl -s "$CLUSTER_URL/api/v1/cluster" | jq -r '.total_nodes // "unknown"')
    if [ "$cluster_status" = "3" ]; then
        print_status "PASS" "Cluster reports 3 nodes"
    else
        print_status "FAIL" "Cluster reports $cluster_status nodes (expected 3)"
    fi
    
    # Check for leader election
    local leader_count=0
    for i in 1 2 3; do
        local node_url="http://localhost:808$((i-1))"
        local is_leader=$(curl -s "$node_url/api/v1/status" | jq -r '.is_leader // false')
        if [ "$is_leader" = "true" ]; then
            leader_count=$((leader_count + 1))
            print_status "PASS" "Node $i is the leader"
        fi
    done
    
    if [ "$leader_count" -eq 1 ]; then
        print_status "PASS" "Exactly one leader elected"
    else
        print_status "FAIL" "Found $leader_count leaders (expected 1)"
    fi
}

# Function to test replication
test_replication() {
    print_status "INFO" "Testing data replication..."
    
    # Write data through load balancer
    local test_key="replication_test_$(date +%s)"
    local test_value="replicated_value_$(date +%s)"
    
    print_status "INFO" "Writing test data: $test_key = $test_value"
    
    local write_result=$(curl -s -X PUT "$CLUSTER_URL/api/v1/put?key=$test_key" -d "$test_value" | jq -r '.status // "error"')
    if [ "$write_result" = "success" ]; then
        print_status "PASS" "Write operation successful"
    else
        print_status "FAIL" "Write operation failed: $write_result"
        return 1
    fi
    
    # Wait for replication (increased time for Raft consensus)
    sleep 1
    
    # Read from each node directly
    local success_count=0
    for i in 1 2 3; do
        local node_url="http://localhost:808$((i-1))"
        local url="${node_url}/api/v1/get?key=${test_key}"
        print_status "INFO" "URL to hit: $url"
        local read_value=$(curl -s "$url" 2>/dev/null || echo "ERROR")
        print_status "INFO" "Node $i read value: $read_value (from $node_url)"
        if [ "$read_value" = "$test_value" ]; then
            print_status "PASS" "Node $i has replicated data"
            success_count=$((success_count + 1))
        else
            print_status "FAIL" "Node $i does not have replicated data (got: $read_value)"
        fi
    done
    
    if [ "$success_count" -eq 3 ]; then
        print_status "PASS" "Data successfully replicated to all nodes"
    else
        print_status "FAIL" "Data replicated to only $success_count/3 nodes"
    fi
}

# Function to test failover
test_failover() {
    print_status "INFO" "Testing automatic failover..."
    
    # Find current leader
    local leader_port=""
    local leader_node=""
    for i in 1 2 3; do
        local node_url="http://localhost:808$((i-1))"
        local is_leader=$(curl -s "$node_url/api/v1/status" 2>/dev/null | jq -r '.is_leader // false')
        if [ "$is_leader" = "true" ]; then
            leader_port="808$((i-1))"
            leader_node="kvstore-node$i"
            print_status "INFO" "Current leader is Node $i (port $leader_port)"
            break
        fi
    done
    
    if [ -z "$leader_port" ]; then
        print_status "FAIL" "No leader found for failover test"
        return 1
    fi
    
    # Write test data before failover
    local failover_key="failover_test_$(date +%s)"
    local failover_value="pre_failover_$(date +%s)"
    
    curl -s -X PUT "$CLUSTER_URL/api/v1/put?key=$failover_key" -d "$failover_value" > /dev/null
    
    # Simulate node failure (stop the leader container)
    print_status "INFO" "Simulating leader failure (stopping $leader_node)..."
    docker-compose stop "$leader_node" > /dev/null 2>&1
    
    # Wait for new leader election
    print_status "INFO" "Waiting for new leader election..."
    sleep 10
    
    # Check if new leader was elected
    local new_leader_found=false
    for i in 1 2 3; do
        local node_url="http://localhost:808$((i-1))"
        local is_leader=$(curl -s "$node_url/api/v1/status" 2>/dev/null | jq -r '.is_leader // false' || echo "false")
        if [ "$is_leader" = "true" ]; then
            print_status "PASS" "New leader elected: Node $i"
            new_leader_found=true
            break
        fi
    done
    
    if [ "$new_leader_found" = "false" ]; then
        print_status "FAIL" "No new leader elected after failover"
        # Restart the stopped node
        docker-compose start "$leader_node" > /dev/null 2>&1
        return 1
    fi
    
    # Test if cluster is still functional
    local post_failover_key="post_failover_$(date +%s)"
    local post_failover_value="after_failover_$(date +%s)"
    
    local write_result=$(curl -s -X PUT "$CLUSTER_URL/api/v1/put?key=$post_failover_key" -d "$post_failover_value" 2>/dev/null | jq -r '.status // "error"')
    if [ "$write_result" = "success" ]; then
        print_status "PASS" "Cluster accepts writes after failover"
    else
        print_status "FAIL" "Cluster cannot accept writes after failover"
    fi
    
    # Verify data consistency
    sleep 2
    local read_result=$(curl -s "$CLUSTER_URL/api/v1/get?key=$failover_key" 2>/dev/null || echo "ERROR")
    if [ "$read_result" = "$failover_value" ]; then
        print_status "PASS" "Pre-failover data is still accessible"
    else
        print_status "FAIL" "Pre-failover data is not accessible"
    fi
    
    # Restart the failed node
    print_status "INFO" "Restarting failed node..."
    docker-compose start "$leader_node" > /dev/null 2>&1
    
    # Wait for it to rejoin
    sleep 10
    wait_for_service "http://localhost:$leader_port" "Restarted node"
    
    print_status "PASS" "Failover test completed"
}

# Function to test performance under load
test_performance() {
    print_status "INFO" "Testing cluster performance..."
    
    local start_time=$(date +%s.%N)
    local write_count=100
    local success_count=0
    
    for i in $(seq 1 $write_count); do
        local key="perf_test_$i"
        local value="performance_value_$i"
        
        if curl -s -X PUT "$CLUSTER_URL/api/v1/put?key=$key" -d "$value" > /dev/null 2>&1; then
            success_count=$((success_count + 1))
        fi
    done
    
    local end_time=$(date +%s.%N)
    local duration=$(echo "$end_time - $start_time" | bc)
    local throughput=$(echo "scale=2; $success_count / $duration" | bc)
    
    print_status "PASS" "Performance test: $success_count/$write_count writes in ${duration}s (${throughput} writes/sec)"
}

# Main test execution
main() {
    print_status "INFO" "Starting cluster tests..."
    
    # Wait for all services to be ready
    wait_for_service "$NODE1_URL" "Node 1" || exit 1
    wait_for_service "$NODE2_URL" "Node 2" || exit 1
    wait_for_service "$NODE3_URL" "Node 3" || exit 1
    wait_for_service "$CLUSTER_URL" "Load Balancer" || exit 1
    
    # Wait for cluster to stabilize
    sleep 10
    
    # Run tests
    test_cluster_health
   test_cluster_status
    test_replication
    test_failover
    test_performance
    
    print_status "INFO" "All tests completed!"
    
    # Show final cluster status
    echo ""
    print_status "INFO" "Final cluster status:"
    curl -s "$CLUSTER_URL/api/v1/cluster" | jq '.'
}

# Check dependencies
check_dependencies() {
    for cmd in curl jq bc docker-compose; do
        if ! command -v $cmd > /dev/null; then
            print_status "FAIL" "Required command not found: $cmd"
            exit 1
        fi
    done
}

# Run the tests
check_dependencies
main

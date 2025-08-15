# High-Performance Distributed Key-Value Store

A high-performance, persistent key-value s### 8. Node Status
```bash
curl "http://localhost:8080/api/v1/status"
```

### 🔥 **9. Cluster Status** (BONUS FEATURE)
```bash
curl "http://localhost/api/v1/cluster" | jq .
```

## 🧪 **Testing the Bonus Features**

### Comprehensive Cluster Testing
```bash
# Run full cluster test suite (includes failover testing)
chmod +x test-cluster.sh
./test-cluster.sh
```

### Manual Failover Testing
```bash
# 1. Start cluster
docker-compose up -d

# 2. Find current leader
curl http://localhost:8080/api/v1/status | jq '.is_leader'
curl http://localhost:8081/api/v1/status | jq '.is_leader'  
curl http://localhost:8082/api/v1/status | jq '.is_leader'

# 3. Write some data
curl -X PUT "http://localhost/api/v1/put?key=test" -d "before_failover"

# 4. Stop the leader node (simulate failure)
docker-compose stop kvstore-node1  # if node1 was leader

# 5. Verify automatic failover (new leader elected)
sleep 10
curl http://localhost:8081/api/v1/status | jq '.is_leader'  # Should be true
curl http://localhost:8082/api/v1/status | jq '.is_leader'  # Should be true

# 6. Verify data is still accessible
curl "http://localhost/api/v1/get?key=test"  # Should return "before_failover"

# 7. Write new data after failover
curl -X PUT "http://localhost/api/v1/put?key=test2" -d "after_failover"

# 8. Restart failed node
docker-compose start kvstore-node1

# 9. Verify cluster is healthy
curl "http://localhost/api/v1/cluster" | jq '.healthy_nodes'  # Should be 3
```

### Replication Testing
```bash
# Write to cluster
curl -X PUT "http://localhost/api/v1/put?key=replicated" -d "test_value"

# Read from each node directly (should all have the data)
curl "http://localhost:8080/api/v1/get?key=replicated"  # Node 1
curl "http://localhost:8081/api/v1/get?key=replicated"  # Node 2  
curl "http://localhost:8082/api/v1/get?key=replicated"  # Node 3
# All should return "test_value"
``` implemented in Go using LSM-tree architecture with **Raft consensus for replication and automatic failover**. This implementation focuses on achieving low latency, high throughput, crash safety, and distributed reliability.

## 🌟 **BONUS FEATURES IMPLEMENTED**

### ✅ **1. Multi-Node Data Replication**
- **Raft Consensus Algorithm**: Full implementation of Raft for distributed consensus
- **Automatic Leader Election**: Ensures single leader for write coordination
- **Log Replication**: All writes replicated to majority of nodes before commit
- **Consistent Read/Write**: Strong consistency across the cluster

### ✅ **2. Automatic Failover**  
- **Leader Failure Detection**: Automatic detection of leader failures
- **Fast Leader Election**: New leader elected within seconds of failure
- **Zero Data Loss**: No committed data is lost during failover
- **Service Continuity**: Cluster remains available with majority of nodes

## Features

- **LSM-tree Architecture**: Optimized for write-heavy workloads
- **Write-Ahead Logging (WAL)**: Ensures durability and crash recovery
- **HTTP REST API**: Network-accessible interface
- **Range Queries**: Efficient key range scanning
- **Batch Operations**: Atomic batch writes for high throughput
- **Background Compaction**: Automatic data organization
- **Crash Safety**: Fast recovery without data loss
- **🔥 Raft Consensus**: Distributed consensus for multi-node clusters
- **🔥 Automatic Replication**: Data automatically replicated across nodes
- **🔥 Leader Election**: Automatic leader election and failover
- **🔥 High Availability**: Survives node failures with no data loss

## Architecture

### Core Components

1. **Memtable**: In-memory sorted structure for recent writes
2. **Immutable Memtables**: Read-only memtables being flushed to disk
3. **SSTables**: Sorted String Tables on disk organized in levels
4. **Write-Ahead Log**: Ensures durability before memtable writes
5. **Compaction**: Background process to merge and optimize SSTables

### Design Patterns Used

- **Strategy Pattern**: Different storage engines can be swapped
- **Observer Pattern**: Background workers respond to events
- **Factory Pattern**: Component creation and initialization
- **Singleton Pattern**: Global configuration management
- **Command Pattern**: WAL entries represent commands

## API Endpoints

### 1. Put Operation
```bash
curl -X PUT "http://localhost:8080/api/v1/put?key=mykey" -d "myvalue"
```

### 2. Get Operation
```bash
curl "http://localhost:8080/api/v1/get?key=mykey"
```

### 3. Delete Operation
```bash
curl -X DELETE "http://localhost:8080/api/v1/delete?key=mykey"
```

### 4. Range Query
```bash
curl "http://localhost:8080/api/v1/range?start=key1&end=key9&limit=100"
```

### 5. Batch Operations
```bash
curl -X POST "http://localhost:8080/api/v1/batch" \
  -H "Content-Type: application/json" \
  -d '{
    "operations": [
      {"type": "put", "key": "key1", "value": "value1"},
      {"type": "put", "key": "key2", "value": "value2"},
      {"type": "put", "key": "key3", "value": "value3"}
    ]
  }'
```

### 6. Statistics
```bash
curl "http://localhost:8080/api/v1/stats"
```

### 7. Health Check
```bash
curl "http://localhost:8080/health"
```

## Performance Characteristics

### Optimizations for Requirements

1. **Low Latency Reads**:
   - In-memory memtable for recent data
   - Bloom filters (planned) for SSTable filtering
   - LRU cache (planned) for frequently accessed data

2. **High Throughput Writes**:
   - Write-ahead logging with batching
   - Background memtable flushing
   - Asynchronous compaction

3. **Large Dataset Handling**:
   - LSM-tree architecture scales beyond RAM
   - Multi-level storage hierarchy
   - Efficient disk space management

4. **Crash Safety**:
   - Write-ahead logging ensures durability
   - Fast recovery by replaying WAL
   - Atomic operations for consistency

5. **Predictable Performance**:
   - Background compaction prevents read amplification
   - Write throttling (planned) under heavy load
   - Configurable memory limits

## Configuration

The service can be configured using command-line flags:

```bash
./kvstore \
  -port=8080 \
  -data-dir=./data \
  -node-id=node1
```

## 🚀 Deployment Options

### Single Node Deployment
```bash
# Build and run single node
go build -o kvstore ./main.go
./kvstore -port=8080 -data-dir=./data
```

### 🔥 **Multi-Node Cluster Deployment** (BONUS FEATURE)
```bash
# Deploy 3-node cluster with automatic replication and failover
docker-compose up -d

# Access cluster through load balancer
curl http://localhost/health

# Check cluster status
curl http://localhost/api/v1/cluster | jq .
```

### Manual Cluster Setup
```bash
# Node 1 (Leader will be elected automatically)
./kvstore -port=8080 -data-dir=./data1 -node-id=localhost:9090 \
  -replication=true -peers=localhost:9090,localhost:9091,localhost:9092 -raft-port=9090

# Node 2  
./kvstore -port=8081 -data-dir=./data2 -node-id=localhost:9091 \
  -replication=true -peers=localhost:9090,localhost:9091,localhost:9092 -raft-port=9091

# Node 3
./kvstore -port=8082 -data-dir=./data3 -node-id=localhost:9092 \
  -replication=true -peers=localhost:9090,localhost:9091,localhost:9092 -raft-port=9092
```

## Testing

### Basic functionality test:
```bash
# Start the server
./kvstore &

# Test PUT
curl -X PUT "http://localhost:8080/api/v1/put?key=test" -d "hello world"

# Test GET
curl "http://localhost:8080/api/v1/get?key=test"

# Test range query
curl -X PUT "http://localhost:8080/api/v1/put?key=key1" -d "value1"
curl -X PUT "http://localhost:8080/api/v1/put?key=key2" -d "value2"
curl -X PUT "http://localhost:8080/api/v1/put?key=key3" -d "value3"
curl "http://localhost:8080/api/v1/range?start=key1&end=key9"

# Test batch operations
curl -X POST "http://localhost:8080/api/v1/batch" \
  -H "Content-Type: application/json" \
  -d '{"operations": [{"type": "put", "key": "batch1", "value": "bvalue1"}, {"type": "put", "key": "batch2", "value": "bvalue2"}]}'

# Test stats
curl "http://localhost:8080/api/v1/stats"
```

## Future Enhancements (Bonus Features)

### 1. Replication
- Multi-node deployment with data replication
- Consensus protocol (Raft) for consistency
- Automatic failover and leader election

### 2. Advanced Features
- Bloom filters for faster negative lookups
- Compression for storage efficiency
- Metrics and monitoring endpoints
- Load balancing and sharding

## Trade-offs Made

1. **Simplicity vs. Performance**: Basic SSTable implementation for clarity
2. **Memory vs. Durability**: Configurable WAL sync frequency
3. **Read vs. Write Performance**: LSM-tree optimized for writes
4. **Consistency vs. Availability**: Strong consistency within single node

## Production Considerations

- Configure appropriate memory limits
- Monitor disk space for data directory
- Set up log rotation for operational logs
- Implement backup and recovery procedures
- Consider security and authentication for production use

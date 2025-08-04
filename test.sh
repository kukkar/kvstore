#!/bin/bash

# Simple test script for the KV store

BASE_URL="http://localhost:8080"

echo "KV Store Test Script"
echo "==================="

# Check if server is running
echo "Checking server health..."
curl -s "$BASE_URL/health" | jq . || {
    echo "Server not running. Please start the KV store server first."
    exit 1
}

echo -e "\n✓ Server is healthy"

# Test basic PUT/GET operations
echo -e "\n1. Testing basic PUT/GET operations..."
curl -s -X PUT "$BASE_URL/api/v1/put?key=test_key" -d "test_value"
result=$(curl -s "$BASE_URL/api/v1/get?key=test_key")
if [ "$result" = "test_value" ]; then
    echo "✓ PUT/GET test passed"
else
    echo "✗ PUT/GET test failed"
fi

# Test DELETE operation
echo -e "\n2. Testing DELETE operation..."
curl -s -X DELETE "$BASE_URL/api/v1/delete?key=test_key"
curl -s "$BASE_URL/api/v1/get?key=test_key" | grep -q "Key not found"
if [ $? -eq 0 ]; then
    echo "✓ DELETE test passed"
else
    echo "✗ DELETE test failed"
fi

# Test range queries
echo -e "\n3. Testing range queries..."
curl -s -X PUT "$BASE_URL/api/v1/put?key=range_key_1" -d "value1"
curl -s -X PUT "$BASE_URL/api/v1/put?key=range_key_2" -d "value2"
curl -s -X PUT "$BASE_URL/api/v1/put?key=range_key_3" -d "value3"

range_result=$(curl -s "$BASE_URL/api/v1/range?start=range_key_1&end=range_key_9" | jq '.count')
if [ "$range_result" -eq 3 ]; then
    echo "✓ Range query test passed"
else
    echo "✗ Range query test failed (got $range_result results, expected 3)"
fi

# Test batch operations
echo -e "\n4. Testing batch operations..."
batch_data='{
  "operations": [
    {"type": "put", "key": "batch_key_1", "value": "batch_value_1"},
    {"type": "put", "key": "batch_key_2", "value": "batch_value_2"},
    {"type": "put", "key": "batch_key_3", "value": "batch_value_3"}
  ]
}'

curl -s -X POST "$BASE_URL/api/v1/batch" \
  -H "Content-Type: application/json" \
  -d "$batch_data" | jq .

# Verify batch results
batch_check=$(curl -s "$BASE_URL/api/v1/get?key=batch_key_2")
if [ "$batch_check" = "batch_value_2" ]; then
    echo "✓ Batch operation test passed"
else
    echo "✗ Batch operation test failed"
fi

# Test statistics
echo -e "\n5. Testing statistics endpoint..."
stats=$(curl -s "$BASE_URL/api/v1/stats" | jq '.write_count')
echo "✓ Statistics retrieved (write_count: $stats)"

echo -e "\n6. Performance test (1000 writes)..."
start_time=$(date +%s.%N)
for i in {1..1000}; do
    curl -s -X PUT "$BASE_URL/api/v1/put?key=perf_key_$i" -d "perf_value_$i" > /dev/null
done
end_time=$(date +%s.%N)
duration=$(echo "$end_time - $start_time" | bc)
throughput=$(echo "scale=2; 1000 / $duration" | bc)
echo "✓ Performance test completed: 1000 writes in ${duration}s (${throughput} writes/sec)"

echo -e "\n=== All tests completed ==="

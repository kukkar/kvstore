package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

const baseURL = "http://localhost:8080"

func main() {
	fmt.Println("KV Store Benchmark Tool")
	fmt.Println("======================")

	// Wait for server to be ready
	if !waitForServer() {
		fmt.Println("Server not available. Please start the KV store server first.")
		return
	}

	fmt.Println("Server is ready. Starting benchmarks...")

	// Run benchmarks
	runWriteBenchmark()
	runReadBenchmark()
	runRangeBenchmark()
	runBatchBenchmark()

	fmt.Println("\nBenchmarks completed!")
}

func waitForServer() bool {
	for i := 0; i < 30; i++ {
		resp, err := http.Get(baseURL + "/health")
		if err == nil && resp.StatusCode == 200 {
			resp.Body.Close()
			return true
		}
		if resp != nil {
			resp.Body.Close()
		}
		time.Sleep(1 * time.Second)
	}
	return false
}

func runWriteBenchmark() {
	fmt.Println("\n--- Write Benchmark ---")

	numWrites := 10000
	concurrency := 10

	start := time.Now()

	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)

	for i := 0; i < numWrites; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			key := fmt.Sprintf("bench_key_%d", id)
			value := fmt.Sprintf("bench_value_%d_with_some_data", id)

			url := fmt.Sprintf("%s/api/v1/put?key=%s", baseURL, key)
			resp, err := http.Post(url, "application/octet-stream", bytes.NewReader([]byte(value)))
			if err != nil {
				fmt.Printf("Write error: %v\n", err)
				return
			}
			resp.Body.Close()
		}(i)
	}

	wg.Wait()
	duration := time.Since(start)

	fmt.Printf("Writes: %d\n", numWrites)
	fmt.Printf("Duration: %v\n", duration)
	fmt.Printf("Throughput: %.2f writes/sec\n", float64(numWrites)/duration.Seconds())
	fmt.Printf("Latency per write: %v\n", duration/time.Duration(numWrites))
}

func runReadBenchmark() {
	fmt.Println("\n--- Read Benchmark ---")

	numReads := 10000
	concurrency := 20

	start := time.Now()

	var wg sync.WaitGroup
	sem := make(chan struct{}, concurrency)
	successCount := int64(0)
	var mu sync.Mutex

	for i := 0; i < numReads; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			key := fmt.Sprintf("bench_key_%d", id%10000) // Read from written keys
			url := fmt.Sprintf("%s/api/v1/get?key=%s", baseURL, key)

			resp, err := http.Get(url)
			if err == nil && resp.StatusCode == 200 {
				mu.Lock()
				successCount++
				mu.Unlock()
				io.Copy(io.Discard, resp.Body)
			}
			if resp != nil {
				resp.Body.Close()
			}
		}(i)
	}

	wg.Wait()
	duration := time.Since(start)

	fmt.Printf("Reads: %d (successful: %d)\n", numReads, successCount)
	fmt.Printf("Duration: %v\n", duration)
	fmt.Printf("Throughput: %.2f reads/sec\n", float64(numReads)/duration.Seconds())
	fmt.Printf("Latency per read: %v\n", duration/time.Duration(numReads))
}

func runRangeBenchmark() {
	fmt.Println("\n--- Range Query Benchmark ---")

	numQueries := 100

	start := time.Now()
	totalResults := 0

	for i := 0; i < numQueries; i++ {
		startKey := fmt.Sprintf("bench_key_%d", i*100)
		endKey := fmt.Sprintf("bench_key_%d", (i+1)*100)

		url := fmt.Sprintf("%s/api/v1/range?start=%s&end=%s&limit=1000", baseURL, startKey, endKey)
		resp, err := http.Get(url)
		if err != nil {
			continue
		}

		if resp.StatusCode == 200 {
			var result map[string]interface{}
			json.NewDecoder(resp.Body).Decode(&result)
			if count, ok := result["count"].(float64); ok {
				totalResults += int(count)
			}
		}
		resp.Body.Close()
	}

	duration := time.Since(start)

	fmt.Printf("Range queries: %d\n", numQueries)
	fmt.Printf("Total results: %d\n", totalResults)
	fmt.Printf("Duration: %v\n", duration)
	fmt.Printf("Throughput: %.2f queries/sec\n", float64(numQueries)/duration.Seconds())
}

func runBatchBenchmark() {
	fmt.Println("\n--- Batch Write Benchmark ---")

	numBatches := 100
	batchSize := 100

	start := time.Now()

	for i := 0; i < numBatches; i++ {
		operations := make([]map[string]string, batchSize)

		for j := 0; j < batchSize; j++ {
			operations[j] = map[string]string{
				"type":  "put",
				"key":   fmt.Sprintf("batch_key_%d_%d", i, j),
				"value": fmt.Sprintf("batch_value_%d_%d", i, j),
			}
		}

		requestBody := map[string]interface{}{
			"operations": operations,
		}

		jsonData, _ := json.Marshal(requestBody)
		resp, err := http.Post(baseURL+"/api/v1/batch", "application/json", bytes.NewReader(jsonData))
		if err != nil {
			fmt.Printf("Batch error: %v\n", err)
			continue
		}
		resp.Body.Close()
	}

	duration := time.Since(start)
	totalWrites := numBatches * batchSize

	fmt.Printf("Batches: %d (size: %d each)\n", numBatches, batchSize)
	fmt.Printf("Total writes: %d\n", totalWrites)
	fmt.Printf("Duration: %v\n", duration)
	fmt.Printf("Throughput: %.2f writes/sec\n", float64(totalWrites)/duration.Seconds())
	fmt.Printf("Batch latency: %v\n", duration/time.Duration(numBatches))
}

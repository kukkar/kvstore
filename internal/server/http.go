package server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/kvstore/internal/cluster"
	"github.com/kvstore/internal/config"
	"github.com/kvstore/internal/store"
)

// HTTPServer provides HTTP API for the key-value store
type HTTPServer struct {
	config  *config.Config
	storage store.Storage
	cluster *cluster.ClusterManager
	server  *http.Server
}

// NewHTTPServer creates a new HTTP server
func NewHTTPServer(cfg *config.Config, storage store.Storage) *HTTPServer {
	server := &HTTPServer{
		config:  cfg,
		storage: storage,
	}

	// Initialize cluster manager if replication is enabled
	if cfg.ReplicationEnabled {
		server.cluster = cluster.NewClusterManager(cfg, storage)
	}

	return server
}

// Start starts the HTTP server
func (s *HTTPServer) Start() error {
	// Start cluster manager if enabled
	if s.cluster != nil {
		if err := s.cluster.Start(); err != nil {
			return fmt.Errorf("failed to start cluster manager: %w", err)
		}
	}

	mux := http.NewServeMux()

	// Register API endpoints
	mux.HandleFunc("/api/v1/put", s.handlePut)
	mux.HandleFunc("/api/v1/get", s.handleGet)
	mux.HandleFunc("/api/v1/delete", s.handleDelete)
	mux.HandleFunc("/api/v1/range", s.handleRange)
	mux.HandleFunc("/api/v1/batch", s.handleBatch)
	mux.HandleFunc("/api/v1/stats", s.handleStats)
	mux.HandleFunc("/api/v1/status", s.handleStatus)
	mux.HandleFunc("/api/v1/cluster", s.handleCluster)
	mux.HandleFunc("/health", s.handleHealth)

	s.server = &http.Server{
		Addr:         fmt.Sprintf(":%d", s.config.Port),
		Handler:      s.corsMiddleware(s.loggingMiddleware(mux)),
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	return s.server.ListenAndServe()
}

// Stop stops the HTTP server
func (s *HTTPServer) Stop() error {
	if s.server != nil {
		return s.server.Close()
	}
	return nil
}

// PUT /api/v1/put
func (s *HTTPServer) handlePut(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut && r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Missing key parameter", http.StatusBadRequest)
		return
	}

	value, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Failed to read request body", http.StatusBadRequest)
		return
	}

	if err := s.storage.Put([]byte(key), value); err != nil {
		http.Error(w, fmt.Sprintf("Put failed: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "success"})
}

// GET /api/v1/get
func (s *HTTPServer) handleGet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Missing key parameter", http.StatusBadRequest)
		return
	}

	value, err := s.storage.Get([]byte(key))
	if err != nil {
		if err == store.ErrKeyNotFound {
			http.Error(w, "Key not found", http.StatusNotFound)
			return
		}
		http.Error(w, fmt.Sprintf("Get failed: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.WriteHeader(http.StatusOK)
	w.Write(value)
}

// DELETE /api/v1/delete
func (s *HTTPServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Missing key parameter", http.StatusBadRequest)
		return
	}

	if err := s.storage.Delete([]byte(key)); err != nil {
		http.Error(w, fmt.Sprintf("Delete failed: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "success"})
}

// GET /api/v1/range
func (s *HTTPServer) handleRange(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	startKey := r.URL.Query().Get("start")
	endKey := r.URL.Query().Get("end")
	limitStr := r.URL.Query().Get("limit")

	if startKey == "" || endKey == "" {
		http.Error(w, "Missing start or end parameter", http.StatusBadRequest)
		return
	}

	limit := 1000 // Default limit
	if limitStr != "" {
		if l, err := strconv.Atoi(limitStr); err == nil && l > 0 {
			limit = l
		}
	}

	iter, err := s.storage.ReadRange([]byte(startKey), []byte(endKey))
	if err != nil {
		http.Error(w, fmt.Sprintf("Range query failed: %v", err), http.StatusInternalServerError)
		return
	}
	defer iter.Close()

	var results []map[string]interface{}
	count := 0

	for iter.Next() && count < limit {
		key := iter.Key()
		value := iter.Value()

		// Skip tombstones
		if value != nil {
			results = append(results, map[string]interface{}{
				"key":   string(key),
				"value": string(value),
			})
		}
		count++
	}

	if err := iter.Error(); err != nil {
		http.Error(w, fmt.Sprintf("Iterator error: %v", err), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"results": results,
		"count":   len(results),
	})
}

// POST /api/v1/batch
func (s *HTTPServer) handleBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var batchRequest struct {
		Operations []struct {
			Type  string `json:"type"`
			Key   string `json:"key"`
			Value string `json:"value,omitempty"`
		} `json:"operations"`
	}

	if err := json.NewDecoder(r.Body).Decode(&batchRequest); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	var keys, values [][]byte

	for _, op := range batchRequest.Operations {
		if op.Type == "put" {
			keys = append(keys, []byte(op.Key))
			values = append(values, []byte(op.Value))
		}
	}

	if len(keys) > 0 {
		if err := s.storage.BatchPut(keys, values); err != nil {
			http.Error(w, fmt.Sprintf("Batch put failed: %v", err), http.StatusInternalServerError)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "success",
		"processed": len(batchRequest.Operations),
	})
}

// GET /api/v1/stats
func (s *HTTPServer) handleStats(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	stats := s.storage.Stats()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(stats)
}

// GET /api/v1/status
func (s *HTTPServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	status := map[string]interface{}{
		"node_id":   s.config.NodeID,
		"state":     "running",
		"term":      0,
		"is_leader": true, // Default for single node
	}

	// If replicated storage, get Raft status
	if replicatedStore, ok := s.storage.(*store.ReplicatedStore); ok {
		leaderID, term, isLeader := replicatedStore.GetLeaderInfo()
		status["leader_id"] = leaderID
		status["term"] = term
		status["is_leader"] = isLeader
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(status)
}

// GET /api/v1/cluster
func (s *HTTPServer) handleCluster(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	if s.cluster == nil {
		http.Error(w, "Clustering not enabled", http.StatusServiceUnavailable)
		return
	}

	clusterStatus := s.cluster.GetClusterStatus()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(clusterStatus)
}

// GET /health
func (s *HTTPServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "healthy",
		"time":   time.Now().Unix(),
	})
}

// loggingMiddleware logs HTTP requests
func (s *HTTPServer) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		fmt.Printf("[%s] %s %s %v\n",
			time.Now().Format("2006-01-02 15:04:05"),
			r.Method,
			r.RequestURI,
			time.Since(start))
	})
}

// corsMiddleware adds CORS headers
func (s *HTTPServer) corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

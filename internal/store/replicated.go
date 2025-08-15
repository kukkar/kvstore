package store

import (
	"encoding/json"
	"fmt"

	"github.com/kvstore/internal/raft"
)

// ReplicatedStore implements a distributed storage using Raft consensus
type ReplicatedStore struct {
	local *LSMStore
	raft  *raft.RaftNode
}

// NewReplicatedStore creates a new replicated storage
func NewReplicatedStore(dataDir, nodeID, nodeAddr string, peers []string) (*ReplicatedStore, error) {
	// Create local LSM store
	local, err := NewLSMStore(dataDir)
	if err != nil {
		return nil, fmt.Errorf("failed to create local store: %w", err)
	}

	// Create replicated store
	rs := &ReplicatedStore{
		local: local,
	}

	// Create Raft node
	rs.raft = raft.NewRaftNode(nodeID, nodeAddr, peers, rs)

	// Start Raft
	if err := rs.raft.Start(); err != nil {
		return nil, fmt.Errorf("failed to start Raft: %w", err)
	}

	return rs, nil
}

// Put stores a key-value pair with replication
func (rs *ReplicatedStore) Put(key, value []byte) error {
	fmt.Printf("[ReplicatedStore] Put called: key=%s, value=%s\n", string(key), string(value))
	fmt.Printf("[ReplicatedStore] IsLeader check: %v\n", rs.raft.IsLeader())

	if !rs.raft.IsLeader() {
		fmt.Printf("[ReplicatedStore] Put rejected: not leader\n")
		return fmt.Errorf("not leader - cannot accept writes")
	}

	fmt.Printf("[ReplicatedStore] Calling raft.Submit\n")
	// Submit to Raft for replication
	return rs.raft.Submit("PUT", string(key), value)
}

// Get retrieves a value by key (read from local store)
func (rs *ReplicatedStore) Get(key []byte) ([]byte, error) {
	return rs.local.Get(key)
}

// Delete removes a key-value pair with replication
func (rs *ReplicatedStore) Delete(key []byte) error {
	if !rs.raft.IsLeader() {
		return fmt.Errorf("not leader - cannot accept writes")
	}

	// Submit to Raft for replication
	return rs.raft.Submit("DELETE", string(key), nil)
}

// ReadRange returns all key-value pairs in the given range
func (rs *ReplicatedStore) ReadRange(startKey, endKey []byte) (Iterator, error) {
	return rs.local.ReadRange(startKey, endKey)
}

// BatchPut stores multiple key-value pairs atomically with replication
func (rs *ReplicatedStore) BatchPut(keys, values [][]byte) error {
	if !rs.raft.IsLeader() {
		return fmt.Errorf("not leader - cannot accept writes")
	}

	// Create batch operation
	batch := make(map[string][]byte)
	for i, key := range keys {
		batch[string(key)] = values[i]
	}

	batchData, err := json.Marshal(batch)
	if err != nil {
		return fmt.Errorf("failed to marshal batch: %w", err)
	}

	// Submit to Raft for replication
	return rs.raft.Submit("BATCH", "", batchData)
}

// Sync forces synchronization of pending writes
func (rs *ReplicatedStore) Sync() error {
	return rs.local.Sync()
}

// Stats returns storage statistics
func (rs *ReplicatedStore) Stats() *StorageStats {
	stats := rs.local.Stats()

	// Add Raft-specific stats
	state, term, isLeader := rs.raft.GetState()

	// Add replication info (would be in a real implementation)
	_ = state
	_ = term
	_ = isLeader

	return stats
}

// Close closes the replicated storage
func (rs *ReplicatedStore) Close() error {
	rs.raft.Stop()
	return rs.local.Close()
}

// IsLeader returns true if this node is the current leader
func (rs *ReplicatedStore) IsLeader() bool {
	return rs.raft.IsLeader()
}

// GetLeaderInfo returns information about the current leader
func (rs *ReplicatedStore) GetLeaderInfo() (string, int64, bool) {
	state, term, isLeader := rs.raft.GetState()
	leaderID := ""
	if isLeader {
		// In a real implementation, we'd track the current leader ID
		leaderID = "self"
	}
	return leaderID, term, state == raft.Leader
}

// Apply implements the raft.Storage interface
func (rs *ReplicatedStore) Apply(entry raft.LogEntry) error {
	switch entry.Type {
	case "PUT":
		return rs.local.Put([]byte(entry.Key), entry.Value)

	case "DELETE":
		return rs.local.Delete([]byte(entry.Key))

	case "BATCH":
		var batch map[string][]byte
		if err := json.Unmarshal(entry.Value, &batch); err != nil {
			return fmt.Errorf("failed to unmarshal batch: %w", err)
		}

		var keys, values [][]byte
		for key, value := range batch {
			keys = append(keys, []byte(key))
			values = append(values, value)
		}

		return rs.local.BatchPut(keys, values)

	default:
		return fmt.Errorf("unknown operation type: %s", entry.Type)
	}
}

// Snapshot implements the raft.Storage interface
func (rs *ReplicatedStore) Snapshot() ([]byte, error) {
	// In a real implementation, this would create a snapshot of the store state
	return []byte("snapshot"), nil
}

// Restore implements the raft.Storage interface
func (rs *ReplicatedStore) Restore(snapshot []byte) error {
	// In a real implementation, this would restore from a snapshot
	return nil
}

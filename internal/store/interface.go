package store

import (
	"errors"
)

var (
	ErrKeyNotFound   = errors.New("key not found")
	ErrInvalidRange  = errors.New("invalid key range")
	ErrStoreClosed   = errors.New("store is closed")
	ErrInvalidKey    = errors.New("invalid key")
	ErrInvalidValue  = errors.New("invalid value")
	ErrBatchTooLarge = errors.New("batch too large")
)

// Storage defines the main interface for the key-value store
type Storage interface {
	// Put stores a key-value pair
	Put(key, value []byte) error

	// Get retrieves a value	main() Flow:
	Get(key []byte) ([]byte, error)

	// Delete removes a key-value pair
	Delete(key []byte) error

	// ReadRange returns all key-value pairs in the given range [startKey, endKey)
	ReadRange(startKey, endKey []byte) (Iterator, error)

	// BatchPut stores multiple key-value pairs atomically
	BatchPut(keys, values [][]byte) error

	// Close closes the storage engine
	Close() error

	// Sync forces synchronization of pending writes
	Sync() error

	// Stats returns storage statistics
	Stats() *StorageStats
}

// Iterator provides sequential access to key-value pairs
type Iterator interface {
	// Next advances the iterator to the next key-value pair
	Next() bool

	// Key returns the current key
	Key() []byte

	// Value returns the current value
	Value() []byte

	// Error returns any error encountered during iteration
	Error() error

	// Close releases iterator resources
	Close() error
}

// StorageStats contains storage engine statistics
type StorageStats struct {
	KeyCount        int64 `json:"key_count"`
	MemtableCount   int   `json:"memtable_count"`
	SSTableCount    int   `json:"sstable_count"`
	MemoryUsage     int64 `json:"memory_usage"`
	DiskUsage       int64 `json:"disk_usage"`
	ReadCount       int64 `json:"read_count"`
	WriteCount      int64 `json:"write_count"`
	CompactionCount int64 `json:"compaction_count"`
}

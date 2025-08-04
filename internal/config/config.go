package config

import (
	"time"
)

// Config holds all configuration for the KV store
type Config struct {
	// Server configuration
	Port    int    `yaml:"port"`
	Host    string `yaml:"host"`
	NodeID  string `yaml:"node_id"`
	DataDir string `yaml:"data_dir"`

	// Storage configuration
	MaxMemtableSize   int  `yaml:"max_memtable_size"`
	BloomFilterBits   int  `yaml:"bloom_filter_bits"`
	CompactionThreads int  `yaml:"compaction_threads"`
	WriteBufferSize   int  `yaml:"write_buffer_size"`
	SyncWrites        bool `yaml:"sync_writes"`
	WALEnabled        bool `yaml:"wal_enabled"`

	// Performance tuning
	MaxOpenFiles    int    `yaml:"max_open_files"`
	CacheSize       int    `yaml:"cache_size"`
	CompressionType string `yaml:"compression_type"`

	// Replication configuration
	ReplicationEnabled bool          `yaml:"replication_enabled"`
	ReplicationFactor  int           `yaml:"replication_factor"`
	Peers              []string      `yaml:"peers"`
	HeartbeatInterval  time.Duration `yaml:"heartbeat_interval"`
	ElectionTimeout    time.Duration `yaml:"election_timeout"`
}

// DefaultConfig returns a configuration with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		Port:               8080,
		Host:               "localhost",
		NodeID:             "node1",
		DataDir:            "./data",
		MaxMemtableSize:    64 * 1024 * 1024, // 64MB
		BloomFilterBits:    10,
		CompactionThreads:  2,
		WriteBufferSize:    4 * 1024 * 1024, // 4MB
		SyncWrites:         false,
		WALEnabled:         true,
		MaxOpenFiles:       1000,
		CacheSize:          256 * 1024 * 1024, // 256MB
		CompressionType:    "snappy",
		ReplicationEnabled: false,
		ReplicationFactor:  3,
		HeartbeatInterval:  time.Millisecond * 100,
		ElectionTimeout:    time.Millisecond * 1000,
	}
}

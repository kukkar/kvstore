package config

// Config holds all configuration for the KV store
type Config struct {
	// Server configuration
	Port    int    `yaml:"port"`
	Host    string `yaml:"host"`
	NodeID  string `yaml:"node_id"`
	DataDir string `yaml:"data_dir"`

	// Storage configuration
	MaxMemtableSize int `yaml:"max_memtable_size"`
}

// DefaultConfig returns a configuration with sensible defaults
func DefaultConfig() *Config {
	return &Config{
		Port:            8080,
		Host:            "localhost",
		NodeID:          "node1",
		DataDir:         "./data",
		MaxMemtableSize: 64 * 1024 * 1024, // 64MB

	}
}

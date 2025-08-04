package store

import (
	"fmt"
	"sync"
)

// Level represents a level in the LSM tree
type Level struct {
	mu       sync.RWMutex
	level    int
	sstables []*SSTable
}

// NewLevel creates a new level
func NewLevel(level int) *Level {
	return &Level{
		level:    level,
		sstables: make([]*SSTable, 0),
	}
}

// Get searches for a key in this level
func (l *Level) Get(key []byte) ([]byte, bool, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Search in reverse order (newest first)
	for i := len(l.sstables) - 1; i >= 0; i-- {
		if value, found, err := l.sstables[i].Get(key); err != nil {
			return nil, false, err
		} else if found {
			return value, true, nil
		}
	}

	return nil, false, nil
}

// NewIterator creates an iterator for this level
func (l *Level) NewIterator(startKey, endKey []byte) Iterator {
	l.mu.RLock()
	defer l.mu.RUnlock()

	iterators := make([]Iterator, 0, len(l.sstables))
	for _, sstable := range l.sstables {
		if iter := sstable.NewIterator(startKey, endKey); iter != nil {
			iterators = append(iterators, iter)
		}
	}

	if len(iterators) == 0 {
		return nil
	}

	return NewMergeIterator(iterators)
}

// AddSSTable adds an SSTable to this level
func (l *Level) AddSSTable(sstable *SSTable) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.sstables = append(l.sstables, sstable)
}

// SSTableCount returns the number of SSTables in this level
func (l *Level) SSTableCount() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.sstables)
}

// NeedsCompaction checks if this level needs compaction
func (l *Level) NeedsCompaction() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Simple heuristic: compact when we have too many SSTables
	maxSSTables := 4 + (l.level * 4)
	return len(l.sstables) > maxSSTables
}

// GetFilesForCompaction returns files that should be compacted
func (l *Level) GetFilesForCompaction() []*SSTable {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Return all files for simplicity
	result := make([]*SSTable, len(l.sstables))
	copy(result, l.sstables)
	return result
}

// CreateSSTableFromMemtable creates an SSTable from a memtable
func (l *Level) CreateSSTableFromMemtable(memtable *Memtable) (*SSTable, error) {
	// This is a simplified implementation
	// In a real implementation, we would serialize the memtable to disk
	sstable := &SSTable{
		id:       fmt.Sprintf("sstable_%d_%d", l.level, len(l.sstables)),
		minKey:   nil,
		maxKey:   nil,
		keyCount: 0,
	}

	l.AddSSTable(sstable)
	return sstable, nil
}

// Close closes all SSTables in this level
func (l *Level) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, sstable := range l.sstables {
		if err := sstable.Close(); err != nil {
			return err
		}
	}

	return nil
}

// SSTable represents a sorted string table
type SSTable struct {
	id       string
	minKey   []byte
	maxKey   []byte
	keyCount int
	// In a real implementation, this would contain file handles, bloom filters, etc.
}

// Get searches for a key in this SSTable
func (s *SSTable) Get(key []byte) ([]byte, bool, error) {
	// Simplified implementation - in reality would use bloom filters and binary search
	return nil, false, nil
}

// NewIterator creates an iterator for this SSTable
func (s *SSTable) NewIterator(startKey, endKey []byte) Iterator {
	// Simplified implementation
	return &SSTableIterator{
		sstable: s,
		done:    true,
	}
}

// Close closes the SSTable
func (s *SSTable) Close() error {
	return nil
}

// SSTableIterator iterates over SSTable entries
type SSTableIterator struct {
	sstable *SSTable
	done    bool
}

// Next advances to the next entry
func (it *SSTableIterator) Next() bool {
	return false
}

// Key returns the current key
func (it *SSTableIterator) Key() []byte {
	return nil
}

// Value returns the current value
func (it *SSTableIterator) Value() []byte {
	return nil
}

// Error returns any iteration error
func (it *SSTableIterator) Error() error {
	return nil
}

// Close releases iterator resources
func (it *SSTableIterator) Close() error {
	return nil
}

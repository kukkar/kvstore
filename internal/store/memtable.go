package store

import (
	"sort"
	"sync"
)

// Memtable represents an in-memory sorted table
type Memtable struct {
	mu   sync.RWMutex
	data map[string][]byte
	size int64
}

// NewMemtable creates a new memtable
func NewMemtable() *Memtable {
	return &Memtable{
		data: make(map[string][]byte),
	}
}

// Put stores a key-value pair
func (m *Memtable) Put(key, value []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()

	keyStr := string(key)
	oldValue, exists := m.data[keyStr]

	if exists {
		m.size -= int64(len(oldValue))
	} else {
		m.size += int64(len(key))
	}

	if value != nil {
		m.size += int64(len(value))
		m.data[keyStr] = make([]byte, len(value))
		copy(m.data[keyStr], value)
	} else {
		// Store nil for tombstone
		m.data[keyStr] = nil
	}
}

// Get retrieves a value by key
func (m *Memtable) Get(key []byte) ([]byte, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	value, exists := m.data[string(key)]
	if !exists {
		return nil, false
	}

	if value == nil {
		return nil, true // Tombstone
	}

	result := make([]byte, len(value))
	copy(result, value)
	return result, true
}

// Delete marks a key as deleted (tombstone)
func (m *Memtable) Delete(key []byte) {
	m.Put(key, nil)
}

// Size returns the approximate size in bytes
func (m *Memtable) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return int(m.size)
}

// NewIterator creates a new iterator for the given range
func (m *Memtable) NewIterator(startKey, endKey []byte) Iterator {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Collect and sort keys in range
	var keys []string
	startStr := string(startKey)
	endStr := string(endKey)

	for key := range m.data {
		if key >= startStr && key < endStr {
			keys = append(keys, key)
		}
	}

	sort.Strings(keys)

	// Create a snapshot of the data
	snapshot := make(map[string][]byte)
	for _, key := range keys {
		value := m.data[key]
		if value != nil {
			snapshot[key] = make([]byte, len(value))
			copy(snapshot[key], value)
		} else {
			snapshot[key] = nil
		}
	}

	return &MemtableIterator{
		keys:    keys,
		data:    snapshot,
		current: -1,
	}
}

// MemtableIterator iterates over memtable entries
type MemtableIterator struct {
	keys    []string
	data    map[string][]byte
	current int
}

// Next advances to the next entry
func (it *MemtableIterator) Next() bool {
	it.current++
	return it.current < len(it.keys)
}

// Key returns the current key
func (it *MemtableIterator) Key() []byte {
	if it.current < 0 || it.current >= len(it.keys) {
		return nil
	}
	return []byte(it.keys[it.current])
}

// Value returns the current value
func (it *MemtableIterator) Value() []byte {
	if it.current < 0 || it.current >= len(it.keys) {
		return nil
	}
	return it.data[it.keys[it.current]]
}

// Error returns any iteration error
func (it *MemtableIterator) Error() error {
	return nil
}

// Close releases iterator resources
func (it *MemtableIterator) Close() error {
	it.keys = nil
	it.data = nil
	return nil
}

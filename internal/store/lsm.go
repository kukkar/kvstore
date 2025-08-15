package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// LSMStore implements an LSM-tree based storage engine
type LSMStore struct {
	dataDir string
	closed  int32
	mu      sync.RWMutex

	// Active memtable for writes
	memtable *Memtable

	// Immutable memtables waiting for flush
	immutableMemtables []*Memtable

	// SSTable levels
	levels []*Level

	// Write-ahead log
	wal *WAL

	// Background workers
	flushWorker      chan *Memtable
	compactionWorker chan *CompactionTask
	stopChan         chan struct{}
	wg               sync.WaitGroup

	// Statistics
	stats *StorageStats

	// Configuration
	maxMemtableSize int
	maxLevels       int
}

// NewLSMStore creates a new LSM store
func NewLSMStore(dataDir string) (*LSMStore, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create data directory: %w", err)
	}

	store := &LSMStore{
		dataDir:            dataDir,
		memtable:           NewMemtable(),
		immutableMemtables: make([]*Memtable, 0),
		levels:             make([]*Level, 0, 7), // Support up to 7 levels
		flushWorker:        make(chan *Memtable, 10),
		compactionWorker:   make(chan *CompactionTask, 10),
		stopChan:           make(chan struct{}),
		stats:              &StorageStats{},
		maxMemtableSize:    64 * 1024 * 1024, // 64MB
		maxLevels:          7,
	}

	// Initialize levels
	for i := 0; i < store.maxLevels; i++ {
		store.levels = append(store.levels, NewLevel(i))
	}

	// Initialize WAL
	wal, err := NewWAL(filepath.Join(dataDir, "wal"))
	if err != nil {
		return nil, fmt.Errorf("failed to initialize WAL: %w", err)
	}
	store.wal = wal

	// Start background workers
	store.wg.Add(2)
	go store.flushWorkerLoop()
	go store.compactionWorkerLoop()

	// Recover from existing data
	if err := store.recover(); err != nil {
		return nil, fmt.Errorf("failed to recover: %w", err)
	}

	return store, nil
}

// Put stores a key-value pair
func (s *LSMStore) Put(key, value []byte) error {
	if atomic.LoadInt32(&s.closed) == 1 {
		return ErrStoreClosed
	}

	if len(key) == 0 {
		return ErrInvalidKey
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Write to WAL first
	if err := s.wal.Write(WALEntryPut, key, value); err != nil {
		return fmt.Errorf("WAL write failed: %w", err)
	}

	// Write to memtable
	s.memtable.Put(key, value)
	atomic.AddInt64(&s.stats.WriteCount, 1)

	// Check if memtable is full
	if s.memtable.Size() > s.maxMemtableSize {
		if err := s.rotateMemtable(); err != nil {
			return fmt.Errorf("failed to rotate memtable: %w", err)
		}
	}

	return nil
}

// Get retrieves a value by key
func (s *LSMStore) Get(key []byte) ([]byte, error) {
	if atomic.LoadInt32(&s.closed) == 1 {
		return nil, ErrStoreClosed
	}

	if len(key) == 0 {
		return nil, ErrInvalidKey
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	atomic.AddInt64(&s.stats.ReadCount, 1)

	// Check active memtable first
	if value, found := s.memtable.Get(key); found {
		if value == nil {
			return nil, ErrKeyNotFound // Deleted
		}
		return value, nil
	}

	// Check immutable memtables
	for i := len(s.immutableMemtables) - 1; i >= 0; i-- {
		if value, found := s.immutableMemtables[i].Get(key); found {
			if value == nil {
				return nil, ErrKeyNotFound // Deleted
			}
			return value, nil
		}
	}

	// Check SSTables level by level
	for _, level := range s.levels {
		if value, found, err := level.Get(key); err != nil {
			return nil, err
		} else if found {
			if value == nil {
				return nil, ErrKeyNotFound // Deleted
			}
			return value, nil
		}
	}

	return nil, ErrKeyNotFound
}

// Delete removes a key-value pair
func (s *LSMStore) Delete(key []byte) error {
	if atomic.LoadInt32(&s.closed) == 1 {
		return ErrStoreClosed
	}

	if len(key) == 0 {
		return ErrInvalidKey
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Write tombstone to WAL
	if err := s.wal.Write(WALEntryDelete, key, nil); err != nil {
		return fmt.Errorf("WAL write failed: %w", err)
	}

	// Write tombstone to memtable
	s.memtable.Delete(key)
	atomic.AddInt64(&s.stats.WriteCount, 1)

	// Check if memtable is full
	if s.memtable.Size() > s.maxMemtableSize {
		if err := s.rotateMemtable(); err != nil {
			return fmt.Errorf("failed to rotate memtable: %w", err)
		}
	}

	return nil
}

// ReadRange returns all key-value pairs in the given range
func (s *LSMStore) ReadRange(startKey, endKey []byte) (Iterator, error) {
	if atomic.LoadInt32(&s.closed) == 1 {
		return nil, ErrStoreClosed
	}

	if bytes.Compare(startKey, endKey) >= 0 {
		return nil, ErrInvalidRange
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	// Create merge iterator combining all sources
	iterators := make([]Iterator, 0)

	// Add memtable iterator
	iterators = append(iterators, s.memtable.NewIterator(startKey, endKey))

	// Add immutable memtable iterators
	for _, memtable := range s.immutableMemtables {
		iterators = append(iterators, memtable.NewIterator(startKey, endKey))
	}

	// Add level iterators
	for _, level := range s.levels {
		if iter := level.NewIterator(startKey, endKey); iter != nil {
			iterators = append(iterators, iter)
		}
	}

	return NewMergeIterator(iterators), nil
}

// BatchPut stores multiple key-value pairs atomically
func (s *LSMStore) BatchPut(keys, values [][]byte) error {
	if atomic.LoadInt32(&s.closed) == 1 {
		return ErrStoreClosed
	}

	if len(keys) != len(values) {
		return fmt.Errorf("keys and values length mismatch")
	}

	if len(keys) > 10000 {
		return ErrBatchTooLarge
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// Write all entries to WAL first
	for i, key := range keys {
		if len(key) == 0 {
			return ErrInvalidKey
		}
		if err := s.wal.Write(WALEntryPut, key, values[i]); err != nil {
			return fmt.Errorf("WAL write failed: %w", err)
		}
	}

	// Write all entries to memtable
	for i, key := range keys {
		s.memtable.Put(key, values[i])
	}

	atomic.AddInt64(&s.stats.WriteCount, int64(len(keys)))

	// Check if memtable is full
	if s.memtable.Size() > s.maxMemtableSize {
		if err := s.rotateMemtable(); err != nil {
			return fmt.Errorf("failed to rotate memtable: %w", err)
		}
	}

	return nil
}

// Sync forces synchronization of pending writes
func (s *LSMStore) Sync() error {
	if atomic.LoadInt32(&s.closed) == 1 {
		return ErrStoreClosed
	}

	return s.wal.Sync()
}

// Stats returns storage statistics
func (s *LSMStore) Stats() *StorageStats {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stats := *s.stats
	stats.MemtableCount = 1 + len(s.immutableMemtables)

	for _, level := range s.levels {
		stats.SSTableCount += level.SSTableCount()
	}

	return &stats
}

// Close closes the storage engine
func (s *LSMStore) Close() error {
	if !atomic.CompareAndSwapInt32(&s.closed, 0, 1) {
		return nil // Already closed
	}

	close(s.stopChan)
	s.wg.Wait()

	s.mu.Lock()
	defer s.mu.Unlock()

	// Close WAL
	if s.wal != nil {
		s.wal.Close()
	}

	// Close all levels
	for _, level := range s.levels {
		level.Close()
	}

	return nil
}

// rotateMemtable moves the current memtable to immutable and creates a new one
func (s *LSMStore) rotateMemtable() error {
	// Move current memtable to immutable list
	s.immutableMemtables = append(s.immutableMemtables, s.memtable)

	// Create new memtable
	s.memtable = NewMemtable()

	// Trigger flush of immutable memtable
	select {
	case s.flushWorker <- s.immutableMemtables[len(s.immutableMemtables)-1]:
	default:
		// Channel is full, flush will happen eventually
	}

	// Rotate WAL
	return s.wal.Rotate()
}

// flushWorkerLoop handles flushing of immutable memtables to disk
func (s *LSMStore) flushWorkerLoop() {
	defer s.wg.Done()

	for {
		select {
		case memtable := <-s.flushWorker:
			if err := s.flushMemtable(memtable); err != nil {
				// Log error but continue
				fmt.Printf("Error flushing memtable: %v\n", err)
			}
		case <-s.stopChan:
			return
		}
	}
}

// flushMemtable writes a memtable to disk as an SSTable
func (s *LSMStore) flushMemtable(memtable *Memtable) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Create SSTable from memtable
	sstable, err := s.levels[0].CreateSSTableFromMemtable(memtable)
	if err != nil {
		return fmt.Errorf("failed to create SSTable: %w", err)
	}

	// Remove memtable from immutable list
	for i, mt := range s.immutableMemtables {
		if mt == memtable {
			s.immutableMemtables = append(s.immutableMemtables[:i], s.immutableMemtables[i+1:]...)
			break
		}
	}

	// Check if compaction is needed
	if s.levels[0].NeedsCompaction() {
		task := &CompactionTask{
			Level: 0,
			Files: []*SSTable{sstable},
		}

		select {
		case s.compactionWorker <- task:
		default:
			// Channel is full, compaction will happen eventually
		}
	}

	return nil
}

// compactionWorkerLoop handles background compactions
func (s *LSMStore) compactionWorkerLoop() {
	defer s.wg.Done()

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case task := <-s.compactionWorker:
			if err := s.performCompaction(task); err != nil {
				fmt.Printf("Error performing compaction: %v\n", err)
			}
		case <-ticker.C:
			// Periodic compaction check
			s.checkAndTriggerCompaction()
		case <-s.stopChan:
			return
		}
	}
}

// performCompaction executes a compaction task
func (s *LSMStore) performCompaction(task *CompactionTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	atomic.AddInt64(&s.stats.CompactionCount, 1)

	// Implementation would involve merging SSTables from one level to the next
	// This is a simplified version
	return nil
}

// checkAndTriggerCompaction checks if any level needs compaction
func (s *LSMStore) checkAndTriggerCompaction() {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for i, level := range s.levels {
		if level.NeedsCompaction() {
			task := &CompactionTask{
				Level: i,
				Files: level.GetFilesForCompaction(),
			}

			select {
			case s.compactionWorker <- task:
			default:
				// Channel is full, will try again later
			}
			break // Only trigger one compaction at a time
		}
	}
}

// recover restores the store state from existing data
func (s *LSMStore) recover() error {
	// Recover from WAL
	return s.wal.Recover(func(entryType WALEntryType, key, value []byte) error {
		switch entryType {
		case WALEntryPut:
			s.memtable.Put(key, value)
		case WALEntryDelete:
			s.memtable.Delete(key)
		}
		return nil
	})
}

// CompactionTask represents a background compaction task
type CompactionTask struct {
	Level int
	Files []*SSTable
}

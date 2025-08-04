package store

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// WALEntryType represents the type of WAL entry
type WALEntryType byte

const (
	WALEntryPut    WALEntryType = 1
	WALEntryDelete WALEntryType = 2
)

// WAL represents a write-ahead log
type WAL struct {
	mu       sync.Mutex
	file     *os.File
	writer   *bufio.Writer
	basePath string
	sequence uint64
}

// NewWAL creates a new write-ahead log
func NewWAL(basePath string) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(basePath), 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	wal := &WAL{
		basePath: basePath,
		sequence: 0,
	}

	if err := wal.openCurrentLog(); err != nil {
		return nil, fmt.Errorf("failed to open WAL: %w", err)
	}

	return wal, nil
}

// Write writes an entry to the WAL
func (w *WAL) Write(entryType WALEntryType, key, value []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Entry format: [entryType:1][keyLen:4][key][valueLen:4][value]
	entry := make([]byte, 1+4+len(key)+4+len(value))
	offset := 0

	// Entry type
	entry[offset] = byte(entryType)
	offset += 1

	// Key length and key
	binary.LittleEndian.PutUint32(entry[offset:], uint32(len(key)))
	offset += 4
	copy(entry[offset:], key)
	offset += len(key)

	// Value length and value
	binary.LittleEndian.PutUint32(entry[offset:], uint32(len(value)))
	offset += 4
	copy(entry[offset:], value)

	if _, err := w.writer.Write(entry); err != nil {
		return fmt.Errorf("failed to write WAL entry: %w", err)
	}

	return w.writer.Flush()
}

// Sync forces synchronization of the WAL to disk
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.writer.Flush(); err != nil {
		return err
	}

	return w.file.Sync()
}

// Rotate creates a new WAL file
func (w *WAL) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Close current file
	if w.writer != nil {
		w.writer.Flush()
	}
	if w.file != nil {
		w.file.Close()
	}

	// Increment sequence and open new file
	w.sequence++
	return w.openCurrentLog()
}

// Close closes the WAL
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.writer != nil {
		w.writer.Flush()
	}
	if w.file != nil {
		return w.file.Close()
	}
	return nil
}

// Recover replays WAL entries
func (w *WAL) Recover(callback func(WALEntryType, []byte, []byte) error) error {
	// Find all WAL files and replay them in order
	pattern := w.basePath + "*"
	files, err := filepath.Glob(pattern)
	if err != nil {
		return fmt.Errorf("failed to find WAL files: %w", err)
	}

	for _, filename := range files {
		if err := w.replayWALFile(filename, callback); err != nil {
			return fmt.Errorf("failed to replay WAL file %s: %w", filename, err)
		}
	}

	return nil
}

// openCurrentLog opens the current WAL file for writing
func (w *WAL) openCurrentLog() error {
	filename := fmt.Sprintf("%s.%06d", w.basePath, w.sequence)

	file, err := os.OpenFile(filename, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to open WAL file: %w", err)
	}

	w.file = file
	w.writer = bufio.NewWriter(file)

	return nil
}

// replayWALFile replays entries from a single WAL file
func (w *WAL) replayWALFile(filename string, callback func(WALEntryType, []byte, []byte) error) error {
	file, err := os.Open(filename)
	if err != nil {
		return fmt.Errorf("failed to open WAL file: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)

	for {
		// Read entry type
		entryTypeByte, err := reader.ReadByte()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("failed to read entry type: %w", err)
		}

		entryType := WALEntryType(entryTypeByte)

		// Read key length
		keyLenBytes := make([]byte, 4)
		if _, err := io.ReadFull(reader, keyLenBytes); err != nil {
			return fmt.Errorf("failed to read key length: %w", err)
		}
		keyLen := binary.LittleEndian.Uint32(keyLenBytes)

		// Read key
		key := make([]byte, keyLen)
		if _, err := io.ReadFull(reader, key); err != nil {
			return fmt.Errorf("failed to read key: %w", err)
		}

		// Read value length
		valueLenBytes := make([]byte, 4)
		if _, err := io.ReadFull(reader, valueLenBytes); err != nil {
			return fmt.Errorf("failed to read value length: %w", err)
		}
		valueLen := binary.LittleEndian.Uint32(valueLenBytes)

		// Read value
		value := make([]byte, valueLen)
		if _, err := io.ReadFull(reader, value); err != nil {
			return fmt.Errorf("failed to read value: %w", err)
		}

		// Apply the entry
		if err := callback(entryType, key, value); err != nil {
			return fmt.Errorf("callback failed: %w", err)
		}
	}

	return nil
}

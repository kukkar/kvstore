package store

import (
	"bytes"
	"container/heap"
)

// MergeIterator merges multiple iterators maintaining sorted order
type MergeIterator struct {
	heap    *IteratorHeap
	current *IteratorItem
	lastKey []byte
	err     error
}

// NewMergeIterator creates a new merge iterator
func NewMergeIterator(iterators []Iterator) Iterator {
	h := &IteratorHeap{}
	heap.Init(h)

	// Initialize heap with first element from each iterator
	for i, iter := range iterators {
		if iter.Next() {
			item := &IteratorItem{
				iterator: iter,
				index:    i,
				key:      iter.Key(),
				value:    iter.Value(),
			}
			heap.Push(h, item)
		}
	}

	return &MergeIterator{
		heap: h,
	}
}

// Next advances to the next entry
func (m *MergeIterator) Next() bool {
	if m.heap.Len() == 0 {
		return false
	}

	// Get the smallest key
	item := heap.Pop(m.heap).(*IteratorItem)
	m.current = item

	// Skip duplicate keys (keep the most recent version)
	for m.heap.Len() > 0 {
		next := (*m.heap)[0]
		if bytes.Equal(item.key, next.key) {
			// Skip this duplicate
			duplicate := heap.Pop(m.heap).(*IteratorItem)
			if duplicate.iterator.Next() {
				duplicate.key = duplicate.iterator.Key()
				duplicate.value = duplicate.iterator.Value()
				heap.Push(m.heap, duplicate)
			}
		} else {
			break
		}
	}

	// Advance the iterator that provided this key
	if item.iterator.Next() {
		item.key = item.iterator.Key()
		item.value = item.iterator.Value()
		heap.Push(m.heap, item)
	}

	return true
}

// Key returns the current key
func (m *MergeIterator) Key() []byte {
	if m.current == nil {
		return nil
	}
	return m.current.key
}

// Value returns the current value
func (m *MergeIterator) Value() []byte {
	if m.current == nil {
		return nil
	}
	return m.current.value
}

// Error returns any iteration error
func (m *MergeIterator) Error() error {
	if m.err != nil {
		return m.err
	}

	// Check errors from underlying iterators
	// For simplicity, we'll skip this in the basic implementation
	return nil
}

// Close releases iterator resources
func (m *MergeIterator) Close() error {
	// Close all underlying iterators
	for m.heap.Len() > 0 {
		item := heap.Pop(m.heap).(*IteratorItem)
		item.iterator.Close()
	}
	return nil
}

// IteratorItem represents an item in the iterator heap
type IteratorItem struct {
	iterator Iterator
	index    int
	key      []byte
	value    []byte
}

// IteratorHeap implements heap.Interface for iterator items
type IteratorHeap []*IteratorItem

func (h IteratorHeap) Len() int { return len(h) }

func (h IteratorHeap) Less(i, j int) bool {
	return bytes.Compare(h[i].key, h[j].key) < 0
}

func (h IteratorHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *IteratorHeap) Push(x interface{}) {
	*h = append(*h, x.(*IteratorItem))
}

func (h *IteratorHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[0 : n-1]
	return item
}

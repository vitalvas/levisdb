package levisdb

import (
	"container/heap"
)

// entrySource yields internal-key/value pairs in ascending internal-key order.
type entrySource interface {
	Next() bool
	internalKey() []byte
	Value() []byte
	Error() error
}

// mergeIter is a k-way merge over several entrySources, emitting entries in
// ascending internal-key order. Because internal keys sort a user key's newest
// version first, a consumer that keeps the first entry per user key sees the
// newest write, which is how compaction collapses versions.
type mergeIter struct {
	h       mergeHeap
	started bool
	err     error
}

// newReverseMergeIter builds a merger that emits entries in descending
// internal-key order over sources that each yield descending internal keys. It
// is the mirror of newMergeIter for reverse (newest-first) iteration.
func newReverseMergeIter(sources ...entrySource) *mergeIter {
	m := newMergeIter(sources...)
	m.h.descending = true
	heap.Init(&m.h)
	return m
}

type mergeSource struct {
	src entrySource
	key []byte
	val []byte
}

// newMergeIter builds a merger over the given sources, priming each.
func newMergeIter(sources ...entrySource) *mergeIter {
	m := &mergeIter{}
	for _, s := range sources {
		ms := &mergeSource{src: s}
		if s.Next() {
			ms.key = s.internalKey()
			ms.val = s.Value()
			m.h.sources = append(m.h.sources, ms)
		} else if err := s.Error(); err != nil && m.err == nil {
			m.err = err
		}
	}
	heap.Init(&m.h)
	return m
}

// Next advances to the next smallest entry and reports whether one exists.
func (m *mergeIter) Next() bool {
	if m.err != nil || len(m.h.sources) == 0 {
		return false
	}
	// Sources are already primed. Leave the winner in place until the caller
	// actually requests another entry. Its buffers stay valid without a copy,
	// and stopping at a common prefix avoids reading the next data block.
	if !m.started {
		m.started = true
		return true
	}
	top := m.h.sources[0]
	if top.src.Next() {
		top.key = top.src.internalKey()
		top.val = top.src.Value()
		heap.Fix(&m.h, 0)
	} else {
		m.err = top.src.Error()
		heap.Pop(&m.h)
	}
	return m.err == nil && len(m.h.sources) != 0
}

func (m *mergeIter) internalKey() []byte { return m.h.sources[0].key }
func (m *mergeIter) Value() []byte       { return m.h.sources[0].val }
func (m *mergeIter) Error() error        { return m.err }

// mergeHeap orders sources by internal key: ascending by default, or descending
// when descending is set (for reverse iteration).
type mergeHeap struct {
	sources    []*mergeSource
	descending bool
}

func (h mergeHeap) Len() int { return len(h.sources) }
func (h mergeHeap) Less(i, j int) bool {
	c := ikeyCompare(h.sources[i].key, h.sources[j].key)
	if h.descending {
		return c > 0
	}
	return c < 0
}
func (h mergeHeap) Swap(i, j int) { h.sources[i], h.sources[j] = h.sources[j], h.sources[i] }
func (h *mergeHeap) Push(x any)   { h.sources = append(h.sources, x.(*mergeSource)) }
func (h *mergeHeap) Pop() any {
	old := h.sources
	n := len(old)
	item := old[n-1]
	h.sources = old[:n-1]
	return item
}

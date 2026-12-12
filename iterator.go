package strata

import (
	"bytes"
	"container/heap"
)

type iterator interface {
	valid() bool
	key() []byte
	value() []byte
	kind() kind
	next()
	err() error
}

// mergeIter merges several sorted iterators into one. Sources are ordered
// newest first; when keys collide, the newest source wins and older
// versions are skipped.
type mergeIter struct {
	h    mergeHeap
	k, v []byte
	kd   kind
	ok   bool
	e    error
}

type heapItem struct {
	it   iterator
	rank int // lower = newer
}

type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	if c := bytes.Compare(h[i].it.key(), h[j].it.key()); c != 0 {
		return c < 0
	}
	return h[i].rank < h[j].rank
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(heapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func newMergeIter(sources []iterator) *mergeIter {
	m := &mergeIter{}
	for i, s := range sources {
		if s.err() != nil {
			m.e = s.err()
		}
		if s.valid() {
			m.h = append(m.h, heapItem{it: s, rank: i})
		}
	}
	heap.Init(&m.h)
	m.next()
	return m
}

func (m *mergeIter) next() {
	if m.e != nil || m.h.Len() == 0 {
		m.ok = false
		return
	}
	top := m.h[0]
	m.k = append(m.k[:0], top.it.key()...)
	m.v = append(m.v[:0], top.it.value()...)
	m.kd = top.it.kind()
	m.ok = true
	// Advance every source positioned at this key (newest already captured).
	for m.h.Len() > 0 && bytes.Equal(m.h[0].it.key(), m.k) {
		it := m.h[0].it
		it.next()
		if it.err() != nil {
			m.e = it.err()
		}
		if it.valid() {
			heap.Fix(&m.h, 0)
		} else {
			heap.Pop(&m.h)
		}
	}
}

func (m *mergeIter) valid() bool   { return m.ok }
func (m *mergeIter) key() []byte   { return m.k }
func (m *mergeIter) value() []byte { return m.v }
func (m *mergeIter) kind() kind    { return m.kd }
func (m *mergeIter) err() error    { return m.e }

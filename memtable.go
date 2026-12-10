package strata

import (
	"bytes"
	"math/rand"
)

const maxLevel = 16

// kind marks whether an entry is a live value or a deletion tombstone.
type kind byte

const (
	kindPut    kind = 1
	kindDelete kind = 2
)

type node struct {
	key   []byte
	value []byte
	kind  kind
	next  [maxLevel]*node
}

// memtable is a sorted in-memory skiplist holding the most recent writes.
// It is not safe for concurrent use; the DB serializes access.
type memtable struct {
	head  node
	level int
	size  int // approximate bytes used
	count int
	rng   *rand.Rand
}

func newMemtable() *memtable {
	return &memtable{level: 1, rng: rand.New(rand.NewSource(1))}
}

func (m *memtable) randomLevel() int {
	l := 1
	for l < maxLevel && m.rng.Intn(4) == 0 {
		l++
	}
	return l
}

// set inserts or overwrites key with the given value and kind.
func (m *memtable) set(key, value []byte, k kind) {
	var update [maxLevel]*node
	x := &m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
		update[i] = x
	}
	if n := x.next[0]; n != nil && bytes.Equal(n.key, key) {
		m.size += len(value) - len(n.value)
		n.value, n.kind = value, k
		return
	}
	lvl := m.randomLevel()
	if lvl > m.level {
		for i := m.level; i < lvl; i++ {
			update[i] = &m.head
		}
		m.level = lvl
	}
	n := &node{key: key, value: value, kind: k}
	for i := 0; i < lvl; i++ {
		n.next[i] = update[i].next[i]
		update[i].next[i] = n
	}
	m.size += len(key) + len(value) + 32
	m.count++
}

// get returns the entry for key. found reports whether the memtable knows
// about the key at all (including as a tombstone).
func (m *memtable) get(key []byte) (value []byte, k kind, found bool) {
	x := &m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].key, key) < 0 {
			x = x.next[i]
		}
	}
	if n := x.next[0]; n != nil && bytes.Equal(n.key, key) {
		return n.value, n.kind, true
	}
	return nil, 0, false
}

// seek returns the first node with key >= start.
func (m *memtable) seek(start []byte) *node {
	x := &m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].key, start) < 0 {
			x = x.next[i]
		}
	}
	return x.next[0]
}

type memIter struct{ n *node }

func (m *memtable) iter(start []byte) *memIter { return &memIter{n: m.seek(start)} }

func (it *memIter) valid() bool   { return it.n != nil }
func (it *memIter) key() []byte   { return it.n.key }
func (it *memIter) value() []byte { return it.n.value }
func (it *memIter) kind() kind    { return it.n.kind }
func (it *memIter) next()         { it.n = it.n.next[0] }
func (it *memIter) err() error    { return nil }

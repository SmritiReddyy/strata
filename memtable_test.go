package strata

import (
	"fmt"
	"testing"
)

func TestMemtableOrderAndOverwrite(t *testing.T) {
	m := newMemtable()
	for _, k := range []string{"c", "a", "b", "a"} {
		m.set([]byte(k), []byte("v"+k), kindPut)
	}
	if m.count != 3 {
		t.Fatalf("count = %d, want 3", m.count)
	}
	var got string
	for it := m.iter(nil); it.valid(); it.next() {
		got += string(it.key())
	}
	if got != "abc" {
		t.Fatalf("order = %q", got)
	}
	m.set([]byte("b"), nil, kindDelete)
	if _, k, ok := m.get([]byte("b")); !ok || k != kindDelete {
		t.Fatal("tombstone not stored")
	}
}

func TestMemtableSeek(t *testing.T) {
	m := newMemtable()
	for i := 0; i < 100; i += 2 {
		m.set([]byte(fmt.Sprintf("%03d", i)), nil, kindPut)
	}
	if it := m.iter([]byte("051")); string(it.key()) != "052" {
		t.Fatalf("seek landed on %q", it.key())
	}
}

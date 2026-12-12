package strata

import "testing"

func memWith(pairs ...string) *memtable {
	m := newMemtable()
	for i := 0; i < len(pairs); i += 2 {
		k := kindPut
		if pairs[i+1] == "" {
			k = kindDelete
		}
		m.set([]byte(pairs[i]), []byte(pairs[i+1]), k)
	}
	return m
}

func TestMergeNewestWins(t *testing.T) {
	newer := memWith("a", "new", "c", "")
	older := memWith("a", "old", "b", "x", "c", "y")
	it := newMergeIter([]iterator{newer.iter(nil), older.iter(nil)})
	var got string
	for ; it.valid(); it.next() {
		got += string(it.key()) + "=" + string(it.value()) + ";"
	}
	if got != "a=new;b=x;c=;" {
		t.Fatalf("merged = %q", got)
	}
}

func TestMergeEmpty(t *testing.T) {
	if newMergeIter(nil).valid() {
		t.Fatal("empty merge is valid")
	}
}

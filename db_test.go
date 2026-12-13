package strata

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func open(t testing.TB, dir string, o *Options) *DB {
	t.Helper()
	db, err := Open(dir, o)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func mustGet(t *testing.T, db *DB, k, want string) {
	t.Helper()
	v, err := db.Get([]byte(k))
	if err != nil {
		t.Fatalf("Get(%q): %v", k, err)
	}
	if string(v) != want {
		t.Fatalf("Get(%q) = %q, want %q", k, v, want)
	}
}

func mustMissing(t *testing.T, db *DB, k string) {
	t.Helper()
	if _, err := db.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%q) err = %v, want ErrNotFound", k, err)
	}
}

func TestBasic(t *testing.T) {
	db := open(t, t.TempDir(), nil)
	defer db.Close()
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Put([]byte("a"), []byte("3"))
	mustGet(t, db, "a", "3")
	mustGet(t, db, "b", "2")
	db.Delete([]byte("a"))
	mustMissing(t, db, "a")
	mustMissing(t, db, "zzz")
	if err := db.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: %v", err)
	}
}

func TestReadsAcrossFlushes(t *testing.T) {
	db := open(t, t.TempDir(), &Options{CompactionTrigger: 100})
	defer db.Close()
	db.Put([]byte("k"), []byte("old"))
	db.Put([]byte("gone"), []byte("x"))
	db.Flush()
	db.Put([]byte("k"), []byte("new"))
	db.Delete([]byte("gone"))
	db.Flush()
	mustGet(t, db, "k", "new")
	mustMissing(t, db, "gone")
	if s := db.Stats(); s.Tables != 2 {
		t.Fatalf("tables = %d, want 2", s.Tables)
	}
}

func TestRecoveryFromWAL(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	for i := 0; i < 100; i++ {
		db.Put([]byte(fmt.Sprintf("key%03d", i)), []byte(fmt.Sprint(i)))
	}
	db.Delete([]byte("key050"))
	db.Close() // nothing flushed: data lives only in the WAL

	db = open(t, dir, nil)
	defer db.Close()
	mustGet(t, db, "key099", "99")
	mustMissing(t, db, "key050")
}

func TestTornWALTail(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	db.Put([]byte("good"), []byte("yes"))
	db.Put([]byte("torn"), []byte("partial-write"))
	db.Close()

	// Simulate a crash mid-write by chopping the last few bytes.
	p := filepath.Join(dir, walName)
	st, _ := os.Stat(p)
	os.Truncate(p, st.Size()-3)

	db = open(t, dir, nil)
	defer db.Close()
	mustGet(t, db, "good", "yes")
	mustMissing(t, db, "torn")
}

func TestOrphanTablesRemoved(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	db.Put([]byte("a"), []byte("1"))
	db.Flush()
	db.Close()
	// A table written by a flush that crashed before updating the manifest.
	os.WriteFile(filepath.Join(dir, "000099.sst"), []byte("garbage"), 0o644)

	db = open(t, dir, nil)
	defer db.Close()
	mustGet(t, db, "a", "1")
	if _, err := os.Stat(filepath.Join(dir, "000099.sst")); !os.IsNotExist(err) {
		t.Fatal("orphan table not removed")
	}
}

func TestCompactionDropsTombstones(t *testing.T) {
	db := open(t, t.TempDir(), &Options{CompactionTrigger: 100})
	defer db.Close()
	for i := 0; i < 1000; i++ {
		db.Put([]byte(fmt.Sprintf("k%04d", i)), []byte("v"))
	}
	db.Flush()
	for i := 0; i < 1000; i += 2 {
		db.Delete([]byte(fmt.Sprintf("k%04d", i)))
	}
	db.Flush()
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	s := db.Stats()
	if s.Tables != 1 || s.TableEntries != 500 {
		t.Fatalf("after compaction: %+v", s)
	}
	mustMissing(t, db, "k0000")
	mustGet(t, db, "k0001", "v")
}

func TestLockPreventsDoubleOpen(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir, nil)
	defer db.Close()
	if _, err := Open(dir, nil); err == nil {
		t.Fatal("second Open succeeded")
	}
}

func TestScan(t *testing.T) {
	db := open(t, t.TempDir(), &Options{CompactionTrigger: 100})
	defer db.Close()
	for _, k := range []string{"apple", "banana", "cherry", "date"} {
		db.Put([]byte(k), []byte(k+"!"))
	}
	db.Flush()
	db.Delete([]byte("banana"))
	db.Put([]byte("blueberry"), []byte("b!"))

	var got []string
	db.Scan([]byte("b"), []byte("d"), func(k, v []byte) bool {
		got = append(got, string(k))
		return true
	})
	if fmt.Sprint(got) != "[blueberry cherry]" {
		t.Fatalf("scan = %v", got)
	}
}

// TestRandomizedAgainstMap drives the DB and a plain map with the same random
// operations, including reopens, flushes, and compactions, and checks they
// always agree.
func TestRandomizedAgainstMap(t *testing.T) {
	dir := t.TempDir()
	opts := &Options{MemtableSize: 8 << 10, CompactionTrigger: 3}
	db := open(t, dir, opts)
	defer func() { db.Close() }()
	model := map[string]string{}
	rng := rand.New(rand.NewSource(42))

	for i := 0; i < 20000; i++ {
		k := fmt.Sprintf("key%04d", rng.Intn(2000))
		switch r := rng.Intn(100); {
		case r < 55:
			v := fmt.Sprintf("v%d", rng.Int())
			if err := db.Put([]byte(k), []byte(v)); err != nil {
				t.Fatal(err)
			}
			model[k] = v
		case r < 75:
			db.Delete([]byte(k))
			delete(model, k)
		case r < 99:
			v, err := db.Get([]byte(k))
			want, ok := model[k]
			if ok != (err == nil) || (ok && string(v) != want) {
				t.Fatalf("op %d: Get(%s) = %q,%v; model %q,%v", i, k, v, err, want, ok)
			}
		default:
			db.Close()
			db = open(t, dir, opts)
		}
	}

	var keys []string
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var got []string
	db.Scan(nil, nil, func(k, v []byte) bool {
		if model[string(k)] != string(v) {
			t.Fatalf("scan value mismatch for %s", k)
		}
		got = append(got, string(k))
		return true
	})
	if fmt.Sprint(got) != fmt.Sprint(keys) {
		t.Fatalf("scan returned %d keys, model has %d", len(got), len(keys))
	}
	if s := db.Stats(); s.Tables == 0 {
		t.Fatalf("test never exercised flush: %+v", s)
	}
}

func BenchmarkPut(b *testing.B) {
	db := open(b, b.TempDir(), nil)
	defer db.Close()
	val := make([]byte, 100)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Put([]byte(fmt.Sprintf("key%010d", i)), val)
	}
}

func BenchmarkGet(b *testing.B) {
	db := open(b, b.TempDir(), nil)
	defer db.Close()
	const n = 100000
	val := make([]byte, 100)
	for i := 0; i < n; i++ {
		db.Put([]byte(fmt.Sprintf("key%010d", i)), val)
	}
	db.Flush()
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Get([]byte(fmt.Sprintf("key%010d", rng.Intn(n))))
	}
}

func BenchmarkGetMissing(b *testing.B) {
	db := open(b, b.TempDir(), &Options{CompactionTrigger: 100})
	defer db.Close()
	val := make([]byte, 100)
	for t := 0; t < 4; t++ {
		for i := 0; i < 25000; i++ {
			db.Put([]byte(fmt.Sprintf("key%d-%010d", t, i)), val)
		}
		db.Flush()
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db.Get([]byte(fmt.Sprintf("nope%010d", i))) // bloom filters skip disk reads
	}
}

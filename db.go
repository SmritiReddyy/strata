// Package strata is a small embeddable key-value store built on a
// log-structured merge tree: writes go to a write-ahead log and an in-memory
// skiplist, which is flushed to immutable sorted tables (SSTables) on disk.
// Tables are periodically merged by compaction.
package strata

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

var (
	// ErrNotFound is returned by Get when the key does not exist.
	ErrNotFound = errors.New("strata: key not found")
	// ErrClosed is returned when operating on a closed DB.
	ErrClosed = errors.New("strata: db closed")
	// ErrEmptyKey is returned when a key is empty.
	ErrEmptyKey = errors.New("strata: empty key")
)

// Options configures a DB. The zero value is usable.
type Options struct {
	// MemtableSize is the approximate memtable size in bytes that triggers
	// a flush to disk. Default 4 MiB.
	MemtableSize int
	// CompactionTrigger is the number of tables that triggers a full
	// compaction. Default 4.
	CompactionTrigger int
	// SyncWrites fsyncs the WAL after every write. Safer, much slower.
	SyncWrites bool
}

func (o *Options) withDefaults() Options {
	r := Options{}
	if o != nil {
		r = *o
	}
	if r.MemtableSize <= 0 {
		r.MemtableSize = 4 << 20
	}
	if r.CompactionTrigger < 2 {
		r.CompactionTrigger = 4
	}
	return r
}

// Stats is a snapshot of internal counters.
type Stats struct {
	MemtableKeys  int
	MemtableBytes int
	Tables        int
	TableEntries  uint64
	Flushes       int
	Compactions   int
}

// DB is a key-value store. It is safe for concurrent use.
type DB struct {
	mu     sync.RWMutex
	dir    string
	opts   Options
	mem    *memtable
	log    *wal
	tables []*sstable // newest first
	nextID uint64
	closed bool
	lock   *os.File

	flushes, compactions int
}

const (
	walName      = "wal.log"
	manifestName = "MANIFEST"
	lockName     = "LOCK"
)

// Open opens or creates a database in dir, replaying the WAL to recover any
// writes that were not yet flushed.
func Open(dir string, opts *Options) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := acquireLock(filepath.Join(dir, lockName))
	if err != nil {
		return nil, err
	}
	db := &DB{dir: dir, opts: opts.withDefaults(), mem: newMemtable(), nextID: 1, lock: lock}

	ids, err := readManifest(filepath.Join(dir, manifestName))
	if err != nil {
		db.releaseLock()
		return nil, err
	}
	for _, id := range ids { // manifest lists oldest first
		t, err := openSSTable(db.tablePath(id), id)
		if err != nil {
			db.closeTables()
			db.releaseLock()
			return nil, err
		}
		db.tables = append([]*sstable{t}, db.tables...)
		if id >= db.nextID {
			db.nextID = id + 1
		}
	}
	db.removeOrphans(ids)

	walPath := filepath.Join(dir, walName)
	if err := replayWAL(walPath, func(k kind, key, value []byte) {
		db.mem.set(append([]byte(nil), key...), append([]byte(nil), value...), k)
	}); err != nil {
		db.closeTables()
		db.releaseLock()
		return nil, err
	}
	if db.log, err = openWAL(walPath, db.opts.SyncWrites); err != nil {
		db.closeTables()
		db.releaseLock()
		return nil, err
	}
	return db, nil
}

func (db *DB) tablePath(id uint64) string {
	return filepath.Join(db.dir, fmt.Sprintf("%06d.sst", id))
}

// Put stores value under key.
func (db *DB) Put(key, value []byte) error { return db.write(kindPut, key, value) }

// Delete removes key. Deleting a missing key is not an error.
func (db *DB) Delete(key []byte) error { return db.write(kindDelete, key, nil) }

func (db *DB) write(k kind, key, value []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	if err := db.log.append(k, key, value); err != nil {
		return err
	}
	db.mem.set(append([]byte(nil), key...), append([]byte(nil), value...), k)
	if db.mem.size >= db.opts.MemtableSize {
		return db.flushLocked()
	}
	return nil
}

// Get returns the value for key, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}
	if v, k, ok := db.mem.get(key); ok {
		if k == kindDelete {
			return nil, ErrNotFound
		}
		return append([]byte(nil), v...), nil
	}
	for _, t := range db.tables {
		v, k, ok, err := t.get(key)
		if err != nil {
			return nil, err
		}
		if ok {
			if k == kindDelete {
				return nil, ErrNotFound
			}
			return v, nil
		}
	}
	return nil, ErrNotFound
}

// Scan calls fn for each live key in [start, end) in ascending order. A nil
// start means the beginning; a nil end means no upper bound. Returning
// false from fn stops the scan. Slices passed to fn are only valid for the
// duration of the call.
func (db *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return ErrClosed
	}
	it := db.mergedIter(start)
	for ; it.valid(); it.next() {
		if end != nil && bytes.Compare(it.key(), end) >= 0 {
			break
		}
		if it.kind() == kindDelete {
			continue
		}
		if !fn(it.key(), it.value()) {
			break
		}
	}
	return it.err()
}

func (db *DB) mergedIter(start []byte) *mergeIter {
	srcs := make([]iterator, 0, len(db.tables)+1)
	srcs = append(srcs, db.mem.iter(start))
	for _, t := range db.tables {
		srcs = append(srcs, t.iter(start))
	}
	return newMergeIter(srcs)
}

// Flush forces the memtable to disk.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	if db.mem.count == 0 {
		return nil
	}
	id := db.nextID
	w, err := newSSTWriter(db.tablePath(id))
	if err != nil {
		return err
	}
	for it := db.mem.iter(nil); it.valid(); it.next() {
		if err := w.add(it.key(), it.value(), it.kind()); err != nil {
			w.abort()
			return err
		}
	}
	if err := w.finish(); err != nil {
		os.Remove(db.tablePath(id))
		return err
	}
	t, err := openSSTable(db.tablePath(id), id)
	if err != nil {
		return err
	}
	tables := append([]*sstable{t}, db.tables...)
	if err := db.writeManifest(tables); err != nil {
		t.close()
		os.Remove(t.path)
		return err
	}
	db.nextID++
	db.tables = tables
	db.flushes++

	// The table is durable and referenced by the manifest: start a fresh WAL.
	db.log.close()
	walPath := filepath.Join(db.dir, walName)
	if err := os.Remove(walPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if db.log, err = openWAL(walPath, db.opts.SyncWrites); err != nil {
		return err
	}
	db.mem = newMemtable()

	if len(db.tables) >= db.opts.CompactionTrigger {
		return db.compactLocked()
	}
	return nil
}

// Compact merges all tables into one, discarding overwritten values and
// tombstones.
func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}
	return db.compactLocked()
}

func (db *DB) compactLocked() error {
	if len(db.tables) < 2 {
		return nil
	}
	srcs := make([]iterator, len(db.tables))
	for i, t := range db.tables {
		srcs[i] = t.iter(nil)
	}
	it := newMergeIter(srcs)

	id := db.nextID
	w, err := newSSTWriter(db.tablePath(id))
	if err != nil {
		return err
	}
	written := 0
	for ; it.valid(); it.next() {
		// Every table is being merged, so nothing older can be shadowed:
		// tombstones can be dropped entirely.
		if it.kind() == kindDelete {
			continue
		}
		if err := w.add(it.key(), it.value(), kindPut); err != nil {
			w.abort()
			return err
		}
		written++
	}
	if err := it.err(); err != nil {
		w.abort()
		return err
	}
	if err := w.finish(); err != nil {
		os.Remove(db.tablePath(id))
		return err
	}
	db.nextID++

	var next []*sstable
	if written > 0 {
		t, err := openSSTable(db.tablePath(id), id)
		if err != nil {
			return err
		}
		next = []*sstable{t}
	} else {
		os.Remove(db.tablePath(id))
	}
	if err := db.writeManifest(next); err != nil {
		for _, t := range next {
			t.close()
			os.Remove(t.path)
		}
		return err
	}
	old := db.tables
	db.tables = next
	for _, t := range old {
		t.close()
		os.Remove(t.path)
	}
	db.compactions++
	return nil
}

// Stats returns internal counters.
func (db *DB) Stats() Stats {
	db.mu.RLock()
	defer db.mu.RUnlock()
	s := Stats{
		MemtableKeys:  db.mem.count,
		MemtableBytes: db.mem.size,
		Tables:        len(db.tables),
		Flushes:       db.flushes,
		Compactions:   db.compactions,
	}
	for _, t := range db.tables {
		s.TableEntries += t.entries
	}
	return s
}

// Close flushes nothing (the WAL already holds unflushed writes) and
// releases all resources.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	err := db.log.close()
	db.closeTables()
	db.releaseLock()
	return err
}

func (db *DB) closeTables() {
	for _, t := range db.tables {
		t.close()
	}
}

// writeManifest atomically records the live tables (oldest first).
func (db *DB) writeManifest(tables []*sstable) error {
	var b strings.Builder
	for i := len(tables) - 1; i >= 0; i-- {
		fmt.Fprintf(&b, "%d\n", tables[i].id)
	}
	tmp := filepath.Join(db.dir, manifestName+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(db.dir, manifestName)); err != nil {
		return err
	}
	return syncDir(db.dir)
}

func readManifest(path string) ([]uint64, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var ids []uint64
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		id, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("strata: bad manifest line %q", line)
		}
		ids = append(ids, id)
	}
	return ids, sc.Err()
}

// removeOrphans deletes table files left behind by a crash mid-flush or
// mid-compaction (written but never referenced by the manifest).
func (db *DB) removeOrphans(live []uint64) {
	keep := map[uint64]bool{}
	for _, id := range live {
		keep[id] = true
	}
	matches, _ := filepath.Glob(filepath.Join(db.dir, "*.sst"))
	for _, m := range matches {
		id, err := strconv.ParseUint(strings.TrimSuffix(filepath.Base(m), ".sst"), 10, 64)
		if err != nil || keep[id] {
			continue
		}
		os.Remove(m)
		if id >= db.nextID {
			db.nextID = id + 1
		}
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

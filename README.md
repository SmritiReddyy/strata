# strata

A small, crash-safe key-value storage engine in Go, built on a **log-structured merge tree (LSM tree)**, the same design behind LevelDB, RocksDB, and Cassandra. It works as an embedded library or as a server that speaks the Redis protocol, so `redis-cli` can talk to it.

It has no dependencies outside the Go standard library.

```
                writes                                     reads
                  │                                          │
                  ▼                                          ▼
          ┌──────────────┐  fsync'd append          check newest → oldest
          │  WAL (log)   │◄──────────┐                       │
          └──────────────┘           │                       │
                                ┌────┴──────────┐            │
                                │   memtable    │◄───────────┤
                                │  (skiplist)   │            │
                                └────┬──────────┘            │
                       full → flush  │                       │
                                     ▼                       │
     ┌──────────┐ ┌──────────┐ ┌──────────┐                  │
     │ 000003   │ │ 000002   │ │ 000001   │◄─────────────────┘
     │  .sst    │ │  .sst    │ │  .sst    │   bloom filter → sparse index → block
     └────┬─────┘ └────┬─────┘ └────┬─────┘
          └────────────┼────────────┘
                       ▼  compaction (k-way merge, drop tombstones)
                 ┌──────────┐
                 │ 000004   │
                 └──────────┘
```

## Features

- **Write-ahead log** with CRC32 checksums per record. If the process dies mid-write, the torn record at the end is detected and dropped on recovery.
- **Skiplist memtable** that keeps recent writes sorted in memory.
- **SSTables**: immutable sorted files with a sparse block index and a **Bloom filter** (about 1% false positives), so lookups for missing keys usually skip the disk.
- **Compaction**: a heap-based k-way merge that keeps only the newest version of each key and removes deletion tombstones.
- **Atomic manifest**: written to a temp file, fsync'd, renamed, then the directory is fsync'd. Table files left by a crash and never recorded in the manifest are cleaned up on open.
- **Range scans** over the memtable and every table, with newer data taking priority.
- **Process lock** (`flock`) so two processes can't corrupt the same directory.
- **Redis-compatible server**: `GET`, `SET`, `DEL`, `EXISTS`, `PING`, `INFO`, plus `SCAN`, `FLUSH`, and `COMPACT`. Supports pipelining and inline commands.

## Quick start

### As a library

```go
db, err := strata.Open("./data", nil)
if err != nil { log.Fatal(err) }
defer db.Close()

db.Put([]byte("user:1"), []byte("ada"))
v, err := db.Get([]byte("user:1"))           // "ada"
db.Delete([]byte("user:1"))

db.Scan([]byte("user:"), []byte("user;"), func(k, v []byte) bool {
    fmt.Printf("%s = %s\n", k, v)
    return true // keep going
})
```

### As a server

```bash
go run ./cmd/strata-server -dir ./data -addr :6380
```

```bash
redis-cli -p 6380 SET hello world
redis-cli -p 6380 GET hello
redis-cli -p 6380 INFO
```

## Testing

```bash
go test -race ./...
```

The tests cover WAL recovery, torn-write recovery, orphan-table cleanup, tombstones across flushes, compaction, and locking. A **randomized model test** also runs 20,000 random puts, deletes, gets, and reopens against both strata and a plain Go `map`, and checks after every operation that they agree.

## Benchmarks

Apple M3, 100-byte values, WAL without per-write fsync:

| Operation                          | Latency     |
|------------------------------------|-------------|
| `Put`                              | ~5.6 µs/op  |
| `Get` (hit, 100k keys on disk)     | ~2.5 µs/op  |
| `Get` (miss, 4 tables)             | ~0.4 µs/op  |

The miss case is about 6× faster than a hit because the Bloom filters reject the key before any disk read.

```bash
go test -run XXX -bench .
```

## Design notes and trade-offs

- **Flushes and compactions run synchronously** inside the write that triggers them. That keeps the concurrency model simple (a single `RWMutex`) at the cost of occasional slow writes. The natural next step is moving them to a background goroutine with an immutable memtable.
- **Compaction is "merge everything"** rather than leveled. Since every table is merged, tombstones can be dropped safely. A leveled scheme (L0 → L1 → …) would bound write amplification on large datasets.
- **No per-write fsync by default**: a crash can lose the last few writes but never corrupts the database. Pass `SyncWrites: true` (or `-sync`) for full durability.

## Layout

```
db.go          Open/Get/Put/Delete/Scan, flush, compaction, manifest
wal.go         write-ahead log + recovery
memtable.go    skiplist
sstable.go     table writer/reader, sparse index, iterators
bloom.go       Bloom filter
iterator.go    k-way merge iterator
server/        RESP (Redis protocol) server
cmd/strata-server/
```

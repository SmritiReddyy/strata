// Command strata-server runs a strata database behind a Redis-compatible
// TCP interface.
//
//	strata-server -dir ./data -addr :6380
//	redis-cli -p 6380 set hello world
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/SmritiReddyy/strata"
	"github.com/SmritiReddyy/strata/server"
)

func main() {
	dir := flag.String("dir", "./strata-data", "data directory")
	addr := flag.String("addr", ":6380", "listen address")
	memMB := flag.Int("memtable-mb", 4, "memtable size in MiB before flushing")
	sync := flag.Bool("sync", false, "fsync the WAL on every write")
	flag.Parse()

	db, err := strata.Open(*dir, &strata.Options{MemtableSize: *memMB << 20, SyncWrites: *sync})
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	srv := server.New(db)
	log.Printf("strata listening on %s (data in %s)", ln.Addr(), *dir)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Print("shutting down")
		srv.Close()
	}()

	if err := srv.Serve(ln); err != nil {
		log.Print(err)
	}
	if err := db.Close(); err != nil {
		log.Fatal(err)
	}
}

// Package server exposes a strata DB over a subset of the Redis protocol
// (RESP2), so redis-cli and most Redis client libraries can talk to it.
package server

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/SmritiReddyy/strata"
)

// Server serves a DB over TCP.
type Server struct {
	db *strata.DB
	ln net.Listener
	wg sync.WaitGroup
}

// New returns a server for db.
func New(db *strata.DB) *Server { return &Server{db: db} }

// Serve accepts connections on ln until it is closed.
func (s *Server) Serve(ln net.Listener) error {
	s.ln = ln
	for {
		c, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				s.wg.Wait()
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handle(c)
		}()
	}
}

// Close stops accepting connections.
func (s *Server) Close() error { return s.ln.Close() }

func (s *Server) handle(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	w := bufio.NewWriter(c)
	for {
		args, err := readCommand(r)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				writeError(w, "ERR protocol: "+err.Error())
				w.Flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		quit := s.dispatch(w, args)
		// Pipelining: only flush once the client has nothing more buffered.
		if r.Buffered() == 0 || quit {
			if err := w.Flush(); err != nil {
				return
			}
		}
		if quit {
			return
		}
	}
}

func (s *Server) dispatch(w *bufio.Writer, args [][]byte) (quit bool) {
	cmd := strings.ToUpper(string(args[0]))
	argc := len(args) - 1
	need := func(n int) bool {
		if argc != n {
			writeError(w, fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(cmd)))
			return false
		}
		return true
	}
	switch cmd {
	case "PING":
		if argc == 1 {
			writeBulk(w, args[1])
		} else {
			w.WriteString("+PONG\r\n")
		}
	case "GET":
		if !need(1) {
			return
		}
		v, err := s.db.Get(args[1])
		switch {
		case errors.Is(err, strata.ErrNotFound):
			w.WriteString("$-1\r\n")
		case err != nil:
			writeError(w, "ERR "+err.Error())
		default:
			writeBulk(w, v)
		}
	case "SET":
		if !need(2) {
			return
		}
		if err := s.db.Put(args[1], args[2]); err != nil {
			writeError(w, "ERR "+err.Error())
			return
		}
		w.WriteString("+OK\r\n")
	case "DEL":
		if argc < 1 {
			need(1)
			return
		}
		n := 0
		for _, k := range args[1:] {
			if _, err := s.db.Get(k); err == nil {
				n++
			}
			if err := s.db.Delete(k); err != nil {
				writeError(w, "ERR "+err.Error())
				return
			}
		}
		writeInt(w, n)
	case "EXISTS":
		n := 0
		for _, k := range args[1:] {
			if _, err := s.db.Get(k); err == nil {
				n++
			}
		}
		writeInt(w, n)
	case "SCAN":
		// SCAN start end [limit] — strata-specific range scan returning
		// a flat array of key, value pairs. Use "" for an open bound.
		if argc < 2 || argc > 3 {
			writeError(w, "ERR usage: SCAN start end [limit]")
			return
		}
		limit := 1000
		if argc == 3 {
			n, err := strconv.Atoi(string(args[3]))
			if err != nil || n <= 0 {
				writeError(w, "ERR limit must be a positive integer")
				return
			}
			limit = n
		}
		var start, end []byte
		if len(args[1]) > 0 {
			start = args[1]
		}
		if len(args[2]) > 0 {
			end = args[2]
		}
		var out [][]byte
		err := s.db.Scan(start, end, func(k, v []byte) bool {
			out = append(out, append([]byte(nil), k...), append([]byte(nil), v...))
			return len(out)/2 < limit
		})
		if err != nil {
			writeError(w, "ERR "+err.Error())
			return
		}
		fmt.Fprintf(w, "*%d\r\n", len(out))
		for _, b := range out {
			writeBulk(w, b)
		}
	case "FLUSH":
		if err := s.db.Flush(); err != nil {
			writeError(w, "ERR "+err.Error())
			return
		}
		w.WriteString("+OK\r\n")
	case "COMPACT":
		if err := s.db.Compact(); err != nil {
			writeError(w, "ERR "+err.Error())
			return
		}
		w.WriteString("+OK\r\n")
	case "INFO":
		st := s.db.Stats()
		info := fmt.Sprintf("# strata\r\nmemtable_keys:%d\r\nmemtable_bytes:%d\r\ntables:%d\r\ntable_entries:%d\r\nflushes:%d\r\ncompactions:%d\r\n",
			st.MemtableKeys, st.MemtableBytes, st.Tables, st.TableEntries, st.Flushes, st.Compactions)
		writeBulk(w, []byte(info))
	case "QUIT":
		w.WriteString("+OK\r\n")
		return true
	case "COMMAND", "CLIENT", "HELLO":
		// redis-cli probes these on connect; an empty reply keeps it happy.
		w.WriteString("*0\r\n")
	default:
		writeError(w, fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(cmd)))
	}
	return false
}

// readCommand parses either a RESP array of bulk strings or an inline
// command (space separated, as typed into netcat/telnet).
func readCommand(r *bufio.Reader) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, nil
	}
	if line[0] != '*' {
		var args [][]byte
		for _, f := range strings.Fields(string(line)) {
			args = append(args, []byte(f))
		}
		return args, nil
	}
	n, err := strconv.Atoi(string(line[1:]))
	if err != nil || n < 0 || n > 1<<20 {
		return nil, errors.New("bad array length")
	}
	args := make([][]byte, n)
	for i := range args {
		hdr, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, errors.New("expected bulk string")
		}
		size, err := strconv.Atoi(string(hdr[1:]))
		if err != nil || size < 0 || size > 512<<20 {
			return nil, errors.New("bad bulk length")
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = buf[:size]
	}
	return args, nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		if errors.Is(err, bufio.ErrBufferFull) {
			return nil, errors.New("line too long")
		}
		return nil, err
	}
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return append([]byte(nil), line...), nil
}

func writeBulk(w *bufio.Writer, b []byte) {
	fmt.Fprintf(w, "$%d\r\n", len(b))
	w.Write(b)
	w.WriteString("\r\n")
}

func writeInt(w *bufio.Writer, n int) { fmt.Fprintf(w, ":%d\r\n", n) }

func writeError(w *bufio.Writer, msg string) { fmt.Fprintf(w, "-%s\r\n", msg) }

// ListenAndServe is a convenience wrapper.
func ListenAndServe(addr string, db *strata.DB) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Printf("strata listening on %s", ln.Addr())
	return New(db).Serve(ln)
}

package server

import (
	"bufio"
	"net"
	"testing"

	"github.com/SmritiReddyy/strata"
)

func TestRESP(t *testing.T) {
	db, err := strata.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	srv := New(db)
	go srv.Serve(ln)
	defer srv.Close()

	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := bufio.NewReader(c)

	cases := []struct{ send, want string }{
		{"*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n", "+OK\r\n"},
		{"*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n", "$5\r\nworld\r\n"},
		{"GET missing\r\n", "$-1\r\n"}, // inline command
		{"PING\r\n", "+PONG\r\n"},
		{"DEL hello missing\r\n", ":1\r\n"},
		{"NOPE\r\n", "-ERR unknown command 'nope'\r\n"},
	}
	for _, tc := range cases {
		c.Write([]byte(tc.send))
		got := ""
		for len(got) < len(tc.want) {
			line, err := r.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			got += line
		}
		if got != tc.want {
			t.Errorf("send %q: got %q, want %q", tc.send, got, tc.want)
		}
	}
}

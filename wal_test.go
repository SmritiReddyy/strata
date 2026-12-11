package strata

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALRoundTrip(t *testing.T) {
	p := filepath.Join(t.TempDir(), "wal.log")
	l, err := openWAL(p, true)
	if err != nil {
		t.Fatal(err)
	}
	l.append(kindPut, []byte("a"), []byte("1"))
	l.append(kindDelete, []byte("b"), nil)
	l.close()

	var got []string
	replayWAL(p, func(k kind, key, value []byte) {
		got = append(got, string(key)+"="+string(value))
	})
	if len(got) != 2 || got[0] != "a=1" || got[1] != "b=" {
		t.Fatalf("replay = %v", got)
	}
}

func TestWALCorruptRecordStopsReplay(t *testing.T) {
	p := filepath.Join(t.TempDir(), "wal.log")
	l, _ := openWAL(p, false)
	l.append(kindPut, []byte("ok"), []byte("1"))
	l.append(kindPut, []byte("bad"), []byte("2"))
	l.close()

	data, _ := os.ReadFile(p)
	data[len(data)-1] ^= 0xff // flip a bit in the last record's payload
	os.WriteFile(p, data, 0o644)

	n := 0
	replayWAL(p, func(kind, []byte, []byte) { n++ })
	if n != 1 {
		t.Fatalf("replayed %d records, want 1", n)
	}
}

func TestWALMissingFile(t *testing.T) {
	if err := replayWAL(filepath.Join(t.TempDir(), "nope"), func(kind, []byte, []byte) {}); err != nil {
		t.Fatal(err)
	}
}

package strata

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func writeTable(t *testing.T, n int) *sstable {
	t.Helper()
	p := filepath.Join(t.TempDir(), "000001.sst")
	w, err := newSSTWriter(p)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		k := kindPut
		if i%10 == 9 {
			k = kindDelete
		}
		if err := w.add([]byte(fmt.Sprintf("k%05d", i)), []byte(fmt.Sprint(i)), k); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	tbl, err := openSSTable(p, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tbl.close() })
	return tbl
}

func TestSSTableGet(t *testing.T) {
	tbl := writeTable(t, 500)
	for _, i := range []int{0, 15, 16, 17, 250, 499} {
		v, k, ok, err := tbl.get([]byte(fmt.Sprintf("k%05d", i)))
		if err != nil || !ok || string(v) != fmt.Sprint(i) {
			t.Fatalf("get %d = %q %v %v", i, v, ok, err)
		}
		if (i%10 == 9) != (k == kindDelete) {
			t.Fatalf("kind for %d = %d", i, k)
		}
	}
	for _, miss := range []string{"a", "k00000x", "z"} {
		if _, _, ok, _ := tbl.get([]byte(miss)); ok {
			t.Fatalf("found %q", miss)
		}
	}
}

func TestSSTableIterFrom(t *testing.T) {
	tbl := writeTable(t, 100)
	it := tbl.iter([]byte("k00042"))
	n := 0
	for ; it.valid(); it.next() {
		n++
	}
	if n != 58 || it.err() != nil {
		t.Fatalf("iterated %d entries, err %v", n, it.err())
	}
}

func TestSSTableRejectsOutOfOrder(t *testing.T) {
	w, _ := newSSTWriter(filepath.Join(t.TempDir(), "x.sst"))
	defer w.abort()
	w.add([]byte("b"), nil, kindPut)
	if err := w.add([]byte("a"), nil, kindPut); err == nil {
		t.Fatal("out-of-order key accepted")
	}
}

func TestSSTableCorruptFooter(t *testing.T) {
	p := filepath.Join(t.TempDir(), "bad.sst")
	os.WriteFile(p, make([]byte, 64), 0o644)
	if _, err := openSSTable(p, 1); err == nil {
		t.Fatal("opened corrupt table")
	}
}

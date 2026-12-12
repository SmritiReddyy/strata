package strata

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

// SSTable file layout:
//
//	[data entries...][index][bloom][footer]
//
// entry  = key len uvarint | value len uvarint | kind (1) | key | value
// index  = count uvarint, then per block: key len uvarint | key | offset uvarint
// footer = indexOff u64 | bloomOff u64 | entries u64 | magic u64  (32 bytes)
//
// The index is sparse: one entry per block of blockEntries keys. The index
// and bloom filter are held in memory; data blocks are read on demand.
const (
	blockEntries = 16
	footerSize   = 32
	sstMagic     = 0x5354524154414b56 // "STRATAKV"
)

var errCorrupt = errors.New("strata: corrupt sstable")

type indexEntry struct {
	key    []byte
	offset uint64
}

type sstable struct {
	id      uint64
	path    string
	f       *os.File
	index   []indexEntry
	dataEnd uint64
	filter  *bloom
	entries uint64
}

// sstWriter streams sorted entries to a new table file.
type sstWriter struct {
	f     *os.File
	w     *bufio.Writer
	off   uint64
	n     int
	index []indexEntry
	keys  [][]byte
	last  []byte
}

func newSSTWriter(path string) (*sstWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &sstWriter{f: f, w: bufio.NewWriterSize(f, 64<<10)}, nil
}

func (s *sstWriter) add(key, value []byte, k kind) error {
	if s.last != nil && bytes.Compare(key, s.last) <= 0 {
		return fmt.Errorf("strata: keys out of order: %q after %q", key, s.last)
	}
	if s.n%blockEntries == 0 {
		s.index = append(s.index, indexEntry{key: append([]byte(nil), key...), offset: s.off})
	}
	var hdr [2*binary.MaxVarintLen64 + 1]byte
	n := binary.PutUvarint(hdr[:], uint64(len(key)))
	n += binary.PutUvarint(hdr[n:], uint64(len(value)))
	hdr[n] = byte(k)
	n++
	for _, p := range [][]byte{hdr[:n], key, value} {
		if _, err := s.w.Write(p); err != nil {
			return err
		}
	}
	s.off += uint64(n + len(key) + len(value))
	kc := append([]byte(nil), key...)
	s.keys = append(s.keys, kc)
	s.last = kc
	s.n++
	return nil
}

func (s *sstWriter) finish() error {
	indexOff := s.off
	var buf []byte
	buf = binary.AppendUvarint(buf, uint64(len(s.index)))
	for _, ie := range s.index {
		buf = binary.AppendUvarint(buf, uint64(len(ie.key)))
		buf = append(buf, ie.key...)
		buf = binary.AppendUvarint(buf, ie.offset)
	}
	bf := newBloom(len(s.keys))
	for _, k := range s.keys {
		bf.add(k)
	}
	bloomOff := indexOff + uint64(len(buf))
	buf = append(buf, bf.encode()...)
	buf = binary.LittleEndian.AppendUint64(buf, indexOff)
	buf = binary.LittleEndian.AppendUint64(buf, bloomOff)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(s.n))
	buf = binary.LittleEndian.AppendUint64(buf, sstMagic)
	if _, err := s.w.Write(buf); err != nil {
		return err
	}
	if err := s.w.Flush(); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	return s.f.Close()
}

func (s *sstWriter) abort() {
	s.f.Close()
	os.Remove(s.f.Name())
}

func openSSTable(path string, id uint64) (*sstable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	t, err := loadSSTable(f)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	t.id, t.path = id, path
	return t, nil
}

func loadSSTable(f *os.File) (*sstable, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := st.Size()
	if size < footerSize {
		return nil, errCorrupt
	}
	var foot [footerSize]byte
	if _, err := f.ReadAt(foot[:], size-footerSize); err != nil {
		return nil, err
	}
	indexOff := binary.LittleEndian.Uint64(foot[0:])
	bloomOff := binary.LittleEndian.Uint64(foot[8:])
	entries := binary.LittleEndian.Uint64(foot[16:])
	if binary.LittleEndian.Uint64(foot[24:]) != sstMagic || indexOff > bloomOff || bloomOff > uint64(size-footerSize) {
		return nil, errCorrupt
	}
	meta := make([]byte, uint64(size-footerSize)-indexOff)
	if _, err := f.ReadAt(meta, int64(indexOff)); err != nil {
		return nil, err
	}
	idxBytes, bloomBytes := meta[:bloomOff-indexOff], meta[bloomOff-indexOff:]

	count, n := binary.Uvarint(idxBytes)
	if n <= 0 {
		return nil, errCorrupt
	}
	p := idxBytes[n:]
	index := make([]indexEntry, 0, count)
	for i := uint64(0); i < count; i++ {
		kl, n := binary.Uvarint(p)
		if n <= 0 || uint64(len(p)-n) < kl {
			return nil, errCorrupt
		}
		key := p[n : n+int(kl)]
		p = p[n+int(kl):]
		off, n := binary.Uvarint(p)
		if n <= 0 {
			return nil, errCorrupt
		}
		p = p[n:]
		index = append(index, indexEntry{key: key, offset: off})
	}
	return &sstable{f: f, index: index, dataEnd: indexOff, filter: decodeBloom(bloomBytes), entries: entries}, nil
}

func (t *sstable) close() error { return t.f.Close() }

// blockFor returns the index of the block that could contain key, or -1.
func (t *sstable) blockFor(key []byte) int {
	i := sort.Search(len(t.index), func(i int) bool { return bytes.Compare(t.index[i].key, key) > 0 })
	return i - 1
}

func (t *sstable) readBlock(b int) ([]byte, error) {
	start := t.index[b].offset
	end := t.dataEnd
	if b+1 < len(t.index) {
		end = t.index[b+1].offset
	}
	buf := make([]byte, end-start)
	_, err := t.f.ReadAt(buf, int64(start))
	if err == io.EOF {
		err = nil
	}
	return buf, err
}

// decodeEntry parses one entry from p and returns the bytes consumed.
func decodeEntry(p []byte) (key, value []byte, k kind, n int, err error) {
	kl, a := binary.Uvarint(p)
	if a <= 0 {
		return nil, nil, 0, 0, errCorrupt
	}
	vl, b := binary.Uvarint(p[a:])
	if b <= 0 {
		return nil, nil, 0, 0, errCorrupt
	}
	h := a + b + 1
	if uint64(len(p)) < uint64(h)+kl+vl {
		return nil, nil, 0, 0, errCorrupt
	}
	k = kind(p[a+b])
	key = p[h : h+int(kl)]
	value = p[h+int(kl) : h+int(kl)+int(vl)]
	return key, value, k, h + int(kl) + int(vl), nil
}

func (t *sstable) get(key []byte) (value []byte, k kind, found bool, err error) {
	if !t.filter.mayContain(key) {
		return nil, 0, false, nil
	}
	b := t.blockFor(key)
	if b < 0 {
		return nil, 0, false, nil
	}
	block, err := t.readBlock(b)
	if err != nil {
		return nil, 0, false, err
	}
	for len(block) > 0 {
		ek, ev, kd, n, err := decodeEntry(block)
		if err != nil {
			return nil, 0, false, err
		}
		switch c := bytes.Compare(ek, key); {
		case c == 0:
			return ev, kd, true, nil
		case c > 0:
			return nil, 0, false, nil
		}
		block = block[n:]
	}
	return nil, 0, false, nil
}

// sstIter walks a table block by block starting at the first key >= start.
type sstIter struct {
	t     *sstable
	block int
	buf   []byte
	k, v  []byte
	kd    kind
	ok    bool
	e     error
}

func (t *sstable) iter(start []byte) *sstIter {
	it := &sstIter{t: t}
	b := 0
	if start != nil {
		if b = t.blockFor(start); b < 0 {
			b = 0
		}
	}
	it.block = b - 1
	it.loadNext()
	for it.ok && start != nil && bytes.Compare(it.k, start) < 0 {
		it.next()
	}
	return it
}

func (it *sstIter) loadNext() {
	for len(it.buf) == 0 {
		it.block++
		if it.block >= len(it.t.index) {
			it.ok = false
			return
		}
		if it.buf, it.e = it.t.readBlock(it.block); it.e != nil {
			it.ok = false
			return
		}
	}
	k, v, kd, n, err := decodeEntry(it.buf)
	if err != nil {
		it.e, it.ok = err, false
		return
	}
	it.k, it.v, it.kd, it.buf, it.ok = k, v, kd, it.buf[n:], true
}

func (it *sstIter) valid() bool   { return it.ok }
func (it *sstIter) key() []byte   { return it.k }
func (it *sstIter) value() []byte { return it.v }
func (it *sstIter) kind() kind    { return it.kd }
func (it *sstIter) next()         { it.loadNext() }
func (it *sstIter) err() error    { return it.e }

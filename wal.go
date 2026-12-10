package strata

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
)

// The write-ahead log is a sequence of records:
//
//	crc32 (4 bytes, over everything after it) | payload length (4) | kind (1) | key len uvarint | key | value
//
// A torn or corrupt record at the tail is treated as the end of the log,
// which is what happens when the process dies mid-write.
type wal struct {
	f    *os.File
	w    *bufio.Writer
	sync bool
}

func openWAL(path string, sync bool) (*wal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &wal{f: f, w: bufio.NewWriter(f), sync: sync}, nil
}

func (l *wal) append(k kind, key, value []byte) error {
	var kl [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(kl[:], uint64(len(key)))
	payload := make([]byte, 0, 1+n+len(key)+len(value))
	payload = append(payload, byte(k))
	payload = append(payload, kl[:n]...)
	payload = append(payload, key...)
	payload = append(payload, value...)

	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], crc32.ChecksumIEEE(payload))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	if _, err := l.w.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := l.w.Write(payload); err != nil {
		return err
	}
	if err := l.w.Flush(); err != nil {
		return err
	}
	if l.sync {
		return l.f.Sync()
	}
	return nil
}

func (l *wal) close() error {
	if err := l.w.Flush(); err != nil {
		return err
	}
	return l.f.Close()
}

// replayWAL feeds every intact record in the log at path to fn.
func replayWAL(path string, fn func(k kind, key, value []byte)) error {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return nil // clean EOF or torn header
		}
		sum := binary.LittleEndian.Uint32(hdr[0:4])
		size := binary.LittleEndian.Uint32(hdr[4:8])
		if size > 1<<30 {
			return nil
		}
		payload := make([]byte, size)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil // torn record
		}
		if crc32.ChecksumIEEE(payload) != sum || len(payload) < 2 {
			return nil // corrupt tail
		}
		klen, n := binary.Uvarint(payload[1:])
		if n <= 0 || uint64(len(payload)-1-n) < klen {
			return nil
		}
		key := payload[1+n : 1+n+int(klen)]
		value := payload[1+n+int(klen):]
		fn(kind(payload[0]), key, value)
	}
}

//go:build unix

package strata

import (
	"errors"
	"os"
	"syscall"
)

// acquireLock takes an exclusive advisory lock so two processes can't open
// the same database directory at once.
func acquireLock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("strata: database is locked by another process")
	}
	return f, nil
}

func (db *DB) releaseLock() {
	if db.lock != nil {
		syscall.Flock(int(db.lock.Fd()), syscall.LOCK_UN)
		db.lock.Close()
		db.lock = nil
	}
}

package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

func (l *Log) epochPath() string { return filepath.Join(l.dir, "epochs.json") }

func (l *Log) saveEpochs() error {
	b, err := json.Marshal(l.epochs)
	if err != nil {
		return err
	}
	return WriteFileAtomic(l.epochPath(), b)
}

func (l *Log) loadEpochs() error {
	b, err := os.ReadFile(l.epochPath())
	if errors.Is(err, os.ErrNotExist) {
		if l.active().next > 0 {
			return fmt.Errorf("%s: epochs.json is missing from a non-empty log", l.dir)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, &l.epochs); err != nil {
		return fmt.Errorf("%s: epochs.json: %w", l.dir, err)
	}
	l.dropEpochsFrom(l.active().next)
	return nil
}

func (l *Log) dropEpochsFrom(end int64) {
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Start >= end })
	l.epochs = l.epochs[:i]
}

func (l *Log) epochAt(off int64) uint32 {
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Start > off })
	if i == 0 {
		return 0
	}
	return l.epochs[i-1].Epoch
}

// EpochAt returns the epoch of the record at off, or 0 if it is unknown.
func (l *Log) EpochAt(off int64) uint32 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.epochAt(off)
}

// Tail returns the end offset and the epoch of the last record atomically.
func (l *Log) Tail() (end int64, epoch uint32) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if n := len(l.epochs); n > 0 {
		epoch = l.epochs[n-1].Epoch
	}
	return l.active().next, epoch
}

// EndOffsetForEpoch returns the largest known epoch <= e and the offset where
// that epoch ends in this log. ok is false when every known epoch is newer.
func (l *Log) EndOffsetForEpoch(e uint32) (epoch uint32, end int64, ok bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	i := sort.Search(len(l.epochs), func(i int) bool { return l.epochs[i].Epoch > e })
	if i == 0 {
		return 0, 0, false
	}
	end = l.active().next
	if i < len(l.epochs) {
		end = l.epochs[i].Start
	}
	return l.epochs[i-1].Epoch, end, true
}

// EpochStarts counts the epochs that begin in [from, to). Each begins with one
// control record, so this is also the number of control records in that range.
func (l *Log) EpochStarts(from, to int64) (n int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for _, e := range l.epochs {
		if e.Start >= from && e.Start < to {
			n++
		}
	}
	return n
}

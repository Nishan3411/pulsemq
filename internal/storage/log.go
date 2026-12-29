// Package storage implements the segmented append-only log under every
// partition: sparse offset index, CRC-checked recovery, retention, the leader
// epoch history used to find divergence, and producer deduplication state.
package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Nishan3411/pulsemq/internal/record"
)

var (
	// ErrOffsetRange means the offset is below the log start or above its end.
	ErrOffsetRange = errors.New("offset out of range")
	// ErrGap means a replicated batch does not start at the log end.
	ErrGap    = errors.New("replicated batch is not contiguous with the log")
	ErrClosed = errors.New("log is closed")
)

// Options configures a Log.
type Options struct {
	SegmentBytes  int64 // roll the active segment beyond this size
	IndexInterval int64 // bytes between sparse index entries
	Logf          func(format string, args ...any)
}

func (o *Options) defaults() {
	if o.SegmentBytes <= 0 {
		o.SegmentBytes = 64 << 20
	}
	o.SegmentBytes = min(o.SegmentBytes, 1<<30) // index positions are 32 bits
	if o.IndexInterval <= 0 {
		o.IndexInterval = 4096
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
}

// epochStart records the first offset written by a leader epoch.
type epochStart struct {
	Epoch uint32 `json:"epoch"`
	Start int64  `json:"start"`
}

// Log is a partition log. All methods are safe for concurrent use.
type Log struct {
	mu        sync.RWMutex
	dir       string
	opts      Options
	segs      []*segment // ordered; the last one is active
	epochs    []epochStart
	dataEnd   int64 // offset after the last non-control record
	producers *producerTable
	closed    bool
}

// Open opens or creates the log in dir and recovers from an unclean shutdown.
//
// Rolling a segment fsyncs it, so only the active segment can hold a torn write.
// The active segment is scanned in full; the log ends at the first batch that
// fails its checksum. The discarded bytes are kept in a .torn file.
func Open(dir string, opts Options) (_ *Log, err error) {
	opts.defaults()
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	l := &Log{dir: dir, opts: opts, producers: newProducerTable()}
	defer func() {
		if err != nil {
			l.closeAll()
		}
	}()
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range ents {
		if name, ok := strings.CutSuffix(e.Name(), ".log"); ok {
			if b, err := strconv.ParseInt(name, 10, 64); err == nil {
				bases = append(bases, b)
			}
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	if len(bases) == 0 {
		s, err := createSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		l.segs = []*segment{s}
	}
	for i, b := range bases {
		s, err := openSegment(dir, b)
		if err != nil {
			return nil, err
		}
		l.segs = append(l.segs, s)
		if i == len(bases)-1 {
			if err := l.recoverActive(s); err != nil {
				return nil, err
			}
			break
		}
		if err := s.loadClosed(opts.IndexInterval); err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		if s.next != bases[i+1] {
			return nil, fmt.Errorf("%s: segment %d ends at %d but the next segment starts at %d", dir, s.base, s.next, bases[i+1])
		}
	}
	if err := l.loadEpochs(); err != nil {
		return nil, err
	}
	return l, l.rebuildDerived()
}

func (l *Log) recoverActive(s *segment) error {
	fileSize := s.size
	if err := s.rebuild(l.opts.IndexInterval, false); err != nil {
		return err
	}
	if s.size == fileSize {
		return nil
	}
	tail := make([]byte, fileSize-s.size)
	if _, err := s.f.ReadAt(tail, s.size); err != nil {
		return err
	}
	torn := segPath(l.dir, s.base, ".torn")
	if err := os.WriteFile(torn, tail, 0o640); err != nil {
		return err
	}
	l.opts.Logf("log %s: recovery discarded %d bytes that failed validation; the log ends at offset %d; discarded bytes kept in %s",
		filepath.Base(l.dir), len(tail), s.next, filepath.Base(torn))
	if err := s.f.Truncate(s.size); err != nil {
		return err
	}
	return s.f.Sync()
}

func (l *Log) closeAll() {
	for _, s := range l.segs {
		_ = s.close()
	}
}

// rebuildDerived recomputes state derived from recent batches: the end of the
// last data batch and the producer table. The producer table covers the active
// and the previous segment, which bounds the work.
func (l *Log) rebuildDerived() error {
	l.producers = newProducerTable()
	start := l.segs[0].base
	l.dataEnd = start
	recent := max(0, len(l.segs)-2)
	for _, s := range l.segs[recent:] {
		if _, err := s.scan(0, func(b record.Batch, _ int64) error {
			l.observe(&b)
			return nil
		}); err != nil {
			return err
		}
	}
	// Only control batches in the recent segments: look further back.
	for i := recent - 1; i >= 0 && l.dataEnd == start; i-- {
		s := l.segs[i]
		for pos := int64(0); pos < s.size; {
			n, next, attrs, err := s.header(pos)
			if err != nil {
				return err
			}
			if attrs&record.AttrControl == 0 {
				l.dataEnd = next
			}
			pos += n
		}
	}
	return nil
}

func (l *Log) observe(b *record.Batch) {
	if !b.Control() {
		l.dataEnd = b.NextOffset()
	}
	if b.ProducerID != 0 {
		l.producers.add(b.ProducerID, b.Sequence, b.BaseOffset, b.Count, b.Timestamp)
	}
}

func (l *Log) active() *segment { return l.segs[len(l.segs)-1] }

func (l *Log) roll() error {
	s := l.active()
	if err := errors.Join(s.f.Sync(), s.idxFile.Sync()); err != nil {
		return err
	}
	n, err := createSegment(l.dir, s.next)
	if err != nil {
		return err
	}
	l.segs = append(l.segs, n)
	return nil
}

func (l *Log) appendLocked(raw []byte, b *record.Batch) error {
	if a := l.active(); a.size > 0 && a.size+int64(len(raw)) > l.opts.SegmentBytes {
		if err := l.roll(); err != nil {
			return err
		}
	}
	// The epoch history is made durable before the first batch of the epoch. An
	// entry that points past the log end after a crash is dropped on load.
	if n := len(l.epochs); n == 0 || b.Epoch > l.epochs[n-1].Epoch {
		l.epochs = append(l.epochs, epochStart{b.Epoch, b.BaseOffset})
		if err := l.saveEpochs(); err != nil {
			l.epochs = l.epochs[:n]
			return err
		}
	}
	if err := l.active().append(raw, b, l.opts.IndexInterval); err != nil {
		return err
	}
	l.observe(b)
	return nil
}

// AppendResult describes where a leader append landed.
type AppendResult struct {
	Base, Last int64
	Epoch      uint32
	Duplicate  bool // the producer already wrote this sequence at Base
}

// Append assigns offsets to an encoded batch (see record.NewBatch) and writes
// it. A (producerID, sequence) pair that is still remembered is not written
// again; the original offsets are returned.
func (l *Log) Append(raw []byte, epoch uint32) (AppendResult, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return AppendResult{}, ErrClosed
	}
	base := l.active().next
	record.Finalize(raw, base, epoch)
	b, err := record.Parse(raw)
	if err != nil {
		return AppendResult{}, err
	}
	if b.ProducerID != 0 {
		if at, count, ok := l.producers.find(b.ProducerID, b.Sequence); ok {
			return AppendResult{Base: at, Last: at + int64(count) - 1, Epoch: l.epochAt(at), Duplicate: true}, nil
		}
	}
	if err := l.appendLocked(raw, &b); err != nil {
		return AppendResult{}, err
	}
	return AppendResult{Base: base, Last: b.NextOffset() - 1, Epoch: epoch}, nil
}

// AppendReplicated writes batches copied verbatim from a leader.
func (l *Log) AppendReplicated(raw []byte) error {
	batches, err := record.ParseAll(raw)
	if err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	for i := range batches {
		b := &batches[i]
		if b.BaseOffset != l.active().next {
			return fmt.Errorf("%w: batch at %d, log end %d", ErrGap, b.BaseOffset, l.active().next)
		}
		if n := len(l.epochs); n > 0 && b.Epoch < l.epochs[n-1].Epoch {
			return fmt.Errorf("replicated batch at %d has epoch %d, older than %d", b.BaseOffset, b.Epoch, l.epochs[n-1].Epoch)
		}
		if err := l.appendLocked(b.Raw, b); err != nil {
			return err
		}
	}
	return nil
}

// Read returns raw batches starting with the batch that contains off. Batches
// that extend beyond limit are not returned. An empty result means no data yet.
// The result may end at a segment boundary before maxBytes is reached.
func (l *Log) Read(off int64, maxBytes int, limit int64) ([]byte, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	start, end := l.segs[0].base, l.active().next
	if off < start || off > end {
		return nil, fmt.Errorf("%w: %d is not in [%d, %d]", ErrOffsetRange, off, start, end)
	}
	if off >= limit || off == end {
		return nil, nil
	}
	i := sort.Search(len(l.segs), func(i int) bool { return l.segs[i].base > off })
	return l.segs[i-1].read(off, maxBytes, limit, l.opts.IndexInterval)
}

// Start is the first retained offset.
func (l *Log) Start() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segs[0].base
}

// End is the offset the next record will receive.
func (l *Log) End() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.active().next
}

// DataEnd is the offset after the last non-control record.
func (l *Log) DataEnd() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.dataEnd
}

func (l *Log) size() (n int64) {
	for _, s := range l.segs {
		n += s.size
	}
	return n
}

// Size is the number of bytes in all segments.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.size()
}

// Segments is the number of segment files.
func (l *Log) Segments() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.segs)
}

// SetSegmentBytes changes the roll threshold for future appends.
func (l *Log) SetSegmentBytes(n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.opts.SegmentBytes = n
	l.opts.defaults()
}

// Sync flushes the active segment and returns the end offset that is now
// durable. It does not block appends while the disk works. With full set the
// data must survive power loss; otherwise see syncData.
func (l *Log) Sync(full bool) (int64, error) {
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return 0, ErrClosed
	}
	s, end := l.active(), l.active().next
	l.mu.RUnlock()
	err := syncData(s.f, full)
	if errors.Is(err, os.ErrClosed) { // removed by a concurrent truncate or reset
		return 0, nil
	}
	return end, err
}

// Close flushes and closes the log.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	err := errors.Join(l.active().f.Sync(), l.active().idxFile.Sync())
	l.closeAll()
	return err
}

// Remove closes the log and deletes its directory.
func (l *Log) Remove() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.closed = true
		l.closeAll()
	}
	return os.RemoveAll(l.dir)
}

// TruncateTo removes every record at or after off. If off falls inside a batch
// the whole batch is removed.
func (l *Log) TruncateTo(off int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if off >= l.active().next {
		return nil
	}
	if off < l.segs[0].base {
		return fmt.Errorf("%w: truncate to %d below log start %d", ErrOffsetRange, off, l.segs[0].base)
	}
	for len(l.segs) > 1 && l.active().base >= off {
		if err := l.active().remove(l.dir); err != nil {
			return err
		}
		l.segs = l.segs[:len(l.segs)-1]
	}
	s := l.active()
	pos, err := s.position(off)
	if err != nil {
		return err
	}
	if err := s.f.Truncate(pos); err != nil {
		return err
	}
	s.size = pos
	if err := s.rebuild(l.opts.IndexInterval, true); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	l.dropEpochsFrom(s.next)
	if err := l.saveEpochs(); err != nil {
		return err
	}
	return l.rebuildDerived()
}

// ResetTo discards the whole log and restarts it, empty, at off. prevEpoch is
// the epoch of the record at off-1.
func (l *Log) ResetTo(off int64, prevEpoch uint32) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	// Removal runs from the oldest segment, which keeps the remaining files
	// contiguous if the process dies halfway.
	for _, s := range l.segs {
		if err := s.remove(l.dir); err != nil {
			return err
		}
	}
	s, err := createSegment(l.dir, off)
	if err != nil {
		l.closed = true
		return err
	}
	l.segs = []*segment{s}
	l.epochs = nil
	if prevEpoch > 0 && off > 0 {
		l.epochs = []epochStart{{prevEpoch, off - 1}}
	}
	l.dataEnd = off
	l.producers = newProducerTable()
	return l.saveEpochs()
}

// DeletePrefix removes sealed segments that contain only offsets below off.
func (l *Log) DeletePrefix(off int64) (removed int, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deleteWhile(func(s *segment) bool { return s.next <= off })
}

// Retention limits; zero means unlimited.
type Retention struct {
	MaxAgeMs int64
	MaxBytes int64
}

// ApplyRetention deletes sealed segments that are too old or exceed the size
// budget, but never anything at or above hw, which may still be uncommitted.
func (l *Log) ApplyRetention(r Retention, nowMs, hw int64) (removed int, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	if a := l.active(); r.MaxAgeMs > 0 && a.size > 0 && a.next <= hw && nowMs-a.lastTS > r.MaxAgeMs {
		if err := l.roll(); err != nil { // lets a quiet partition expire completely
			return 0, err
		}
	}
	return l.deleteWhile(func(s *segment) bool {
		if s.next > hw {
			return false
		}
		return (r.MaxAgeMs > 0 && nowMs-s.lastTS > r.MaxAgeMs) || (r.MaxBytes > 0 && l.size()-s.size >= r.MaxBytes)
	})
}

func (l *Log) deleteWhile(cond func(*segment) bool) (int, error) {
	if l.closed {
		return 0, ErrClosed
	}
	removed := 0
	for len(l.segs) > 1 && cond(l.segs[0]) {
		if err := l.segs[0].remove(l.dir); err != nil {
			return removed, err
		}
		l.segs = l.segs[1:]
		removed++
	}
	if removed == 0 {
		return 0, nil
	}
	start := l.segs[0].base
	l.dataEnd = max(l.dataEnd, start)
	// Keep the entry covering start-1 so a follower that ends exactly at the
	// log start can still be checked for divergence.
	i := 0
	for i+1 < len(l.epochs) && l.epochs[i+1].Start < start {
		i++
	}
	if i > 0 {
		l.epochs = append([]epochStart(nil), l.epochs[i:]...)
	}
	return removed, l.saveEpochs()
}

var errFound = errors.New("found")

// OffsetForTime returns the first offset whose batch was appended at or after ts.
func (l *Log) OffsetForTime(ts int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return 0, ErrClosed
	}
	for _, s := range l.segs {
		if s.size == 0 || s.lastTS < ts {
			continue
		}
		var off int64
		_, err := s.scan(0, func(b record.Batch, _ int64) error {
			if b.Timestamp >= ts {
				off = b.BaseOffset
				return errFound
			}
			return nil
		})
		if errors.Is(err, errFound) {
			return off, nil
		}
		if err != nil {
			return 0, err
		}
	}
	return l.active().next, nil
}

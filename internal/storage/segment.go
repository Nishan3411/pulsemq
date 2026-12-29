package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"github.com/Nishan3411/pulsemq/internal/record"
)

// indexEntry maps an offset (relative to the segment base) to a file position.
type indexEntry struct{ rel, pos uint32 }

// segment is one append-only file plus its sparse index. Files are named after
// the first offset they may contain.
type segment struct {
	base    int64
	next    int64 // offset after the last record
	size    int64
	lastTS  int64
	f       *os.File
	idxFile *os.File
	index   []indexEntry
	sinceIx int64 // bytes appended since the last index entry
}

func segPath(dir string, base int64, ext string) string {
	return filepath.Join(dir, fmt.Sprintf("%020d%s", base, ext))
}

func createSegment(dir string, base int64) (*segment, error) {
	f, err := os.OpenFile(segPath(dir, base, ".log"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return nil, err
	}
	ix, err := os.OpenFile(segPath(dir, base, ".index"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		f.Close()
		return nil, err
	}
	return &segment{base: base, next: base, f: f, idxFile: ix}, syncDir(dir)
}

func openSegment(dir string, base int64) (*segment, error) {
	f, err := os.OpenFile(segPath(dir, base, ".log"), os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	ix, err := os.OpenFile(segPath(dir, base, ".index"), os.O_RDWR|os.O_CREATE, 0o640)
	if err != nil {
		f.Close()
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		ix.Close()
		return nil, err
	}
	return &segment{base: base, next: base, size: st.Size(), f: f, idxFile: ix}, nil
}

// loadClosed prepares a sealed segment. Sealed segments were fsynced when they
// were rolled, so only the bytes after the last index entry are re-verified.
func (s *segment) loadClosed(interval int64) error {
	raw, err := io.ReadAll(io.NewSectionReader(s.idxFile, 0, 1<<30))
	if err != nil {
		return err
	}
	valid := len(raw)%8 == 0
	s.index = make([]indexEntry, 0, len(raw)/8)
	for i := 0; valid && i+8 <= len(raw); i += 8 {
		e := indexEntry{binary.BigEndian.Uint32(raw[i:]), binary.BigEndian.Uint32(raw[i+4:])}
		if n := len(s.index); int64(e.pos) >= s.size || (n > 0 && (e.pos <= s.index[n-1].pos || e.rel <= s.index[n-1].rel)) {
			valid = false
			break
		}
		s.index = append(s.index, e)
	}
	if valid {
		from := int64(0)
		if n := len(s.index); n > 0 {
			from = int64(s.index[n-1].pos)
			s.next = s.base + int64(s.index[n-1].rel)
		}
		end, err := s.scan(from, func(b record.Batch, _ int64) error {
			if b.BaseOffset != s.next {
				return record.ErrCorrupt
			}
			s.next, s.lastTS = b.NextOffset(), b.Timestamp
			return nil
		})
		if err == nil && end == s.size {
			return nil
		}
	}
	// The index is missing or disagrees with the log: rebuild it from the log.
	return s.rebuild(interval, true)
}

// rebuild scans the whole segment and recreates the index. With strict set, an
// invalid byte is an error. Otherwise the scan stops at the first invalid batch
// and leaves the valid length in s.size for the caller to truncate to.
func (s *segment) rebuild(interval int64, strict bool) error {
	s.index, s.next, s.sinceIx, s.lastTS = nil, s.base, 0, 0
	fileSize := s.size
	end, err := s.scan(0, func(b record.Batch, pos int64) error {
		if b.BaseOffset != s.next {
			return fmt.Errorf("%w: offset %d where %d was expected", record.ErrCorrupt, b.BaseOffset, s.next)
		}
		s.noteBatch(&b, pos, interval)
		return nil
	})
	if err != nil && !errors.Is(err, record.ErrCorrupt) && !errors.Is(err, record.ErrShort) {
		return err
	}
	if end != fileSize && strict {
		return fmt.Errorf("segment %d is damaged at byte %d of %d: %w", s.base, end, fileSize, err)
	}
	s.size = end
	return s.rewriteIndex()
}

func (s *segment) noteBatch(b *record.Batch, pos, interval int64) {
	if s.sinceIx >= interval {
		s.index = append(s.index, indexEntry{uint32(b.BaseOffset - s.base), uint32(pos)})
		s.sinceIx = 0
	}
	s.sinceIx += int64(len(b.Raw))
	s.next = b.NextOffset()
	s.lastTS = b.Timestamp
}

func (s *segment) rewriteIndex() error {
	buf := make([]byte, 0, len(s.index)*8)
	for _, e := range s.index {
		buf = binary.BigEndian.AppendUint32(buf, e.rel)
		buf = binary.BigEndian.AppendUint32(buf, e.pos)
	}
	if err := s.idxFile.Truncate(0); err != nil {
		return err
	}
	_, err := s.idxFile.WriteAt(buf, 0)
	return err
}

// scan parses and checksums batches from pos to s.size. It returns the position
// after the last batch that was accepted.
func (s *segment) scan(pos int64, visit func(record.Batch, int64) error) (int64, error) {
	const chunk = 1 << 20
	var buf []byte
	bufPos := pos
	for pos < s.size {
		have := buf[pos-bufPos:]
		n, err := record.PeekLength(have)
		if err == nil && n > len(have) {
			err = record.ErrShort
		}
		if errors.Is(err, record.ErrShort) {
			want := min(max(int64(chunk), int64(n)), s.size-pos)
			if int64(len(have)) >= want { // the file itself ends mid-batch
				return pos, record.ErrShort
			}
			buf = make([]byte, want)
			if _, err := s.f.ReadAt(buf, pos); err != nil {
				return pos, err
			}
			bufPos = pos
			continue
		}
		if err != nil {
			return pos, err
		}
		b, err := record.Parse(have)
		if err != nil {
			return pos, err
		}
		if err := visit(b, pos); err != nil {
			return pos, err
		}
		pos += int64(n)
	}
	return pos, nil
}

func (s *segment) append(raw []byte, b *record.Batch, interval int64) error {
	if _, err := s.f.WriteAt(raw, s.size); err != nil {
		// Leave no partial batch behind, for example when the disk is full.
		return errors.Join(err, s.f.Truncate(s.size))
	}
	before := len(s.index)
	s.noteBatch(b, s.size, interval)
	if len(s.index) > before {
		var ent [8]byte
		binary.BigEndian.PutUint32(ent[:], s.index[before].rel)
		binary.BigEndian.PutUint32(ent[4:], s.index[before].pos)
		// A lost index entry costs scan time, never data: the index is rebuilt
		// from the log when it does not validate.
		_, _ = s.idxFile.WriteAt(ent[:], int64(before)*8)
	}
	s.size += int64(len(raw))
	return nil
}

// lookup returns the greatest indexed position whose offset is <= off.
func (s *segment) lookup(off int64) int64 {
	rel := off - s.base
	i := sort.Search(len(s.index), func(i int) bool { return int64(s.index[i].rel) > rel })
	if i == 0 {
		return 0
	}
	return int64(s.index[i-1].pos)
}

// position returns the byte position of the batch containing off.
func (s *segment) position(off int64) (int64, error) {
	pos := s.lookup(off)
	for pos < s.size {
		n, next, _, err := s.header(pos)
		if err != nil {
			return 0, err
		}
		if next > off {
			return pos, nil
		}
		pos += n
	}
	return s.size, nil
}

// header reads batch metadata at pos without reading its records.
func (s *segment) header(pos int64) (length, next int64, attrs uint8, err error) {
	var h [record.HeaderSize]byte
	if _, err = s.f.ReadAt(h[:], pos); err != nil {
		return 0, 0, 0, err
	}
	n, err := record.PeekLength(h[:])
	if err != nil {
		return 0, 0, 0, err
	}
	_, next, attrs = record.PeekHeader(h[:])
	return int64(n), next, attrs, nil
}

// read returns whole batches starting with the one containing off. It returns
// at least one batch if one is available, then stops at maxBytes or before the
// first batch that extends past limit.
func (s *segment) read(off int64, maxBytes int, limit, interval int64) ([]byte, error) {
	pos := s.lookup(off)
	want := int64(maxBytes) + interval + record.HeaderSize
	for {
		n := min(want, s.size-pos)
		if n <= 0 {
			return nil, nil
		}
		buf := make([]byte, n)
		if _, err := s.f.ReadAt(buf, pos); err != nil {
			return nil, err
		}
		start, end, grow := -1, 0, want*2
		for i := 0; i+record.HeaderSize <= len(buf) && (start < 0 || end-start < maxBytes); {
			l, err := record.PeekLength(buf[i:])
			if err != nil {
				return nil, err
			}
			_, next, _ := record.PeekHeader(buf[i:])
			if next > limit {
				if start < 0 {
					return nil, nil
				}
				break
			}
			if i+l > len(buf) {
				grow = max(grow, int64(i+l)) // a single batch larger than the buffer
				break
			}
			if next > off {
				if start < 0 {
					start = i
				}
				end = i + l
			}
			i += l
		}
		if start >= 0 {
			return buf[start:end:end], nil
		}
		if n == s.size-pos {
			return nil, nil
		}
		want = grow
	}
}

func (s *segment) close() error { return errors.Join(s.f.Close(), s.idxFile.Close()) }

func (s *segment) remove(dir string) error {
	_ = s.close()
	return errors.Join(os.Remove(segPath(dir, s.base, ".log")), os.Remove(segPath(dir, s.base, ".index")))
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// WriteFileAtomic replaces path so that a crash leaves either the old or the
// new content, never a mixture.
func WriteFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

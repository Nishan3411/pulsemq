package storage

// SegmentInfo describes one segment file.
type SegmentInfo struct {
	Base          int64 `json:"base"`
	Next          int64 `json:"next"` // offset after its last record
	Bytes         int64 `json:"bytes"`
	LastTimestamp int64 `json:"lastTimestamp,omitempty"`
	IndexEntries  int   `json:"indexEntries"`
	Active        bool  `json:"active"`
}

// EpochInfo says from which offset on a leader wrote.
type EpochInfo struct {
	Epoch uint32 `json:"epoch"`
	Start int64  `json:"start"`
}

// Layout describes the files of the log and its leader history, oldest first.
func (l *Log) Layout() ([]SegmentInfo, []EpochInfo) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	segs, epochs := make([]SegmentInfo, len(l.segs)), make([]EpochInfo, len(l.epochs))
	for i, s := range l.segs {
		segs[i] = SegmentInfo{Base: s.base, Next: s.next, Bytes: s.size, LastTimestamp: s.lastTS, IndexEntries: len(s.index), Active: i == len(l.segs)-1}
	}
	for i, e := range l.epochs {
		epochs[i] = EpochInfo(e)
	}
	return segs, epochs
}

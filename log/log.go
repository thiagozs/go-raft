package log

import (
	"errors"
	"sync"
)

// ErrIndexOutOfBounds is returned when the caller references an index that has
// been compacted from the log or is otherwise invalid.
var ErrIndexOutOfBounds = errors.New("raftlog: index out of bounds")

// Entry represents a single state machine command within the replicated log.
// Each entry belongs to a specific term and carries the log index that
// uniquely identifies it within the Raft log.
type Entry struct {
	Term    uint64
	Index   uint64
	Command []byte
}

// SnapshotMeta describes the state of the log at the moment a snapshot was
// taken. It is used to restore the log offset after compaction.
type SnapshotMeta struct {
	LastIndex uint64
	LastTerm  uint64
}

// Log maintains an in-memory, concurrency-safe representation of the Raft log
// while supporting truncation and compaction.
type Log struct {
	mu      sync.RWMutex
	offset  uint64
	entries []Entry
}

// New returns an empty log instance.
func New() *Log {
	return &Log{}
}

// LastIndex reports the highest log index that is currently retained.
func (l *Log) LastIndex() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.entries) == 0 {
		return l.offset
	}
	return l.entries[len(l.entries)-1].Index
}

// LastTerm reports the term associated with the highest retained index.
func (l *Log) LastTerm() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

// Term returns the term for the given index if it is present in the log.
func (l *Log) Term(index uint64) (uint64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if index <= l.offset {
		return 0, ErrIndexOutOfBounds
	}

	pos := index - l.offset - 1
	if pos >= uint64(len(l.entries)) {
		return 0, ErrIndexOutOfBounds
	}

	return l.entries[pos].Term, nil
}

// Entry returns the log entry stored at the provided index if it exists.
func (l *Log) Entry(index uint64) (Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if index <= l.offset {
		return Entry{}, ErrIndexOutOfBounds
	}

	pos := index - l.offset - 1
	if pos >= uint64(len(l.entries)) {
		return Entry{}, ErrIndexOutOfBounds
	}

	return l.entries[pos], nil
}

// Slice returns a copy of the entries starting at the provided index. The
// caller is expected to ensure index > offset.
func (l *Log) Slice(from uint64) ([]Entry, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if from <= l.offset {
		return nil, ErrIndexOutOfBounds
	}

	pos := from - l.offset - 1
	if pos > uint64(len(l.entries)) {
		return nil, ErrIndexOutOfBounds
	}

	snapshot := make([]Entry, len(l.entries[pos:]))
	copy(snapshot, l.entries[pos:])
	return snapshot, nil
}

// Append stores the provided entries at the tail of the log. The caller must
// ensure the indexes are sequential and contiguous.
func (l *Log) Append(entries ...Entry) {
	if len(entries) == 0 {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	l.entries = append(l.entries, entries...)
}

// TruncateAndAppend truncates the log so that the entry at prevIndex remains
// the last element and appends the provided entries afterwards.
func (l *Log) TruncateAndAppend(prevIndex uint64, entries []Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if prevIndex < l.offset {
		return ErrIndexOutOfBounds
	}

	truncatePos := prevIndex - l.offset
	if truncatePos > uint64(len(l.entries)) {
		return ErrIndexOutOfBounds
	}

	l.entries = append(l.entries[:truncatePos], entries...)
	return nil
}

// CompactTo discards all entries up to and including the provided index and
// adjusts the offset accordingly.
func (l *Log) CompactTo(index uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if index <= l.offset {
		return nil
	}
	if index > l.offset+uint64(len(l.entries)) {
		return ErrIndexOutOfBounds
	}

	newOffset := index
	pos := index - l.offset

	if pos >= uint64(len(l.entries)) {
		l.entries = nil
	} else {
		remaining := make([]Entry, len(l.entries[pos:]))
		copy(remaining, l.entries[pos:])
		l.entries = remaining
	}

	l.offset = newOffset
	return nil
}

// ApplySnapshot updates the log offset after a snapshot has been installed.
func (l *Log) ApplySnapshot(meta SnapshotMeta) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.offset = meta.LastIndex
	l.entries = nil
}

// Offset returns the index that precedes the first retained entry.
func (l *Log) Offset() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.offset
}

// Length exposes the number of entries currently retained in the log.
func (l *Log) Length() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.entries)
}

// Persistence (WAL) implementation

package raft

import (
	"encoding/binary"
	"errors"
	"os"
	"sync"
)

var (
	ErrStorageClosed = errors.New("storage closed")
)

// ============================================================
// FilePersister - simple file-based WAL
// ============================================================

type FilePersister struct {
	mu         sync.RWMutex
	dir        string
	walFile    *os.File
	snapFile   *os.File
	closed     bool
	
	hardState  HardState
	snapshot   Snapshot
}

func NewFilePersister(dir string) (*FilePersister, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	
	fp := &FilePersister{dir: dir}
	
	walPath := dir + "/wal.log"
	walFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	fp.walFile = walFile
	
	snapPath := dir + "/snapshot.bin"
	snapFile, err := os.OpenFile(snapPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	fp.snapFile = snapFile
	
	// Load existing state
	if err := fp.loadHardState(); err != nil {
		return nil, err
	}
	if err := fp.loadSnapshot(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	
	return fp, nil
}

func (fp *FilePersister) loadHardState() error {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	// In a real implementation, we'd parse the WAL
	// For now, return empty state
	fp.hardState = HardState{}
	return nil
}

func (fp *FilePersister) loadSnapshot() error {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	// Read snapshot file
	// Simplified
	return nil
}

func (fp *FilePersister) SaveHardState(st HardState) error {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	
	if fp.closed {
		return ErrStorageClosed
	}
	
	fp.hardState = st
	
	// Write to WAL
	buf := make([]byte, 24)
	binary.BigEndian.PutUint64(buf[0:8], uint64(st.Term))
	binary.BigEndian.PutUint64(buf[8:16], uint64(st.Vote))
	binary.BigEndian.PutUint64(buf[16:24], uint64(st.Commit))
	
	_, err := fp.walFile.Write(append([]byte("HS"), buf...))
	if err != nil {
		return err
	}
	
	return fp.walFile.Sync()
}

func (fp *FilePersister) LoadHardState() (HardState, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	return fp.hardState, nil
}

func (fp *FilePersister) SaveEntries(entries []Entry) error {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	
	if fp.closed {
		return ErrStorageClosed
	}
	
	for _, e := range entries {
		// Encode entry: term(8) + index(8) + type(1) + data_len(4) + data
		buf := make([]byte, 21)
		binary.BigEndian.PutUint64(buf[0:8], uint64(e.Term))
		binary.BigEndian.PutUint64(buf[8:16], uint64(e.Index))
		buf[16] = byte(e.Type)
		binary.BigEndian.PutUint32(buf[17:21], uint32(len(e.Data)))
		
		record := append(buf, e.Data...)
		record = append([]byte("EN"), record...)
		
		if _, err := fp.walFile.Write(record); err != nil {
			return err
		}
	}
	
	return fp.walFile.Sync()
}

func (fp *FilePersister) LoadEntries(lo, hi Index, maxSize uint64) ([]Entry, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	// In real impl, scan WAL for entries in range
	// Simplified: return empty
	return nil, nil
}

func (fp *FilePersister) LastIndex() (Index, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	// Scan WAL for last index
	return 0, nil
}

func (fp *FilePersister) FirstIndex() (Index, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	return 1, nil
}

func (fp *FilePersister) Term(i Index) (Term, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	return 0, nil
}

func (fp *FilePersister) SaveSnapshot(snap Snapshot) error {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	
	if fp.closed {
		return ErrStorageClosed
	}
	
	fp.snapshot = snap
	
	// Encode snapshot
	// meta: index(8) + term(8) + conf_state_len(4) + conf_state
	// data: len(4) + data
	
	return nil
}

func (fp *FilePersister) LoadSnapshot() (Snapshot, error) {
	fp.mu.RLock()
	defer fp.mu.RUnlock()
	
	if fp.snapshot.Metadata.Index == 0 {
		return Snapshot{}, errors.New("no snapshot")
	}
	return fp.snapshot, nil
}

func (fp *FilePersister) Close() error {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	
	fp.closed = true
	
	if fp.walFile != nil {
		fp.walFile.Close()
	}
	if fp.snapFile != nil {
		fp.snapFile.Close()
	}
	
	return nil
}

// ============================================================
// MemoryStorage - in-memory for testing
// ============================================================

type MemoryStorage struct {
	mu           sync.RWMutex
	hardState    HardState
	snapshot     Snapshot
	entries      []Entry
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		entries: make([]Entry, 0, 1024),
	}
}

func (ms *MemoryStorage) InitialState() (HardState, ConfState, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	
	return ms.hardState, ms.snapshot.Metadata.ConfState, nil
}

func (ms *MemoryStorage) Entries(lo, hi Index, maxSize uint64) ([]Entry, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	
	if lo < ms.firstIndex() {
		return nil, ErrUnavailable
	}
	
	if hi > ms.lastIndex()+1 {
		hi = ms.lastIndex() + 1
	}
	
	if lo >= hi {
		return nil, nil
	}
	
	// Adjust for slice offset
	offset := lo - ms.firstIndex()
	end := hi - ms.firstIndex()
	
	if offset < 0 || end > len(ms.entries) {
		return nil, ErrUnavailable
	}
	
	result := make([]Entry, end-offset)
	copy(result, ms.entries[offset:end])
	return result, nil
}

func (ms *MemoryStorage) Term(i Index) (Term, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	
	if i < ms.firstIndex() {
		return 0, ErrUnavailable
	}
	
	if i == 0 && ms.snapshot.Metadata.Index > 0 {
		return ms.snapshot.Metadata.Term, nil
	}
	
	offset := i - ms.firstIndex()
	if offset < 0 || offset >= len(ms.entries) {
		return 0, ErrUnavailable
	}
	
	return ms.entries[offset].Term, nil
}

func (ms *MemoryStorage) LastIndex() (Index, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	
	return ms.lastIndex(), nil
}

func (ms *MemoryStorage) FirstIndex() (Index, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	
	return ms.firstIndex(), nil
}

func (ms *MemoryStorage) Snapshot() (Snapshot, error) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	
	return ms.snapshot, nil
}

func (ms *MemoryStorage) Compact(i Index) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	
	if i <= ms.firstIndex() {
		return nil
	}
	
	offset := i - ms.firstIndex()
	if offset >= 0 && offset < len(ms.entries) {
		ms.entries = ms.entries[offset:]
	}
	
	return nil
}

func (ms *MemoryStorage) Append(entries []Entry) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	
	if len(entries) == 0 {
		return nil
	}
	
	first := entries[0].Index
	last := entries[len(entries)-1].Index
	
	if first > ms.lastIndex()+1 {
		// Gap
		return ErrUnavailable
	}
	
	if first <= ms.firstIndex() {
		// Overwrite from beginning
		ms.entries = make([]Entry, len(entries))
		copy(ms.entries, entries)
	} else {
		// Overwrite/append
		offset := first - ms.firstIndex()
		if offset+len(entries) > len(ms.entries) {
			// Extend
			newEntries := make([]Entry, offset+len(entries))
			copy(newEntries, ms.entries)
			copy(newEntries[offset:], entries)
			ms.entries = newEntries
		} else {
			copy(ms.entries[offset:], entries)
		}
	}
	
	return nil
}

func (ms *MemoryStorage) CreateSnapshot(i Index, cs ConfState, data []byte) (Snapshot, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	
	if i <= ms.snapshot.Metadata.Index {
		return Snapshot{}, ErrSnapshotOutOfDate
	}
	
	if i > ms.lastIndex() {
		return Snapshot{}, ErrUnavailable
	}
	
	term, _ := ms.Term(i)
	
	snap := Snapshot{
		Data: data,
		Metadata: SnapshotMetadata{
			Index:     i,
			Term:      term,
			ConfState: cs,
		},
	}
	
	ms.snapshot = snap
	
	// Compact entries before snapshot
	if i >= ms.firstIndex() {
		offset := i - ms.firstIndex() + 1
		if offset > 0 && offset < len(ms.entries) {
			ms.entries = ms.entries[offset:]
		}
	}
	
	return snap, nil
}

func (ms *MemoryStorage) ApplySnapshot(snap Snapshot) error {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	
	if snap.Metadata.Index <= ms.snapshot.Metadata.Index {
		return ErrSnapshotOutOfDate
	}
	
	ms.snapshot = snap
	ms.entries = nil
	
	return nil
}

func (ms *MemoryStorage) Close() error {
	return nil
}

func (ms *MemoryStorage) firstIndex() Index {
	if len(ms.entries) > 0 {
		return ms.entries[0].Index
	}
	if ms.snapshot.Metadata.Index > 0 {
		return ms.snapshot.Metadata.Index + 1
	}
	return 1
}

func (ms *MemoryStorage) lastIndex() Index {
	if len(ms.entries) > 0 {
		return ms.entries[len(ms.entries)-1].Index
	}
	if ms.snapshot.Metadata.Index > 0 {
		return ms.snapshot.Metadata.Index
	}
	return 0
}

func IsEmptySnap(snap Snapshot) bool {
	return snap.Metadata.Index == 0
}
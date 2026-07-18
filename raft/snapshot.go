// Snapshot implementation

package raft

import (
	"errors"
	"fmt"
	"io"
)

// ============================================================
// Snapshot
// ============================================================

func (r *Raft) maybeSnapshot() {
	if r.raftLog.applied-r.raftLog.firstIndex() >= r.config.SnapshotCount {
		// Trigger snapshot
		// In practice, the state machine provides the snapshot data
		// For now, we'll just note it should happen
	}
}

func (r *Raft) createSnapshot(index Index, cs ConfState, data []byte) error {
	if index <= r.raftLog.committed {
		return ErrSnapshotOutOfDate
	}
	
	// Create snapshot
	snap, err := r.raftLog.createSnapshot(index, cs, data)
	if err != nil {
		return err
	}
	
	// Send snapshots to lagging followers
	for id, pr := range r.prs {
		if id == r.config.NodeID {
			continue
		}
		if pr.Match < index {
			pr.State = ProgressStateSnapshot
			pr.PendingSnapshot = snap.Metadata.Index
			r.sendSnapshot(id)
		}
	}
	
	return nil
}

func (r *Raft) sendSnapshot(to NodeID) {
	snap, err := r.raftLog.storage.Snapshot()
	if err != nil {
		return
	}
	
	r.send(Message{
		Type:     MsgInstallSnapshot,
		From:     r.config.NodeID,
		To:       to,
		Term:     r.term,
		Snapshot: &snap,
	})
}

// ============================================================
// Snapshot streaming (for large snapshots)
// ============================================================

type SnapshotChunk struct {
	Data     []byte
	Index    Index
	Term     Term
	Offset   int
	Done     bool
	ConfState ConfState
}

// SnapshotWriter writes snapshot in chunks
type SnapshotWriter struct {
	w        io.Writer
	metadata SnapshotMetadata
}

func NewSnapshotWriter(w io.Writer, meta SnapshotMetadata) *SnapshotWriter {
	return &SnapshotWriter{w: w, metadata: meta}
}

func (sw *SnapshotWriter) WriteHeader() error {
	// Write metadata: index(8) + term(8) + conf_state_len(4) + conf_state
	buf := make([]byte, 20)
	// Simplified
	return nil
}

func (sw *SnapshotWriter) WriteChunk(data []byte) error {
	// Write: len(4) + data
	return nil
}

func (sw *SnapshotWriter) Close() error {
	return nil
}

// SnapshotReader reads snapshot in chunks
type SnapshotReader struct {
	r        io.Reader
	metadata SnapshotMetadata
}

func NewSnapshotReader(r io.Reader) *SnapshotReader {
	return &SnapshotReader{r: r}
}

func (sr *SnapshotReader) ReadHeader() (SnapshotMetadata, error) {
	return sr.metadata, nil
}

func (sr *SnapshotReader) ReadChunk() ([]byte, bool, error) {
	// Read: len(4) + data
	return nil, true, nil
}

// ============================================================
// Errors
// ============================================================

var (
	ErrSnapshotOutOfDate = errors.New("snapshot out of date")
	ErrSnapshotInvalid   = errors.New("invalid snapshot")
	ErrSnapshotTooLarge  = errors.New("snapshot too large")
)

// ============================================================
// Snapshot metadata helpers
// ============================================================

func encodeSnapshotMetadata(meta SnapshotMetadata) []byte {
	// Simplified encoding
	buf := make([]byte, 20)
	binary.BigEndian.PutUint64(buf[0:8], uint64(meta.Index))
	binary.BigEndian.PutUint64(buf[8:16], uint64(meta.Term))
	// ConfState would be encoded here
	return buf
}

func decodeSnapshotMetadata(data []byte) (SnapshotMetadata, error) {
	if len(data) < 16 {
		return SnapshotMetadata{}, ErrSnapshotInvalid
	}
	
	return SnapshotMetadata{
		Index: Index(binary.BigEndian.Uint64(data[0:8])),
		Term:  Term(binary.BigEndian.Uint64(data[8:16])),
	}, nil
}

// ============================================================
// SnapshotVisitor (for state machine snapshots)
// ============================================================

type SnapshotVisitor interface {
	Visit(key, value []byte) error
}

func (r *Raft) walkSnapshot(visitor SnapshotVisitor) error {
	// This would be implemented by the state machine
	// The state machine walks its data and calls visitor.Visit()
	return nil
}

// ============================================================
// Example: Simple KV state machine snapshot
// ============================================================

type KVSnapshot struct {
	Data map[string]string
}

func (kvs *KVSnapshot) Visit(key, value []byte) error {
	kvs.Data[string(key)] = string(value)
	return nil
}

func (kvs *KVSnapshot) Encode() ([]byte, error) {
	// Encode as simple key=value\n format
	var buf []byte
	for k, v := range kvs.Data {
		buf = append(buf, k...)
		buf = append(buf, '=')
		buf = append(buf, v...)
		buf = append(buf, '\n')
	}
	return buf, nil
}

func DecodeKVSnapshot(data []byte) (*KVSnapshot, error) {
	kvs := &KVSnapshot{Data: make(map[string]string)}
	
	var key, value []byte
	readingKey := true
	
	for _, b := range data {
		if b == '=' && readingKey {
			readingKey = false
			continue
		}
		if b == '\n' {
			if len(key) > 0 {
				kvs.Data[string(key)] = string(value)
			}
			key = nil
			value = nil
			readingKey = true
			continue
		}
		
		if readingKey {
			key = append(key, b)
		} else {
			value = append(value, b)
		}
	}
	
	return kvs, nil
}

// ============================================================
// InstallSnapshot RPC handling (follower side)
// ============================================================

func (r *Raft) handleInstallSnapshot(m Message) {
	if m.Term < r.term {
		r.send(Message{Type: MsgInstallSnapshotResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: true})
		return
	}
	
	if m.Term > r.term {
		r.becomeFollower(m.Term)
	}
	
	r.resetElectionTimeout()
	r.lead = m.From
	
	if m.Snapshot != nil {
		// Validate snapshot
		if m.Snapshot.Metadata.Index <= r.raftLog.committed {
			// Already have this data
			r.send(Message{Type: MsgInstallSnapshotResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: false})
			return
		}
		
		// Apply snapshot to state machine (would call state machine here)
		err := r.raftLog.storage.ApplySnapshot(*m.Snapshot)
		if err == nil {
			r.raftLog.restore(*m.Snapshot)
		}
	}
	
	r.send(Message{Type: MsgInstallSnapshotResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: false})
}

func (r *Raft) handleInstallSnapshotResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	
	if m.Reject {
		pr.State = ProgressStateProbe
		pr.Next = pr.Match + 1
	} else {
		pr.Match = pr.PendingSnapshot
		pr.Next = pr.Match + 1
		pr.State = ProgressStateReplicate
	}
	
	r.sendAppendEntries(m.From)
}
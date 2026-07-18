// Core types for Raft consensus algorithm

package raft

import (
	"encoding/binary"
	"time"
)

// ============================================================
// Node IDs & Addresses
// ============================================================

type NodeID uint64

type Peer struct {
	ID   NodeID
	Addr string
}

// ============================================================
// Terms & Indices
// ============================================================

type Term uint64
type Index uint64

const InvalidIndex Index = 0

// ============================================================
// Log Entry
// ============================================================

type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryConfChange
	EntrySnapshot
)

type Entry struct {
	Term    Term
	Index   Index
	Type    EntryType
	Data    []byte // Command data or configuration change
}

// ============================================================
// Messages (RPC)
// ============================================================

type MessageType uint8

const (
	MsgRequestVote MessageType = iota
	MsgRequestVoteResp
	MsgAppendEntries
	MsgAppendEntriesResp
	MsgInstallSnapshot
	MsgInstallSnapshotResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgReadIndex
	MsgReadIndexResp
	MsgTransferLeader
	MsgTimeoutNow
)

type Message struct {
	Type      MessageType
	From      NodeID
	To        NodeID
	Term      Term
	Index     Index
	LogTerm   Term
	Entries   []Entry
	Commit    Index
	Snapshot  *Snapshot
	Reject    bool
	RejectHint Index
	Context   []byte // For ReadIndex
}

// ============================================================
// Snapshot
// ============================================================

type Snapshot struct {
	Data     []byte
	Metadata SnapshotMetadata
}

type SnapshotMetadata struct {
	Index   Index
	Term    Term
	ConfState ConfState
}

type ConfState struct {
	Nodes     []NodeID
	Learners  []NodeID
	AutoLeave bool // For joint consensus transitions
}

// ============================================================
// HardState (persisted to disk)
// ============================================================

type HardState struct {
	Term   Term
	Vote   NodeID
	Commit Index
}

// ============================================================
// SoftState (in-memory, not persisted)
// ============================================================

type SoftState struct {
	Lead       NodeID
	RaftState  StateType
}

type StateType uint8

const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
	StatePreCandidate // For PreVote
)

// ============================================================
// Ready (output of Raft step)
// ============================================================

type Ready struct {
	*SoftState
	HardState  *HardState
	ReadStates []ReadState
	Entries    []Entry
	Snapshot   *Snapshot
	CommittedEntries []Entry
	Messages   []Message
	MustSync   bool // Whether to fsync before applying
}

// ============================================================
// ReadIndex / LeaseRead
// ============================================================

type ReadState struct {
	Index      Index
	RequestCtx []byte
}

// ============================================================
// Configuration
// ============================================================

type Config struct {
	NodeID        NodeID
	Peers         []Peer
	Learners      []Peer
	DataDir       string
	
	// Timing (in ticks, typically 100ms per tick)
	ElectionTick   int
	HeartbeatTick  int
	
	// Limits
	MaxSizePerMsg   uint64
	MaxInflightMsgs int
	
	// Storage
	SnapshotCount uint64
	
	// Features
	EnableLeaseRead bool
	PreVote         bool
	
	// Applied callback (called after entries committed)
	Applied func(entries []Entry)
}

// Validate checks config validity
func (c *Config) Validate() error {
	if c.NodeID == 0 {
		return ErrInvalidConfig("NodeID cannot be 0")
	}
	if len(c.Peers) == 0 {
		return ErrInvalidConfig("At least one peer required")
	}
	found := false
	for _, p := range c.Peers {
		if p.ID == c.NodeID {
			found = true
			break
		}
	}
	if !found {
		return ErrInvalidConfig("NodeID not in peers list")
	}
	if c.ElectionTick <= c.HeartbeatTick {
		return ErrInvalidConfig("ElectionTick must be > HeartbeatTick")
	}
	if c.HeartbeatTick <= 0 {
		return ErrInvalidConfig("HeartbeatTick must be > 0")
	}
	if c.MaxSizePerMsg == 0 {
		c.MaxSizePerMsg = 1024 * 1024 // 1MB default
	}
	if c.MaxInflightMsgs == 0 {
		c.MaxInflightMsgs = 256
	}
	if c.SnapshotCount == 0 {
		c.SnapshotCount = 10000
	}
	return nil
}

// ============================================================
// Errors
// ============================================================

type RaftError string

func (e RaftError) Error() string { return string(e) }

const (
	ErrInvalidConfig    = RaftError("invalid config")
	ErrNotLeader        = RaftError("not leader")
	ErrStopped          = RaftError("raft stopped")
	ErrProposalDropped  = RaftError("proposal dropped")
	ErrSnapshotOutOfDate = RaftError("snapshot out of date")
	ErrUnavailable      = RaftError("unavailable")
)

// ============================================================
// Persister interface (for WAL + snapshots)
// ============================================================

type Persister interface {
	// SaveHardState saves the hard state (term, vote, commit)
	SaveHardState(st HardState) error
	
	// LoadHardState loads the hard state
	LoadHardState() (HardState, error)
	
	// SaveEntries saves log entries (appends)
	SaveEntries(entries []Entry) error
	
	// LoadEntries loads log entries in range [lo, hi)
	LoadEntries(lo, hi Index, maxSize uint64) ([]Entry, error)
	
	// LastIndex returns the last log index
	LastIndex() (Index, error)
	
	// FirstIndex returns the first log index
	FirstIndex() (Index, error)
	
	// Term returns the term of entry at index
	Term(index Index) (Term, error)
	
	// SaveSnapshot saves a snapshot
	SaveSnapshot(snap Snapshot) error
	
	// LoadSnapshot loads the latest snapshot
	LoadSnapshot() (Snapshot, error)
	
	// Close closes the persister
	Close() error
}

// ============================================================
// Transport interface (for network)
// ============================================================

type Transport interface {
	// Send sends a message to a peer
	Send(msg Message) error
	
	// SendSnapshot sends a snapshot (streaming)
	SendSnapshot(to NodeID, snap Snapshot) error
	
	// Close closes the transport
	Close() error
}

// ============================================================
// Storage interface (combines Persister + in-memory cache)
// ============================================================

type Storage interface {
	// InitialState returns the HardState and ConfState
	InitialState() (HardState, ConfState, error)
	
	// Entries returns log entries in [lo, hi)
	Entries(lo, hi Index, maxSize uint64) ([]Entry, error)
	
	// Term returns term of entry at index
	Term(i Index) (Term, error)
	
	// LastIndex returns last log index
	LastIndex() (Index, error)
	
	// FirstIndex returns first log index
	FirstIndex() (Index, error)
	
	// Snapshot returns the latest snapshot
	Snapshot() (Snapshot, error)
	
	// Compact compacts log before index
	Compact(i Index) error
	
	// Append appends entries to log
	Append(entries []Entry) error
	
	// CreateSnapshot creates a snapshot at index
	CreateSnapshot(i Index, cs ConfState, data []byte) (Snapshot, error)
	
	// ApplySnapshot applies a snapshot (called on follower)
	ApplySnapshot(snap Snapshot) error
	
	// Close closes storage
	Close() error
}
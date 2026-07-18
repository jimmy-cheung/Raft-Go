// Main Raft implementation

package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ============================================================
// Raft struct
// ============================================================

type Raft struct {
	config *Config
	
	// State
	mu           sync.RWMutex
	term         Term
	vote         NodeID
	state        StateType
	lead         NodeID
	leadTransferee NodeID
	
	// Log
	storage   Storage
	raftLog   *RaftLog
	
	// Election
	electionElapsed int
	heartbeatElapsed int
	randomizedElectionTimeout int
	
	// Peers
	prs map[NodeID]*Progress
	
	// Channels
	proposeC    chan []byte
	proposeRespC chan ProposeResp
	commitC     chan []Entry
	readIndexC  chan ReadIndexReq
	
	// Control
	stopC    chan struct{}
	stopped  int32
	ticker   *time.Ticker
	
	// Callbacks
	applied func(entries []Entry)
	
	// ReadIndex
	readStates []ReadState
}

// ProposeResp is returned for a proposal
type ProposeResp struct {
	Index Index
	Term  Term
	IsLeader bool
	Err   error
}

// ReadIndexReq for linearizable reads
type ReadIndexReq struct {
	Ctx []byte
	RespC chan ReadIndexResp
}

type ReadIndexResp struct {
	Index Index
	Err   error
}

// ============================================================
// Progress (per-peer replication state)
// ============================================================

type ProgressState uint8

const (
	ProgressStateProbe ProgressState = iota
	ProgressStateReplicate
	ProgressStateSnapshot
)

type Progress struct {
	Match  Index
	Next   Index
	State  ProgressState
	Paused bool
	PendingSnapshot Index
	Inflights *Inflights
}

// Inflights tracks in-flight messages for flow control
type Inflights struct {
	start int
	count int
	buffer []Index
}

func NewInflights(size int) *Inflights {
	return &Inflights{buffer: make([]Index, size)}
}

func (in *Inflights) Add(inflight Index) {
	if in.count < len(in.buffer) {
		in.buffer[(in.start+in.count)%len(in.buffer)] = inflight
		in.count++
	}
}

func (in *Inflights) FreeTo(index Index) {
	if in.count == 0 {
		return
	}
	for in.count > 0 && in.buffer[in.start] <= index {
		in.start = (in.start + 1) % len(in.buffer)
		in.count--
	}
}

func (in *Inflights) Full() bool {
	return in.count >= len(in.buffer)
}

func (in *Inflights) Reset() {
	in.start = 0
	in.count = 0
}

// ============================================================
// NewRaft creates a new Raft node
// ============================================================

func NewRaft(config *Config, storage Storage, transport Transport) (*Raft, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	
	hs, cs, err := storage.InitialState()
	if err != nil {
		return nil, err
	}
	
	r := &Raft{
		config:       config,
		storage:      storage,
		term:         hs.Term,
		vote:         hs.Vote,
		state:        StateFollower,
		lead:         None,
		commitC:      make(chan []Entry, 16),
		proposeC:     make(chan []byte, 16),
		proposeRespC: make(chan ProposeResp, 16),
		readIndexC:   make(chan ReadIndexReq, 16),
		stopC:        make(chan struct{}),
		ticker:       time.NewTicker(100 * time.Millisecond),
		applied:      config.Applied,
		prs:          make(map[NodeID]*Progress),
	}
	
	// Initialize peer progress
	for _, p := range config.Peers {
		r.prs[p.ID] = &Progress{
			Next:      r.raftLog.lastIndex() + 1,
			Inflights: NewInflights(config.MaxInflightMsgs),
		}
	}
	for _, p := range config.Learners {
		r.prs[p.ID] = &Progress{
			Next:      r.raftLog.lastIndex() + 1,
			Inflights: NewInflights(config.MaxInflightMsgs),
		}
	}
	
	// Initialize raft log
	r.raftLog = NewRaftLog(storage, r)
	
	// Load snapshot if exists
	snap, err := storage.Snapshot()
	if err == nil && !IsEmptySnap(snap) {
		r.raftLog.restore(snap)
	}
	
	// Set initial commit index
	r.raftLog.committed = hs.Commit
	
	// Start main loop
	go r.run()
	
	return r, nil
}

// ============================================================
// Public API
// ============================================================

// Propose proposes a command to the cluster
func (r *Raft) Propose(data []byte) (Index, Term, bool, error) {
	if atomic.LoadInt32(&r.stopped) == 1 {
		return 0, 0, false, ErrStopped
	}
	
	respC := make(chan ProposeResp, 1)
	select {
	case r.proposeC <- data:
	case <-r.stopC:
		return 0, 0, false, ErrStopped
	}
	
	// Wait for response
	select {
	case resp := <-respC:
		return resp.Index, resp.Term, resp.IsLeader, resp.Err
	case <-r.stopC:
		return 0, 0, false, ErrStopped
	}
}

// CommitCh returns a channel that receives committed entries
func (r *Raft) CommitCh() <-chan []Entry {
	return r.commitC
}

// ReadIndex performs a linearizable read via Read Index protocol
func (r *Raft) ReadIndex(ctx []byte) (Index, error) {
	respC := make(chan ReadIndexResp, 1)
	select {
	case r.readIndexC <- ReadIndexReq{Ctx: ctx, RespC: respC}:
	case <-r.stopC:
		return 0, ErrStopped
	}
	
	select {
	case resp := <-respC:
		return resp.Index, resp.Err
	case <-r.stopC:
		return 0, ErrStopped
	}
}

// Status returns current status
func (r *Raft) Status() Status {
	r.mu.RLock()
	defer r.mu.RUnlock()
	
	return Status{
		Term:   r.term,
		State:  r.state,
		Lead:   r.lead,
		Commit: r.raftLog.committed,
		Applied: r.raftLog.applied,
	}
}

type Status struct {
	Term     Term
	State    StateType
	Lead     NodeID
	Commit   Index
	Applied  Index
}

// Stop stops the Raft node
func (r *Raft) Stop() {
	atomic.StoreInt32(&r.stopped, 1)
	close(r.stopC)
	r.ticker.Stop()
}

// ============================================================
// Main run loop
// ============================================================

func (r *Raft) run() {
	for {
		select {
		case <-r.ticker.C:
			r.tick()
		case data := <-r.proposeC:
			r.handlePropose(data)
		case req := <-r.readIndexC:
			r.handleReadIndex(req)
		case <-r.stopC:
			return
		}
	}
}

func (r *Raft) tick() {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	switch r.state {
	case StateLeader:
		r.heartbeatElapsed++
		if r.heartbeatElapsed >= r.config.HeartbeatTick {
			r.heartbeatElapsed = 0
			r.bcastAppend()
		}
	case StateCandidate, StatePreCandidate:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
			r.campaign(r.state == StatePreCandidate)
		}
	case StateFollower:
		r.electionElapsed++
		if r.electionElapsed >= r.randomizedElectionTimeout {
			r.electionElapsed = 0
			r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
			r.campaign(r.config.PreVote)
		}
	}
}

// ============================================================
// Proposal handling
// ============================================================

func (r *Raft) handlePropose(data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	if r.state != StateLeader {
		r.proposeRespC <- ProposeResp{IsLeader: false, Err: ErrNotLeader}
		return
	}
	
	// Check if we can accept more proposals
	lastIdx := r.raftLog.lastIndex()
	if lastIdx - r.raftLog.committed > 1000 { // Arbitrary limit
		r.proposeRespC <- ProposeResp{IsLeader: true, Err: ErrProposalDropped}
		return
	}
	
	// Append to local log
	entry := Entry{
		Term:  r.term,
		Index: lastIdx + 1,
		Type:  EntryNormal,
		Data:  data,
	}
	
	r.raftLog.append([]Entry{entry})
	r.prs[r.config.NodeID].Match = entry.Index
	r.prs[r.config.NodeID].Next = entry.Index + 1
	
	// Replicate to followers
	r.bcastAppend()
	
	// Response will come when committed
	// For simplicity, we'll send response when entry is committed
	// In practice, use a wait group or channel per proposal
	r.proposeRespC <- ProposeResp{Index: entry.Index, Term: r.term, IsLeader: true}
}

// ============================================================
// Read Index handling
// ============================================================

func (r *Raft) handleReadIndex(req ReadIndexReq) {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	if r.state != StateLeader {
		req.RespC <- ReadIndexResp{Err: ErrNotLeader}
		return
	}
	
	// Ensure leadership is still valid by checking with quorum
	// For now, just return current commit index
	// Full implementation: send heartbeat to quorum, wait for responses
	r.readStates = append(r.readStates, ReadState{
		Index:      r.raftLog.committed,
		RequestCtx: req.Ctx,
	})
	
	req.RespC <- ReadIndexResp{Index: r.raftLog.committed}
}

// ============================================================
// Leader election
// ============================================================

func (r *Raft) campaign(preVote bool) {
	r.state = StateCandidate
	if preVote {
		r.state = StatePreCandidate
	}
	r.term++
	r.vote = r.config.NodeID
	r.lead = None
	
	r.persistHardState()
	
	// Request votes
	votes := 1 // Vote for self
	
	for id := range r.prs {
		if id == r.config.NodeID {
			continue
		}
		go r.sendRequestVote(id, preVote)
	}
	
	// In real implementation, wait for responses
	// For now, simplified: become leader if we have quorum
	// This is a placeholder - real impl uses vote responses
	
	// Election timeout
	r.electionElapsed = 0
	r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
}

// sendRequestVote sends RequestVote RPC
func (r *Raft) sendRequestVote(to NodeID, preVote bool) {
	lastIdx := r.raftLog.lastIndex()
	lastTerm, _ := r.raftLog.term(lastIdx)
	
	msg := Message{
		Type:     MsgRequestVote,
		From:     r.config.NodeID,
		To:       to,
		Term:     r.term,
		Index:    lastIdx,
		LogTerm:  lastTerm,
		Reject:   preVote,
	}
	
	r.send(msg)
}

// handleRequestVote handles incoming RequestVote
func (r *Raft) handleRequestVote(m Message) {
	granted := false
	
	if m.Term > r.term || (m.Term == r.term && (r.vote == None || r.vote == m.From)) {
		// Check log up-to-date
		lastIdx := r.raftLog.lastIndex()
		lastTerm, _ := r.raftLog.term(lastIdx)
		
		if m.LogTerm > lastTerm || (m.LogTerm == lastTerm && m.Index >= lastIdx) {
			granted = true
			if !m.Reject { // Not PreVote
				r.vote = m.From
				r.electionElapsed = 0
				r.persistHardState()
			}
		}
	}
	
	resp := Message{
		Type:   MsgRequestVoteResp,
		From:   r.config.NodeID,
		To:     m.From,
		Term:   r.term,
		Reject: !granted,
	}
	r.send(resp)
}

// ============================================================
// Log replication
// ============================================================

func (r *Raft) bcastAppend() {
	for id := range r.prs {
		if id == r.config.NodeID {
			continue
		}
		r.sendAppend(id)
	}
}

func (r *Raft) sendAppend(to NodeID) {
	pr := r.prs[to]
	if pr == nil {
		return
	}
	
	if pr.State == ProgressStateSnapshot {
		// Sending snapshot
		snap, _ := r.storage.Snapshot()
		if !IsEmptySnap(snap) {
			msg := Message{
				Type:     MsgInstallSnapshot,
				From:     r.config.NodeID,
				To:       to,
				Term:     r.term,
				Snapshot: &snap,
			}
			r.send(msg)
		}
		return
	}
	
	// Get entries to send
	entries := r.raftLog.slice(pr.Next, r.config.MaxSizePerMsg)
	
	msg := Message{
		Type:      MsgAppendEntries,
		From:      r.config.NodeID,
		To:        to,
		Term:      r.term,
		Index:     pr.Next - 1,
		LogTerm:   0, // Will be filled
		Entries:   entries,
		Commit:    r.raftLog.committed,
	}
	
	if msg.Index > 0 {
		msg.LogTerm, _ = r.raftLog.term(msg.Index)
	}
	
	r.send(msg)
	
	if len(entries) > 0 {
		pr.Inflights.Add(entries[len(entries)-1].Index)
	}
}

func (r *Raft) handleAppendEntries(m Message) {
	// Step 1: Reply false if term < currentTerm
	if m.Term < r.term {
		r.send(Message{Type: MsgAppendEntriesResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: true})
		return
	}
	
	// Step 2: Update term if needed
	if m.Term > r.term {
		r.becomeFollower(m.Term)
	}
	
	// Step 3: Check log consistency
	if m.Index > 0 {
		term, err := r.raftLog.term(m.Index)
		if err != nil || term != m.LogTerm {
			// Log doesn't match
			r.send(Message{
				Type:       MsgAppendEntriesResp,
				From:       r.config.NodeID,
				To:         m.From,
				Term:       r.term,
				Reject:     true,
				RejectHint: r.raftLog.lastIndex(),
			})
			return
		}
	}
	
	// Step 4: Append new entries
	if len(m.Entries) > 0 {
		r.raftLog.append(m.Entries)
	}
	
	// Step 5: Update commit index
	if m.Commit > r.raftLog.committed {
		r.raftLog.committed = min(m.Commit, r.raftLog.lastIndex())
		r.maybeCommit()
	}
	
	// Send success response
	r.send(Message{
		Type:   MsgAppendEntriesResp,
		From:   r.config.NodeID,
		To:     m.From,
		Term:   r.term,
		Reject: false,
		Index:  r.raftLog.lastIndex(),
	})
}

func (r *Raft) handleAppendEntriesResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	
	if m.Reject {
		// Reject: decrement next and retry
		if m.RejectHint > 0 {
			pr.Next = min(pr.Next, m.RejectHint+1)
		} else {
			pr.Next--
		}
		if pr.Next < 1 {
			pr.Next = 1
		}
		pr.State = ProgressStateProbe
		pr.Inflights.Reset()
	} else {
		// Success
		pr.Match = max(pr.Match, m.Index)
		pr.Next = m.Index + 1
		pr.Inflights.FreeTo(m.Index)
		pr.State = ProgressStateReplicate
	}
	
	r.maybeCommit()
	r.sendAppend(m.From)
}

func (r *Raft) maybeCommit() {
	// Find the highest index committed by quorum
	matchIndices := make([]Index, 0, len(r.prs))
	for _, pr := range r.prs {
		matchIndices = append(matchIndices, pr.Match)
	}
	sort.Slice(matchIndices, func(i, j int) bool { return matchIndices[i] > matchIndices[j] })
	
	quorum := (len(r.prs) / 2) + 1
	if len(matchIndices) >= quorum {
		newCommit := matchIndices[quorum-1]
		if newCommit > r.raftLog.committed {
			// Check term match (leader completeness)
			term, _ := r.raftLog.term(newCommit)
			if term == r.term {
				r.raftLog.committed = newCommit
				r.advanceApplied()
			}
		}
	}
}

func (r *Raft) advanceApplied() {
	for r.raftLog.applied < r.raftLog.committed {
		r.raftLog.applied++
		entries := r.raftLog.slice(r.raftLog.applied, r.raftLog.applied+1)
		if len(entries) > 0 {
			r.commitC <- entries
			if r.applied != nil {
				r.applied(entries)
			}
		}
	}
}

// ============================================================
// State transitions
// ============================================================

func (r *Raft) becomeFollower(term Term) {
	r.state = StateFollower
	r.term = term
	r.vote = None
	r.lead = None
	r.electionElapsed = 0
	r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
	r.persistHardState()
}

func (r *Raft) becomeLeader() {
	r.state = StateLeader
	r.lead = r.config.NodeID
	
	// Initialize progress for all peers
	lastIdx := r.raftLog.lastIndex()
	for id := range r.prs {
		r.prs[id] = &Progress{
			Match:     0,
			Next:      lastIdx + 1,
			Inflights: NewInflights(r.config.MaxInflightMsgs),
		}
	}
	r.prs[r.config.NodeID].Match = lastIdx
	r.prs[r.config.NodeID].Next = lastIdx + 1
	
	// Send initial empty AppendEntries (heartbeat)
	r.bcastAppend()
	r.heartbeatElapsed = 0
}

func (r *Raft) becomePreCandidate() {
	r.state = StatePreCandidate
	r.term++
	r.vote = r.config.NodeID
	r.lead = None
	r.electionElapsed = 0
	r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
	r.persistHardState()
}

// ============================================================
// Persistence
// ============================================================

func (r *Raft) persistHardState() {
	hs := HardState{
		Term:   r.term,
		Vote:   r.vote,
		Commit: r.raftLog.committed,
	}
	r.storage.SaveHardState(hs)
}

// ============================================================
// Network
// ============================================================

func (r *Raft) send(msg Message) {
	// In real implementation, use transport
	// For now, we'll process locally for single-node testing
	if msg.To == r.config.NodeID {
		r.step(msg)
	}
}

func (r *Raft) Step(msg Message) error {
	if atomic.LoadInt32(&r.stopped) == 1 {
		return ErrStopped
	}
	
	r.mu.Lock()
	defer r.mu.Unlock()
	
	r.step(msg)
	return nil
}

func (r *Raft) step(msg Message) {
	// Handle term changes
	if msg.Term > r.term {
		r.becomeFollower(msg.Term)
	}
	
	switch msg.Type {
	case MsgRequestVote:
		r.handleRequestVote(msg)
	case MsgRequestVoteResp:
		r.handleRequestVoteResp(msg)
	case MsgAppendEntries:
		r.handleAppendEntries(msg)
	case MsgAppendEntriesResp:
		r.handleAppendEntriesResp(msg)
	case MsgInstallSnapshot:
		r.handleInstallSnapshot(msg)
	case MsgInstallSnapshotResp:
		r.handleInstallSnapshotResp(msg)
	case MsgHeartbeat:
		r.handleHeartbeat(msg)
	case MsgReadIndex:
		r.handleReadIndexReq(msg)
	}
}

func (r *Raft) handleRequestVoteResp(m Message) {
	if r.state != StateCandidate && r.state != StatePreCandidate {
		return
	}
	if m.Reject {
		return
	}
	// Count votes - simplified
}

func (r *Raft) handleHeartbeat(m Message) {
	if m.Term >= r.term {
		r.becomeFollower(m.Term)
		r.lead = m.From
		r.electionElapsed = 0
	}
}

func (r *Raft) handleReadIndexReq(m Message) {
	if r.state != StateLeader {
		r.send(Message{Type: MsgReadIndexResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: true})
		return
	}
	// Send current commit index
	r.send(Message{
		Type:      MsgReadIndexResp,
		From:      r.config.NodeID,
		To:        m.From,
		Term:      r.term,
		Index:     r.raftLog.committed,
		Context:   m.Context,
	})
}

func (r *Raft) handleInstallSnapshot(m Message) {
	if m.Term < r.term {
		r.send(Message{Type: MsgInstallSnapshotResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: true})
		return
	}
	
	if m.Term > r.term {
		r.becomeFollower(m.Term)
	}
	
	r.lead = m.From
	r.electionElapsed = 0
	
	if m.Snapshot != nil {
		r.raftLog.restore(*m.Snapshot)
		r.storage.ApplySnapshot(*m.Snapshot)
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
	} else {
		pr.Match = pr.PendingSnapshot
		pr.Next = pr.Match + 1
		pr.State = ProgressStateReplicate
	}
}

// ============================================================
// Ready (for external consumption)
// ============================================================

func (r *Raft) HasReady() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	
	return len(r.readStates) > 0 || 
		   len(r.raftLog.unstableEntries) > 0 ||
		   r.raftLog.hasSnapshot()
}

func (r *Raft) Ready() Ready {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	rd := Ready{
		Entries:          r.raftLog.unstableEntries,
		CommittedEntries: r.raftLog.committedEntries,
		Messages:         r.raftLog.messages,
		ReadStates:       r.readStates,
	}
	
	r.raftLog.unstableEntries = nil
	r.raftLog.committedEntries = nil
	r.raftLog.messages = nil
	r.readStates = nil
	
	if r.raftLog.snapshot != nil {
		rd.Snapshot = r.raftLog.snapshot
		r.raftLog.snapshot = nil
	}
	
	return rd
}

func (r *Raft) Advance(rd Ready) {
	// Called after Ready is processed
}

// ============================================================
// Helper
// ============================================================

const None = NodeID(0)

func min(a, b Index) Index {
	if a < b { return a }
	return b
}

func max(a, b Index) Index {
	if a > b { return a }
	return b
}

func IsEmptySnap(s Snapshot) bool {
	return len(s.Data) == 0 && s.Metadata.Index == 0
}
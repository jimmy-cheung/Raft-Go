// Membership changes (Joint Consensus)

package raft

import (
	"errors"
	"fmt"
)

// ============================================================
// Membership Change Types
// ============================================================

type ConfChangeType uint8

const (
	ConfChangeAddNode ConfChangeType = iota
	ConfChangeRemoveNode
	ConfChangeUpdateNode
	ConfChangeAddLearner
)

type ConfChange struct {
	Type   ConfChangeType
	NodeID NodeID
	Context []byte // Opaque data for application
}

// ConfState represents the cluster configuration
type ConfState struct {
	Nodes    []NodeID
	Learners []NodeID
	// For joint consensus transition
	AutoLeave bool
}

// ============================================================
// Joint Consensus Implementation
// ============================================================

type jointConfig struct {
	incoming []NodeID
	outgoing []NodeID
}

func (r *Raft) applyConfChange(cc ConfChange) error {
	switch cc.Type {
	case ConfChangeAddNode:
		return r.addNode(cc.NodeID)
	case ConfChangeRemoveNode:
		return r.removeNode(cc.NodeID)
	case ConfChangeUpdateNode:
		return r.updateNode(cc.NodeID)
	case ConfChangeAddLearner:
		return r.addLearner(cc.NodeID)
	}
	return errors.New("unknown conf change type")
}

func (r *Raft) addNode(id NodeID) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	
	// Check if already exists
	for _, p := range r.config.Peers {
		if p.ID == id {
			return errors.New("node already exists")
		}
	}
	
	// Add to joint config
	r.config.Peers = append(r.config.Peers, Peer{ID: id, Addr: ""})
	r.prs[id] = &Progress{Next: r.raftLog.lastIndex() + 1, State: ProgressStateReplicate, Inflights: NewInflights(r.config.MaxInflightMsgs)}
	
	// Send joint config change entry
	return r.proposeConfChange()
}

func (r *Raft) removeNode(id NodeID) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	
	// Cannot remove self
	if id == r.config.NodeID {
		return errors.New("cannot remove self")
	}
	
	// Check if exists
	found := false
	for i, p := range r.config.Peers {
		if p.ID == id {
			found = true
			r.config.Peers = append(r.config.Peers[:i], r.config.Peers[i+1:]...)
			break
		}
	}
	if !found {
		return errors.New("node not found")
	}
	
	delete(r.prs, id)
	
	return r.proposeConfChange()
}

func (r *Raft) updateNode(id NodeID) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	// Update node info (address, etc.)
	return r.proposeConfChange()
}

func (r *Raft) addLearner(id NodeID) error {
	if r.state != StateLeader {
		return ErrNotLeader
	}
	
	// Add as learner (non-voting)
	r.config.Learners = append(r.config.Learners, Peer{ID: id, Addr: ""})
	r.prs[id] = &Progress{Next: r.raftLog.lastIndex() + 1, State: ProgressStateReplicate, Inflights: NewInflights(r.config.MaxInflightMsgs)}
	
	return r.proposeConfChange()
}

func (r *Raft) proposeConfChange() error {
	// Create configuration change entry
	cc := ConfChange{
		Type:    ConfChangeAddNode, // Will be filled by caller
		NodeID:  0,
		Context: nil,
	}
	
	// In practice, we'd encode the conf change in the entry data
	// and apply it during log replication
	return nil
}

// ============================================================
// Joint Consensus State Machine
// ============================================================

type ConfigStage uint8

const (
	StageStable ConfigStage = iota
	StageJoint
)

type JointConsensus struct {
	Stage ConfigStage
	Old   []NodeID
	New   []NodeID
}

func (jc *JointConsensus) IsJoint() bool {
	return jc.Stage == StageJoint
}

func (jc *JointConsensus) Quorum() int {
	if jc.IsJoint() {
		// Need majority from both old and new
		return max(len(jc.Old)/2+1, len(jc.New)/2+1)
	}
	return len(jc.Old)/2 + 1
}

func (jc *JointConsensus) Contains(id NodeID) bool {
	for _, n := range jc.Old {
		if n == id {
			return true
		}
	}
	for _, n := range jc.New {
		if n == id {
			return true
		}
	}
	return false
}

func (jc *JointConsensus) Majority(count int) bool {
	if jc.IsJoint() {
		oldCount := 0
		newCount := 0
		// Simplified - real impl tracks votes per config
		return count >= jc.Quorum()
	}
	return count >= len(jc.Old)/2+1
}

// ============================================================
// Membership Change RPC
// ============================================================

type ConfChangeReq struct {
	Changes []ConfChange
	Context []byte
}

type ConfChangeResp struct {
	Success bool
	Error   string
}

// ============================================================
// Handling ConfChange entries
// ============================================================

func (r *Raft) handleConfChangeEntry(entry Entry) {
	var cc ConfChange
	// Decode cc from entry.Data
	// Apply to local state
	r.applyConfChange(cc)
}

func (r *Raft) applyConfChangeLocal(cc ConfChange) {
	switch cc.Type {
	case ConfChangeAddNode:
		r.addNodeLocal(cc.NodeID)
	case ConfChangeRemoveNode:
		r.removeNodeLocal(cc.NodeID)
	case ConfChangeAddLearner:
		r.addLearnerLocal(cc.NodeID)
	}
}

func (r *Raft) addNodeLocal(id NodeID) {
	if r.prs[id] == nil {
		r.prs[id] = &Progress{Next: r.raftLog.lastIndex() + 1, State: ProgressStateReplicate, Inflights: NewInflights(r.config.MaxInflightMsgs)}
	}
}

func (r *Raft) removeNodeLocal(id NodeID) {
	delete(r.prs, id)
}

func (r *Raft) addLearnerLocal(id NodeID) {
	r.addNodeLocal(id)
}

// ============================================================
// Single-node config change (simple case)
// ============================================================

func (r *Raft) PromoteLearner(id NodeID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	if r.state != StateLeader {
		return ErrNotLeader
	}
	
	// Find in learners
	for i, p := range r.config.Learners {
		if p.ID == id {
			// Move to peers
			r.config.Peers = append(r.config.Peers, p)
			r.config.Learners = append(r.config.Learners[:i], r.config.Learners[i+1:]...)
			return nil
		}
	}
	return errors.New("learner not found")
}

func (r *Raft) DemoteToLearner(id NodeID) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	if r.state != StateLeader {
		return ErrNotLeader
	}
	
	if id == r.config.NodeID {
		return errors.New("cannot demote self")
	}
	
	// Find in peers
	for i, p := range r.config.Peers {
		if p.ID == id {
			r.config.Learners = append(r.config.Learners, p)
			r.config.Peers = append(r.config.Peers[:i], r.config.Peers[i+1:]...)
			return nil
		}
	}
	return errors.New("peer not found")
}

// ============================================================
// Configuration encoding/decoding
// ============================================================

func encodeConfChange(cc ConfChange) []byte {
	// type(1) + node_id(8) + context_len(4) + context
	buf := make([]byte, 13+len(cc.Context))
	buf[0] = byte(cc.Type)
	binary.BigEndian.PutUint64(buf[1:9], uint64(cc.NodeID))
	binary.BigEndian.PutUint32(buf[9:13], uint32(len(cc.Context)))
	copy(buf[13:], cc.Context)
	return buf
}

func decodeConfChange(data []byte) (ConfChange, error) {
	if len(data) < 13 {
		return ConfChange{}, fmt.Errorf("conf change data too short")
	}
	
	cc := ConfChange{
		Type:    ConfChangeType(data[0]),
		NodeID:  NodeID(binary.BigEndian.Uint64(data[1:9])),
		Context: data[13:],
	}
	return cc, nil
}

func encodeConfState(cs ConfState) []byte {
	// nodes_len(4) + nodes + learners_len(4) + learners
	buf := make([]byte, 0, 8+len(cs.Nodes)*8+len(cs.Learners)*8)
	
	nodesBuf := make([]byte, 4+len(cs.Nodes)*8)
	binary.BigEndian.PutUint32(nodesBuf[0:4], uint32(len(cs.Nodes)))
	for i, n := range cs.Nodes {
		binary.BigEndian.PutUint64(nodesBuf[4+i*8:4+(i+1)*8], uint64(n))
	}
	buf = append(buf, nodesBuf...)
	
	learnersBuf := make([]byte, 4+len(cs.Learners)*8)
	binary.BigEndian.PutUint32(learnersBuf[0:4], uint32(len(cs.Learners)))
	for i, n := range cs.Learners {
		binary.BigEndian.PutUint64(learnersBuf[4+i*8:4+(i+1)*8], uint64(n))
	}
	buf = append(buf, learnersBuf...)
	
	return buf
}

func decodeConfState(data []byte) (ConfState, error) {
	if len(data) < 8 {
		return ConfState{}, fmt.Errorf("conf state data too short")
	}
	
	offset := 0
	nodesLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	
	if len(data) < offset+nodesLen*8 {
		return ConfState{}, fmt.Errorf("truncated nodes array")
	}
	
	nodes := make([]NodeID, nodesLen)
	for i := 0; i < nodesLen; i++ {
		nodes[i] = NodeID(binary.BigEndian.Uint64(data[offset : offset+8]))
		offset += 8
	}
	
	if len(data) < offset+4 {
		return ConfState{}, fmt.Errorf("truncated learners length")
	}
	
	learnersLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	
	if len(data) < offset+learnersLen*8 {
		return ConfState{}, fmt.Errorf("truncated learners array")
	}
	
	learners := make([]NodeID, learnersLen)
	for i := 0; i < learnersLen; i++ {
		learners[i] = NodeID(binary.BigEndian.Uint64(data[offset : offset+8]))
		offset += 8
	}
	
	return ConfState{Nodes: nodes, Learners: learners}, nil
}
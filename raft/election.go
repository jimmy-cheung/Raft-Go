// Leader election implementation

package raft

import (
	"math/rand"
	"time"
)

// ============================================================
// Election timing
// ============================================================

func (r *Raft) resetElectionTimeout() {
	r.electionElapsed = 0
	r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
}

func (r *Raft) tickElection() {
	r.electionElapsed++
	
	if r.electionElapsed >= r.randomizedElectionTimeout {
		r.electionElapsed = 0
		r.randomizedElectionTimeout = r.config.ElectionTick + rand.Intn(r.config.ElectionTick)
		
		if r.config.PreVote {
			r.campaign(true) // PreVote
		} else {
			r.campaign(false) // Normal election
		}
	}
}

// ============================================================
// Campaign (start election)
// ============================================================

func (r *Raft) campaign(preVote bool) {
	if preVote {
		r.state = StatePreCandidate
	} else {
		r.state = StateCandidate
	}
	
	r.term++
	r.vote = r.config.NodeID
	r.lead = None
	
	r.persistHardState()
	
	// Request votes from all peers
	for id := range r.prs {
		if id == r.config.NodeID {
			continue
		}
		go r.sendRequestVote(id, preVote)
	}
	
	// Reset election timer
	r.resetElectionTimeout()
}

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
		Reject:   preVote, // PreVote uses Reject field
	}
	
	r.send(msg)
}

// ============================================================
// Handle RequestVote
// ============================================================

func (r *Raft) handleRequestVote(m Message) {
	granted := false
	
	// Check term
	if m.Term < r.term {
		granted = false
	} else if m.Term > r.term {
		// Newer term - become follower
		r.becomeFollower(m.Term)
		granted = r.canVote(m)
	} else {
		// Same term
		granted = r.canVote(m)
	}
	
	// Send response
	resp := Message{
		Type:   MsgRequestVoteResp,
		From:   r.config.NodeID,
		To:     m.From,
		Term:   r.term,
		Reject: !granted,
	}
	
	if granted && !m.Reject { // Not PreVote
		r.vote = m.From
		r.resetElectionTimeout()
		r.persistHardState()
	}
	
	r.send(resp)
}

func (r *Raft) canVote(m Message) bool {
	// Check if we already voted for someone else
	if r.vote != None && r.vote != m.From {
		return false
	}
	
	// Check log up-to-date
	lastIdx := r.raftLog.lastIndex()
	lastTerm, _ := r.raftLog.term(lastIdx)
	
	if m.LogTerm < lastTerm {
		return false
	}
	if m.LogTerm == lastTerm && m.Index < lastIdx {
		return false
	}
	
	return true
}

// ============================================================
// Handle RequestVote Response
// ============================================================

func (r *Raft) handleRequestVoteResp(m Message) {
	if r.state != StateCandidate && r.state != StatePreCandidate {
		return
	}
	
	if m.Term > r.term {
		r.becomeFollower(m.Term)
		return
	}
	
	if m.Reject {
		return
	}
	
	// Count votes - in real impl, track vote count
	// For simplicity, we'll just check if we have majority
	// A real implementation would maintain a vote counter
	
	// Check if we should become leader
	// (In practice, wait for majority responses)
	votes := 1 // Self vote
	// ... count votes from responses
	
	majority := len(r.prs)/2 + 1
	if votes >= majority {
		if r.state == StatePreCandidate {
			// PreVote successful - now do real election
			r.state = StateCandidate
			r.term++
			r.vote = r.config.NodeID
			r.persistHardState()
			
			// Send real RequestVote
			for id := range r.prs {
				if id != r.config.NodeID {
					go r.sendRequestVote(id, false)
				}
			}
			r.resetElectionTimeout()
		} else {
			r.becomeLeader()
		}
	}
}

// ============================================================
// PreVote optimization (prevents disruption from partitioned nodes)
// ============================================================

func (r *Raft) startPreVote() {
	r.campaign(true)
}

// ============================================================
// CheckQuorum - leader checks if it still has quorum
// ============================================================

func (r *Raft) checkQuorum() {
	if r.state != StateLeader {
		return
	}
	
	// Count active peers (those who responded recently)
	active := 1 // Self
	for id, pr := range r.prs {
		if id != r.config.NodeID && pr.RecentActive {
			active++
		}
	}
	
	majority := len(r.prs)/2 + 1
	if active < majority {
		// Lost quorum - step down
		r.becomeFollower(r.term)
	}
}

// ============================================================
// Election timeout constants
// ============================================================

const (
	// Default election timeout range (ticks)
	defaultElectionTickMin = 10
	defaultElectionTickMax = 20
	
	// Heartbeat interval (ticks)
	defaultHeartbeatTick = 1
)

// ============================================================
// Helper
// ============================================================

func min(a, b int) int {
	if a < b { return a }
	return b
}

func max(a, b int) int {
	if a > b { return a }
	return b
}
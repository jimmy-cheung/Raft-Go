// Log replication implementation

package raft

// ============================================================
// Send AppendEntries to followers
// ============================================================

func (r *Raft) sendAppendEntries(to NodeID) {
	pr := r.prs[to]
	if pr == nil {
		return
	}
	
	if pr.State == ProgressStateSnapshot {
		// Sending snapshot
		r.sendSnapshot(to)
		return
	}
	
	// Normal log replication
	prevIdx := pr.Next - 1
	prevTerm, _ := r.raftLog.term(prevIdx)
	
	entries := r.raftLog.slice(pr.Next, r.raftLog.lastIndex()+1, r.config.MaxSizePerMsg)
	
	msg := Message{
		Type:      MsgAppendEntries,
		From:      r.config.NodeID,
		To:        to,
		Term:      r.term,
		Index:     prevIdx,
		LogTerm:   prevTerm,
		Entries:   entries,
		Commit:    r.raftLog.committed,
	}
	
	if len(entries) > 0 {
		r.send(msg)
		pr.Inflights.Add(entries[len(entries)-1].Index)
	} else {
		// Empty - heartbeat
		r.send(msg)
	}
}

func (r *Raft) sendSnapshot(to NodeID) {
	snap, err := r.raftLog.storage.Snapshot()
	if err != nil {
		return
	}
	
	r.send(Message{
		Type:      MsgInstallSnapshot,
		From:      r.config.NodeID,
		To:        to,
		Term:      r.term,
		Snapshot:  &snap,
	})
}

// ============================================================
// Handle AppendEntries request
// ============================================================

func (r *Raft) handleAppendEntries(m Message) {
	// Rule 1: Reply false if term < currentTerm
	if m.Term < r.term {
		r.send(Message{Type: MsgAppendEntriesResp, From: r.config.NodeID, To: m.From, Term: r.term, Reject: true})
		return
	}
	
	// Rule 2: If term > currentTerm, become follower
	if m.Term > r.term {
		r.becomeFollower(m.Term)
	}
	
	// Reset election timer
	r.resetElectionTimeout()
	r.lead = m.From
	
	// Rule 3: Check log consistency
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
	
	// Rule 4: Append new entries
	if len(m.Entries) > 0 {
		r.raftLog.append(m.Entries)
		r.raftLog.persistUnstable()
	}
	
	// Rule 5: Update commit index
	if m.Commit > r.raftLog.committed {
		r.raftLog.committed = min(m.Commit, r.raftLog.lastIndex())
		r.raftLog.maybeCommit()
	}
	
	// Send success
	r.send(Message{
		Type:   MsgAppendEntriesResp,
		From:   r.config.NodeID,
		To:     m.From,
		Term:   r.term,
		Reject: false,
		Index:  r.raftLog.lastIndex(),
	})
}

// ============================================================
// Handle AppendEntries response
// ============================================================

func (r *Raft) handleAppendEntriesResp(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	
	if m.Reject {
		// Rejection - back up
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
	
	// Try to commit more
	r.maybeCommit()
	
	// Send more if needed
	r.sendAppendEntries(m.From)
}

// ============================================================
// Commit logic
// ============================================================

func (r *Raft) maybeCommit() {
	// Collect match indices from all peers
	matches := make([]Index, 0, len(r.prs))
	for _, pr := range r.prs {
		matches = append(matches, pr.Match)
	}
	
	// Sort descending
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	
	// Find quorum commit index
	quorum := len(r.prs)/2 + 1
	if len(matches) >= quorum {
		newCommit := matches[quorum-1]
		if newCommit > r.raftLog.committed {
			// Leader completeness check: entry at newCommit must be from current term
			term, _ := r.raftLog.term(newCommit)
			if term == r.term {
				r.raftLog.committed = newCommit
				r.raftLog.maybeCommit()
			}
		}
	}
}

// ============================================================
// Pipeline replication (async)
// ============================================================

func (r *Raft) replicate() {
	for id := range r.prs {
		if id == r.config.NodeID {
			continue
		}
		
		pr := r.prs[id]
		if pr == nil {
			continue
		}
		
		// Check if we can send more
		if !pr.Inflights.Full() {
			r.sendAppendEntries(id)
		}
	}
}

// ============================================================
// Handle InstallSnapshot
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
		// Apply snapshot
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
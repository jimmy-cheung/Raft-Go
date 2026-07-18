// Linearizability checker for Raft

package rafttest

import (
	"fmt"
	"sort"
	"sync"
)

// ============================================================
// Checker - verifies linearizability of execution history
// ============================================================

type OpType uint8

const (
	OpRead OpType = iota
	OpWrite
	OpCAS
)

type Operation struct {
	ID       int
	Type     OpType
	Key      string
	Value    string
	Expected string // For CAS
	Result   string
	Err      error
	
	// Timing
	InvokeTime int64 // Nanoseconds since start
	ReturnTime int64
}

type Checker struct {
	mu         sync.Mutex
	history    []Operation
	pending    map[int]Operation
	completed  map[int]Operation
	seqCounter int
}

func NewChecker() *Checker {
	return &Checker{
		pending:   make(map[int]Operation),
		completed: make(map[int]Operation),
	}
}

func (c *Checker) AddPending(op Operation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	op.ID = c.seqCounter
	c.seqCounter++
	c.pending[op.ID] = op
}

func (c *Checker) Complete(op Operation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	// Find pending operation
	var pendingID int
	for id, p := range c.pending {
		if p.Key == op.Key && p.Type == op.Type && p.Value == op.Value {
			pendingID = id
			break
		}
	}
	
	if pendingID != 0 {
		p := c.pending[pendingID]
		p.Result = op.Result
		p.Err = op.Err
		p.ReturnTime = op.ReturnTime
		c.completed[pendingID] = p
		delete(c.pending, pendingID)
	} else {
		// No pending - might be a retry, just add
		op.ID = c.seqCounter
		c.seqCounter++
		c.completed[op.ID] = op
	}
}

func (c *Checker) GetHistory() []Operation {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	hist := make([]Operation, 0, len(c.completed))
	for _, op := range c.completed {
		hist = append(hist, op)
	}
	
	// Sort by invoke time
	sort.Slice(hist, func(i, j int) bool {
		return hist[i].InvokeTime < hist[j].InvokeTime
	})
	
	return hist
}

func (c *Checker) CheckLinearizability() error {
	history := c.GetHistory()
	
	// Build dependency graph
	// For linearizability, we need to find a sequential order
	// that respects real-time ordering and satisfies sequential spec
	
	// Simplified check: verify that reads return the most recent write
	model := NewModel()
	
	for _, op := range history {
		expected, err := model.Apply(op)
		if err != nil {
			if op.Err == nil {
				return fmt.Errorf("operation %v should have succeeded: %v", op, err)
			}
			// Expected error - check it matches
		} else {
			if op.Err != nil {
				return fmt.Errorf("operation %v should have succeeded but got error: %v", op, op.Err)
			}
			if expected != op.Result && op.Type == OpRead {
				return fmt.Errorf("linearizability violation: read returned %q, expected %q (key: %s)", op.Result, expected, op.Key)
			}
		}
	}
	
	return nil
}

// ============================================================
// Sequential Specification (Model)
// ============================================================

type Model struct {
	mu   sync.Mutex
	data map[string]string
}

func NewModel() *Model {
	return &Model{data: make(map[string]string)}
}

func (m *Model) Apply(op Operation) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	switch op.Type {
	case OpRead:
		val, ok := m.data[op.Key]
		if !ok {
			return "", fmt.Errorf("key not found: %s", op.Key)
		}
		return val, nil
		
	case OpWrite:
		m.data[op.Key] = op.Value
		return op.Value, nil
		
	case OpCAS:
		current, ok := m.data[op.Key]
		if !ok || current != op.Expected {
			return "", fmt.Errorf("CAS failed: expected %q, got %q", op.Expected, current)
		}
		m.data[op.Key] = op.Value
		return op.Value, nil
	}
	
	return "", fmt.Errorf("unknown operation type")
}

func (m *Model) Snapshot() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	result := make(map[string]string)
	for k, v := range m.data {
		result[k] = v
	}
	return result
}

// ============================================================
// Linearizability Witness (for debugging)
// ============================================================

type Witness struct {
	ops []Operation
}

func (w *Witness) Add(op Operation) {
	w.ops = append(w.ops, op)
}

func (w *Witness) FindViolation() error {
	// Try to find a linearization
	// This is NP-hard in general, so we use a heuristic
	
	// Sort by invoke time
	sort.Slice(w.ops, func(i, j int) bool {
		return w.ops[i].InvokeTime < w.ops[j].InvokeTime
	})
	
	// Check for obvious violations
	for i := range w.ops {
		for j := i + 1; j < len(w.ops); j++ {
			op1 := w.ops[i]
			op2 := w.ops[j]
			
			// If op1 returns before op2 invokes, op1 must precede op2
			if op1.ReturnTime <= op2.InvokeTime {
				// Real-time order constraint satisfied
				continue
			}
			
			// Overlapping operations - check for conflicts
			if op1.Key == op2.Key && (op1.Type == OpWrite || op2.Type == OpWrite) {
				// Potential conflict
				if op1.Type == OpRead && op2.Type == OpWrite {
					// Read might see stale value
					if op1.Result != op2.Value && op1.Result != "" {
						// This might be a violation
						fmt.Printf("Potential violation: read %s returned %s, but later write %s happened\n", op1.Key, op1.Result, op2.Value)
					}
				}
			}
		}
	}
	
	return nil
}
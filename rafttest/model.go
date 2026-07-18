// Linearizability testing framework for Raft

package rafttest

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// ============================================================
// System Model
// ============================================================

type OpType uint8

const (
	OpRead OpType = iota
	OpWrite
	OpCAS // Compare-and-swap
)

type Operation struct {
	Type  OpType
	Key   string
	Value string
	// For CAS
	Expected string
	Result   string
	Err      error
}

type History []Operation

// ============================================================
// Model (sequential specification)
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
			return "", fmt.Errorf("key not found")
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
// Linearizability Checker (Knossos-style)
// ============================================================

type Checker struct {
	model    *Model
	history  History
	pending  []Operation
	complete []Operation
}

func NewChecker() *Checker {
	return &Checker{
		model:   NewModel(),
		history: make(History, 0),
		pending: make([]Operation, 0),
		complete: make([]Operation, 0),
	}
}

func (c *Checker) AddPending(op Operation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending = append(c.pending, op)
}

func (c *Checker) Complete(op Operation) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	// Move from pending to complete
	for i, p := range c.pending {
		if p == op { // Simplified - real impl uses IDs
			c.pending = append(c.pending[:i], c.pending[i+1:]...)
			break
		}
	}
	c.complete = append(c.complete, op)
	c.history = append(c.history, op)
}

func (c *Checker) CheckLinearizability() error {
	// Simplified linearizability check
	// Real implementation uses Knossos algorithm:
	// 1. Build dependency graph from history
	// 2. Find a topological ordering consistent with real-time order
	// 3. Verify against sequential specification
	
	model := NewModel()
	for _, op := range c.complete {
		_, err := model.Apply(op)
		if err != nil && op.Err == nil {
			return fmt.Errorf("linearizability violation: %v", err)
		}
	}
	return nil
}

// ============================================================
// Network Partition Simulator
// ============================================================

type Partitioner struct {
	nodes       []int
	partitions  [][]int
	healAfter   time.Duration
	partitionMu sync.Mutex
}

func NewPartitioner(nodes []int) *Partitioner {
	return &Partitioner{nodes: nodes}
}

func (p *Partitioner) Partition(majority bool) [][]int {
	p.partitionMu.Lock()
	defer p.partitionMu.Unlock()
	
	if majority {
		// Split into majority + minority
		mid := len(p.nodes) / 2
		p.partitions = [][]int{
			p.nodes[:mid+1],
			p.nodes[mid+1:],
		}
	} else {
		// Random partition
		shuffled := make([]int, len(p.nodes))
		copy(shuffled, p.nodes)
		rand.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		mid := len(shuffled) / 2
		p.partitions = [][]int{shuffled[:mid], shuffled[mid:]}
	}
	return p.partitions
}

func (p *Partitioner) Heal() {
	p.partitionMu.Lock()
	defer p.partitionMu.Unlock()
	p.partitions = [][]int{p.nodes}
}

func (p *Partitioner) CanCommunicator) CanCommunicate(a, b int) bool {
	p.partitionMu.Lock()
	defer p.partitionMu.Unlock()
	
	for _, part := range p.partitions {
		hasA := false
		hasB := false
		for _, n := range part {
			if n == a { hasA = true }
			if n == b { hasB = true }
		}
		if hasA && hasB {
			return true
		}
	}
	return false
}

// ============================================================
// Test Runner
// ============================================================

type TestConfig struct {
	ClusterSize    int
	Duration       time.Duration
	PartitionProb  float64
	OperationRate  int // ops/sec
	KeySpace       int
}

type TestRunner struct {
	config    TestConfig
	cluster   *TestCluster
	checker   *Checker
	partitioner *Partitioner
	stopC     chan struct{}
	wg        sync.WaitGroup
}

type TestCluster interface {
	Start() error
	Stop() error
	Propose(data []byte) (string, error)
	Read(ctx []byte) (string, error)
	GetLeader() int
}

func NewTestRunner(config TestConfig, cluster TestCluster) *TestRunner {
	return &TestRunner{
		config:      config,
		cluster:     cluster,
		checker:     NewChecker(),
		partitioner: NewPartitioner(make([]int, config.ClusterSize)),
		stopC:       make(chan struct{}),
	}
}

func (r *TestRunner) Run(ctx context.Context) error {
	// Start operation generator
	r.wg.Add(1)
	go r.generateOperations(ctx)
	
	// Start partitioner
	r.wg.Add(1)
	go r.runPartitioner(ctx)
	
	// Wait for duration or context cancellation
	select {
	case <-ctx.Done():
		close(r.stopC)
		r.wg.Wait()
		return r.checker.CheckLinearizability()
	case <-time.After(r.config.Duration):
		close(r.stopC)
		r.wg.Wait()
		return r.checker.CheckLinearizability()
	}
}

func (r *TestRunner) generateOperations(ctx context.Context) {
	defer r.wg.Done()
	
	ticker := time.NewTicker(time.Second / time.Duration(r.config.OperationRate))
	defer ticker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopC:
			return
		case <-ticker.C:
			op := r.randomOperation()
			r.checker.AddPending(op)
			
			var result string
			var err error
			
			if op.Type == OpRead {
				result, err = r.cluster.Read(op.Key)
			} else {
				result, err = r.cluster.Propose([]byte(op.Key + "=" + op.Value))
			}
			
			op.Result = result
			op.Err = err
			r.checker.Complete(op)
		}
	}
}

func (r *TestRunner) randomOperation() Operation {
	opType := OpType(rand.Intn(3))
	key := fmt.Sprintf("key%d", rand.Intn(r.config.KeySpace))
	
	switch opType {
	case OpRead:
		return Operation{Type: OpRead, Key: key}
	case OpWrite:
		return Operation{Type: OpWrite, Key: key, Value: fmt.Sprintf("value%d", rand.Intn(1000))}
	case OpCAS:
		return Operation{Type: OpCAS, Key: key, Expected: "old", Value: "new"}
	}
	return Operation{}
}

func (r *TestRunner) runPartitioner(ctx context.Context) {
	defer r.wg.Done()
	
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopC:
			return
		case <-ticker.C:
			if rand.Float64() < r.config.PartitionProb {
				r.partitioner.Partition(true)
				time.Sleep(200 * time.Millisecond)
				r.partitioner.Heal()
			}
		}
	}
}

// ============================================================
// Example: In-memory test cluster for unit testing
// ============================================================

type InMemoryCluster struct {
	mu       sync.Mutex
	nodes    []*InMemoryNode
	leader   int
	model    *Model
}

type InMemoryNode struct {
	id     int
	cluster *InMemoryCluster
	data   map[string]string
}

func NewInMemoryCluster(size int) *InMemoryCluster {
	nodes := make([]*InMemoryNode, size)
	for i := 0; i < size; i++ {
		nodes[i] = &InMemoryNode{id: i, data: make(map[string]string)}
	}
	c := &InMemoryCluster{nodes: nodes, model: NewModel()}
	for _, n := range nodes {
		n.cluster = c
	}
	return c
}

func (c *InMemoryCluster) Start() error { return nil }
func (c *InMemoryCluster) Stop() error { return nil }

func (c *InMemoryCluster) Propose(data []byte) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	// Simple leader check
	if c.leader < 0 || c.leader >= len(c.nodes) {
		return "", fmt.Errorf("no leader")
	}
	
	// Parse key=value
	parts := string(data)
	// Simplified - just apply to model
	return c.model.Apply(Operation{Type: OpWrite, Key: "key", Value: "value"})
}

func (c *InMemoryCluster) Read(ctx []byte) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.model.Apply(Operation{Type: OpRead, Key: string(ctx)})
}

func (c *InMemoryCluster) GetLeader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.leader
}

func (n *InMemoryNode) Apply(op Operation) (string, error) {
	return n.cluster.model.Apply(op)
}
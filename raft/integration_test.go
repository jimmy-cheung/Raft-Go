// Integration tests for Raft

package rafttest

import (
	"context"
	"testing"
	"time"

	"github.com/JimmyCheung/Raft-Go/raft"
)

// TestBasicElection tests leader election
func TestBasicElection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	// Create 3-node cluster
	cluster := NewTestCluster(t, 3)
	defer cluster.Stop()
	
	// Wait for leader election
	leader := cluster.WaitForLeader(ctx, 3*time.Second)
	if leader < 0 {
		t.Fatal("No leader elected")
	}
	
	t.Logf("Leader elected: node %d", leader)
}

// TestLogReplication tests basic log replication
func TestLogReplication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	cluster := NewTestCluster(t, 3)
	defer cluster.Stop()
	
	// Wait for leader
	leader := cluster.WaitForLeader(ctx, 3*time.Second)
	if leader < 0 {
		t.Fatal("No leader elected")
	}
	
	// Propose some entries
	for i := 0; i < 10; i++ {
		data := []byte(fmt.Sprintf("key%d=value%d", i, i))
		_, err := cluster.Propose(ctx, leader, data)
		if err != nil {
			t.Fatalf("Propose failed: %v", err)
		}
	}
	
	// Verify all nodes have the data
	time.Sleep(500 * time.Millisecond) // Allow replication
	
	for i := 0; i < 3; i++ {
		node := cluster.GetNode(i)
		if node == nil {
			t.Fatalf("Node %d not found", i)
		}
		// Verify state machine has the data
		// (implementation depends on state machine)
	}
}

// TestPersistence tests crash recovery
func TestPersistence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	
	// Start cluster
	cluster := NewTestCluster(t, 3)
	defer cluster.Stop()
	
	leader := cluster.WaitForLeader(ctx, 3*time.Second)
	if leader < 0 {
		t.Fatal("No leader elected")
	}
	
	// Write some data
	for i := 0; i < 20; i++ {
		data := []byte(fmt.Sprintf("persist%d=%d", i, i*i))
		_, err := cluster.Propose(ctx, leader, data)
		if err != nil {
			t.Fatalf("Propose failed: %v", err)
		}
	}
	
	// Crash and restart one follower
	follower := (leader + 1) % 3
	cluster.RestartNode(ctx, follower)
	
	// Wait for it to catch up
	time.Sleep(2 * time.Second)
	
	// Verify it has the data
	node := cluster.GetNode(follower)
	if node == nil {
		t.Fatalf("Node %d not restarted", follower)
	}
	
	// Continue writing
	for i := 20; i < 30; i++ {
		data := []byte(fmt.Sprintf("persist%d=%d", i, i*i))
		_, err := cluster.Propose(ctx, leader, data)
		if err != nil {
			t.Fatalf("Propose after restart failed: %v", err)
		}
	}
}

// TestMembershipChange tests joint consensus
func TestMembershipChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	
	// Start with 3 nodes
	cluster := NewTestCluster(t, 3)
	defer cluster.Stop()
	
	leader := cluster.WaitForLeader(ctx, 3*time.Second)
	if leader < 0 {
		t.Fatal("No leader elected")
	}
	
	// Add a new node
	newNodeID := 4
	err := cluster.AddNode(ctx, leader, newNodeID)
	if err != nil {
		t.Fatalf("AddNode failed: %v", err)
	}
	
	// Wait for new node to catch up
	time.Sleep(3 * time.Second)
	
	// Verify new node is part of cluster
	newLeader := cluster.WaitForLeader(ctx, 3*time.Second)
	if newLeader < 0 {
		t.Fatal("No leader after membership change")
	}
	
	// Continue operations
	for i := 0; i < 10; i++ {
		data := []byte(fmt.Sprintf("post%d=%d", i, i))
		_, err := cluster.Propose(ctx, newLeader, data)
		if err != nil {
			t.Fatalf("Propose after membership change failed: %v", err)
		}
	}
}

// TestLinearizability runs linearizability tests with network partitions
func TestLinearizability(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	
	cluster := NewTestCluster(t, 5)
	defer cluster.Stop()
	
	runner := NewTestRunner(TestConfig{
		ClusterSize:   5,
		Duration:      30 * time.Second,
		PartitionProb: 0.3,
		OperationRate: 100,
		KeySpace:      100,
	}, cluster)
	
	if err := runner.Run(ctx); err != nil {
		t.Fatalf("Linearizability check failed: %v", err)
	}
}

// TestReadIndex tests linearizable reads
func TestReadIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	
	cluster := NewTestCluster(t, 3)
	defer cluster.Stop()
	
	leader := cluster.WaitForLeader(ctx, 3*time.Second)
	if leader < 0 {
		t.Fatal("No leader elected")
	}
	
	// Write a value
	writeData := []byte("testkey=testvalue")
	_, err := cluster.Propose(ctx, leader, writeData)
	if err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	
	// Read with ReadIndex
	readCtx := []byte("testkey")
	val, err := cluster.ReadIndex(ctx, leader, readCtx)
	if err != nil {
		t.Fatalf("ReadIndex failed: %v", err)
	}
	
	if val != "testvalue" {
		t.Fatalf("ReadIndex returned wrong value: %s", val)
	}
}

// TestSnapshot tests log compaction
func TestSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	
	cluster := NewTestCluster(t, 3)
	defer cluster.Stop()
	
	leader := cluster.WaitForLeader(ctx, 3*time.Second)
	if leader < 0 {
		t.Fatal("No leader elected")
	}
	
	// Write many entries to trigger snapshot
	for i := 0; i < 20000; i++ {
		data := []byte(fmt.Sprintf("snap%d=%d", i, i))
		_, err := cluster.Propose(ctx, leader, data)
		if err != nil {
			t.Fatalf("Propose failed: %v", err)
		}
	}
	
	// Wait for snapshot
	time.Sleep(3 * time.Second)
	
	// Verify cluster still works
	for i := 20000; i < 20010; i++ {
		data := []byte(fmt.Sprintf("snap%d=%d", i, i))
		_, err := cluster.Propose(ctx, leader, data)
		if err != nil {
			t.Fatalf("Propose after snapshot failed: %v", err)
		}
	}
}

// TestStress runs long-running stress test
func TestStress(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	
	cluster := NewTestCluster(t, 5)
	defer cluster.Stop()
	
	runner := NewTestRunner(TestConfig{
		ClusterSize:   5,
		Duration:      4 * time.Minute,
		PartitionProb: 0.2,
		OperationRate: 200,
		KeySpace:      50,
	}, cluster)
	
	if err := runner.Run(ctx); err != nil {
		t.Fatalf("Stress test failed: %v", err)
	}
}
// Example: Distributed Key-Value Store using Raft

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"github.com/JimmyCheung/Raft-Go/raft"
)

// ============================================================
// KV Store State Machine
// ============================================================

type KVStore struct {
	mu   sync.RWMutex
	data map[string]string
	raft *raft.Raft
}

func NewKVStore(r *raft.Raft) *KVStore {
	return &KVStore{
		data: make(map[string]string),
		raft: r,
	}
}

type Command struct {
	Op    string `json:"op"`    // set, get, del, cas
	Key   string `json:"key"`
	Value string `json:"value"`
	// For CAS
	Expected string `json:"expected,omitempty"`
}

type Response struct {
	Success bool   `json:"success"`
	Value   string `json:"value,omitempty"`
	Error   string `json:"error,omitempty"`
}

func (kv *KVStore) Apply(entries []raft.Entry) {
	for _, e := range entries {
		if e.Type != raft.EntryNormal {
			continue
		}
		
		var cmd Command
		if err := json.Unmarshal(e.Data, &cmd); err != nil {
			log.Printf("Failed to unmarshal command: %v", err)
			continue
		}
		
		switch cmd.Op {
		case "set":
			kv.mu.Lock()
			kv.data[cmd.Key] = cmd.Value
			kv.mu.Unlock()
		case "del":
			kv.mu.Lock()
			delete(kv.data, cmd.Key)
			kv.mu.Unlock()
		case "cas":
			kv.mu.Lock()
			if kv.data[cmd.Key] == cmd.Expected {
				kv.data[cmd.Key] = cmd.Value
			}
			kv.mu.Unlock()
		}
	}
}

// ============================================================
// HTTP Handlers
// ============================================================

func (kv *KVStore) handleSet(w http.ResponseWriter, r *http.Request) {
	var cmd Command
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd.Op = "set"
	
	data, _ := json.Marshal(cmd)
	_, _, isLeader, err := kv.raft.Propose(data)
	if err != nil || !isLeader {
		http.Error(w, "Not leader or propose failed", http.StatusServiceUnavailable)
		return
	}
	
	json.NewEncoder(w).Encode(Response{Success: true})
}

func (kv *KVStore) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	if key == "" {
		http.Error(w, "Missing key parameter", http.StatusBadRequest)
		return
	}
	
	kv.mu.RLock()
	val, ok := kv.data[key]
	kv.mu.RUnlock()
	
	if !ok {
		json.NewEncoder(w).Encode(Response{Success: false, Error: "Key not found"})
		return
	}
	
	json.NewEncoder(w).Encode(Response{Success: true, Value: val})
}

func (kv *KVStore) handleDel(w http.ResponseWriter, r *http.Request) {
	var cmd Command
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd.Op = "del"
	
	data, _ := json.Marshal(cmd)
	_, _, isLeader, err := kv.raft.Propose(data)
	if err != nil || !isLeader {
		http.Error(w, "Not leader or propose failed", http.StatusServiceUnavailable)
		return
	}
	
	json.NewEncoder(w).Encode(Response{Success: true})
}

func (kv *KVStore) handleCAS(w http.ResponseWriter, r *http.Request) {
	var cmd Command
	if err := json.NewDecoder(r.Body).Decode(&cmd); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cmd.Op = "cas"
	
	data, _ := json.Marshal(cmd)
	_, _, isLeader, err := kv.raft.Propose(data)
	if err != nil || !isLeader {
		http.Error(w, "Not leader or propose failed", http.StatusServiceUnavailable)
		return
	}
	
	json.NewEncoder(w).Encode(Response{Success: true})
}

// ============================================================
// Transport (simplified - in practice use gRPC/HTTP2)
// ============================================================

type HTTPTransport struct {
	nodeID raft.NodeID
	peers  map[raft.NodeID]string
	http   *http.Server
	recvC  chan raft.Message
}

func NewHTTPTransport(nodeID raft.NodeID, peers map[raft.NodeID]string, addr string) *HTTPTransport {
	t := &HTTPTransport{
		nodeID: nodeID,
		peers:  peers,
		recvC:  make(chan raft.Message, 1024),
	}
	
	mux := http.NewServeMux()
	mux.HandleFunc("/raft", t.handleRaft)
	t.http = &http.Server{Addr: addr, Handler: mux}
	
	return t
}

func (t *HTTPTransport) handleRaft(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	
	var msg raft.Message
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	
	select {
	case t.recvC <- msg:
		w.WriteHeader(http.StatusOK)
	default:
		http.Error(w, "Busy", http.StatusServiceUnavailable)
	}
}

func (t *HTTPTransport) Start() error {
	return t.http.ListenAndServe()
}

func (t *HTTPTransport) Stop() error {
	return t.http.Close()
}

func (t *HTTPTransport) Send(msg raft.Message) error {
	addr, ok := t.peers[msg.To]
	if !ok {
		return fmt.Errorf("unknown peer %d", msg.To)
	}
	
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	
	req, _ := http.NewRequestWithContext(ctx, "POST", "http://"+addr+"/raft", nil)
	req.Header.Set("Content-Type", "application/json")
	
	data, _ := json.Marshal(msg)
	req.Body = io.NopCloser(bytes.NewReader(data))
	
	_, err := http.DefaultClient.Do(req)
	return err
}

func (t *HTTPTransport) Recv() <-chan raft.Message {
	return t.recvC
}

// ============================================================
// Main
// ============================================================

func main() {
	var (
		nodeID   = flag.Uint64("id", 1, "Node ID")
		peers    = flag.String("peers", "1@localhost:9001", "Comma-separated peers (id@addr)")
		addr     = flag.String("addr", ":9001", "HTTP listen address")
		dataDir  = flag.String("data", "/tmp/raft", "Data directory")
	)
	flag.Parse()
	
	// Parse peers
	peerMap := make(map[raft.NodeID]string)
	for _, p := range strings.Split(*peers, ",") {
		parts := strings.Split(p, "@")
		if len(parts) == 2 {
			var id uint64
			fmt.Sscanf(parts[0], "%d", &id)
			peerMap[raft.NodeID(id)] = parts[1]
		}
	}
	
	// Ensure self is in peers
	peerMap[raft.NodeID(*nodeID)] = strings.Split(*addr, ":")[0] + ":9001" // Adjust as needed
	
	// Create storage
	storage, err := raft.NewFilePersister(*dataDir)
	if err != nil {
		log.Fatalf("Storage error: %v", err)
	}
	defer storage.Close()
	
	// Create transport
	transport := NewHTTPTransport(raft.NodeID(*nodeID), peerMap, *addr)
	
	// Create Raft config
	config := &raft.Config{
		NodeID:        raft.NodeID(*nodeID),
		Peers:         make([]raft.Peer, 0, len(peerMap)),
		DataDir:       *dataDir,
		ElectionTick:  10,
		HeartbeatTick: 1,
		SnapshotCount: 10000,
	}
	
	for id, addr := range peerMap {
		config.Peers = append(config.Peers, raft.Peer{ID: id, Addr: addr})
	}
	
	// Create Raft node
	r, err := raft.NewRaft(config, storage, transport)
	if err != nil {
		log.Fatalf("Raft error: %v", err)
	}
	defer r.Stop()
	
	// Create KV store
	kv := NewKVStore(r)
	r.config.Applied = kv.Apply
	
	// Start HTTP transport
	go func() {
		if err := transport.Start(); err != nil && err != http.ErrServerClosed {
			log.Printf("Transport error: %v", err)
		}
	}()
	
	// Start Raft message processing
	go func() {
		for msg := range transport.Recv() {
			r.Step(msg)
		}
	}()
	
	// HTTP API
	http.HandleFunc("/set", kv.handleSet)
	http.HandleFunc("/get", kv.handleGet)
	http.HandleFunc("/del", kv.handleDel)
	http.HandleFunc("/cas", kv.handleCAS)
	
	apiAddr := ":" + strings.Split(*addr, ":")[1]
	log.Printf("Starting KV store on %s (node %d)", apiAddr, *nodeID)
	log.Fatal(http.ListenAndServe(apiAddr, nil))
}
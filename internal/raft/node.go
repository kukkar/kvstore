package raft

import (
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"time"
)

// NodeState represents the state of a Raft node
type NodeState int32

const (
	Follower NodeState = iota
	Candidate
	Leader
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry represents a single entry in the Raft log
type LogEntry struct {
	Term    int64  `json:"term"`
	Index   int64  `json:"index"`
	Type    string `json:"type"`
	Key     string `json:"key"`
	Value   []byte `json:"value"`
	Applied bool   `json:"applied"`
}

// RaftNode represents a single node in the Raft cluster
type RaftNode struct {
	mu          sync.RWMutex
	id          string
	state       NodeState
	currentTerm int64
	votedFor    string

	// Log entries
	log         []LogEntry
	commitIndex int64
	lastApplied int64

	// Leader state
	nextIndex  map[string]int64
	matchIndex map[string]int64

	// Cluster configuration
	peers   []string
	address string

	// Channels and timers
	appendEntriesCh chan *AppendEntriesRequest
	requestVoteCh   chan *RequestVoteRequest
	stopCh          chan struct{}
	applyCh         chan LogEntry

	// Election timing
	electionTimeout  time.Duration
	heartbeatTimeout time.Duration
	lastHeartbeat    time.Time

	// HTTP client for peer communication
	httpClient *http.Client

	// Storage backend
	storage Storage
}

// Storage interface for applying committed entries
type Storage interface {
	Apply(entry LogEntry) error
	Snapshot() ([]byte, error)
	Restore(snapshot []byte) error
}

// NewRaftNode creates a new Raft node
func NewRaftNode(id, address string, peers []string, storage Storage) *RaftNode {
	node := &RaftNode{
		id:               id,
		state:            Follower,
		currentTerm:      0,
		votedFor:         "",
		log:              make([]LogEntry, 0),
		commitIndex:      0,
		lastApplied:      0,
		nextIndex:        make(map[string]int64),
		matchIndex:       make(map[string]int64),
		peers:            peers,
		address:          address,
		appendEntriesCh:  make(chan *AppendEntriesRequest, 100),
		requestVoteCh:    make(chan *RequestVoteRequest, 100),
		stopCh:           make(chan struct{}),
		applyCh:          make(chan LogEntry, 100),
		electionTimeout:  time.Second * time.Duration(3+rand.Intn(3)), // 3-6 seconds
		heartbeatTimeout: time.Millisecond * 500,                      // Send heartbeats every 500ms
		lastHeartbeat:    time.Now(),
		httpClient: &http.Client{
			Timeout: time.Second * 5,
		},
		storage: storage,
	}

	// Initialize leader state
	for _, peer := range peers {
		// Extract node ID from peer address (format: "node-id:port")
		peerID := peer
		if colonIndex := strings.Index(peer, ":"); colonIndex > 0 {
			peerID = peer[:colonIndex]
		}

		if peerID != id {
			node.nextIndex[peerID] = 1
			node.matchIndex[peerID] = 0
		}
	}

	return node
}

// Start starts the Raft node
func (rn *RaftNode) Start() error {
	fmt.Printf("🌟🌟🌟 RAFT NODE STARTING WITH ID: %s AND ADDRESS: %s 🌟🌟🌟\n", rn.id, rn.address)
	// Start HTTP server for peer communication
	go rn.startHTTPServer()

	// Start main Raft loop
	go rn.run()

	// Start log application loop
	go rn.applyLoop()

	return nil
}

// Stop stops the Raft node
func (rn *RaftNode) Stop() {
	close(rn.stopCh)
}

// Submit submits a new entry to the Raft log
func (rn *RaftNode) Submit(entryType, key string, value []byte) error {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	fmt.Printf("[%s] Submit called: type=%s, key=%s, value=%s\n", rn.id, entryType, key, string(value))

	if rn.state != Leader {
		fmt.Printf("[%s] Submit rejected: not leader (state=%s)\n", rn.id, rn.state)
		return fmt.Errorf("not leader, current leader unknown")
	}

	entry := LogEntry{
		Term:  rn.currentTerm,
		Index: int64(len(rn.log)) + 1,
		Type:  entryType,
		Key:   key,
		Value: value,
	}

	rn.log = append(rn.log, entry)
	fmt.Printf("[%s] Entry added to log: index=%d, term=%d, key=%s\n", rn.id, entry.Index, entry.Term, key)

	// Immediately try to replicate to followers
	go rn.replicateToFollowers()

	return nil
}

// GetState returns the current state of the node
func (rn *RaftNode) GetState() (NodeState, int64, bool) {
	rn.mu.RLock()
	defer rn.mu.RUnlock()

	return rn.state, rn.currentTerm, rn.state == Leader
}

// IsLeader returns true if this node is the leader
func (rn *RaftNode) IsLeader() bool {
	rn.mu.RLock()
	defer rn.mu.RUnlock()

	return rn.state == Leader
}

// run is the main Raft state machine loop
func (rn *RaftNode) run() {
	ticker := time.NewTicker(rn.heartbeatTimeout)
	defer ticker.Stop()

	for {
		select {
		case <-rn.stopCh:
			return

		case <-ticker.C:
			rn.mu.Lock()
			state := rn.state
			rn.mu.Unlock()

			switch state {
			case Follower, Candidate:
				rn.checkElectionTimeout()
			case Leader:
				rn.sendHeartbeats()
			}

		case req := <-rn.appendEntriesCh:
			rn.handleAppendEntries(req)

		case req := <-rn.requestVoteCh:
			rn.handleRequestVote(req)
		}
	}
}

// checkElectionTimeout checks if election timeout has occurred
func (rn *RaftNode) checkElectionTimeout() {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if time.Since(rn.lastHeartbeat) > rn.electionTimeout {
		rn.startElection()
	}
}

// startElection starts a new election
func (rn *RaftNode) startElection() {
	rn.state = Candidate
	rn.currentTerm++
	rn.votedFor = rn.id
	rn.lastHeartbeat = time.Now()

	// Reset election timeout with randomization
	rn.electionTimeout = time.Millisecond * time.Duration(150+rand.Intn(150))

	fmt.Printf("Node %s starting election for term %d\n", rn.id, rn.currentTerm)

	// Vote for self
	votes := 1
	required := len(rn.peers)/2 + 1

	if votes >= required {
		rn.becomeLeader()
		return
	}

	// Request votes from peers
	go rn.requestVotes(&votes, required)
}

// requestVotes requests votes from all peers
func (rn *RaftNode) requestVotes(votes *int, required int) {
	rn.mu.RLock()
	term := rn.currentTerm
	lastLogIndex := int64(len(rn.log))
	lastLogTerm := int64(0)
	if lastLogIndex > 0 {
		lastLogTerm = rn.log[lastLogIndex-1].Term
	}
	rn.mu.RUnlock()

	var wg sync.WaitGroup
	var mu sync.Mutex

	for _, peer := range rn.peers {
		// Extract node ID from peer address (format: "node-id:port")
		peerID := peer
		if colonIndex := strings.Index(peer, ":"); colonIndex > 0 {
			peerID = peer[:colonIndex]
		}

		if peerID == rn.id {
			continue
		}

		wg.Add(1)
		go func(peer, peerID string) {
			defer wg.Done()

			req := &RequestVoteRequest{
				Term:         term,
				CandidateID:  rn.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			resp, err := rn.sendRequestVote(peer, req)
			if err != nil {
				return
			}

			mu.Lock()
			defer mu.Unlock()

			if resp.VoteGranted {
				*votes++
				if *votes >= required {
					rn.mu.Lock()
					if rn.state == Candidate && rn.currentTerm == term {
						rn.becomeLeader()
					}
					rn.mu.Unlock()
				}
			} else if resp.Term > term {
				rn.mu.Lock()
				if resp.Term > rn.currentTerm {
					rn.currentTerm = resp.Term
					rn.state = Follower
					rn.votedFor = ""
				}
				rn.mu.Unlock()
			}
		}(peer, peerID)
	}

	wg.Wait()
}

// becomeLeader transitions the node to leader state
func (rn *RaftNode) becomeLeader() {
	rn.state = Leader
	fmt.Printf("Node %s became leader for term %d\n", rn.id, rn.currentTerm)

	// Initialize leader state
	for _, peer := range rn.peers {
		// Extract node ID from peer address (format: "node-id:port")
		peerID := peer
		if colonIndex := strings.Index(peer, ":"); colonIndex > 0 {
			peerID = peer[:colonIndex]
		}

		if peerID != rn.id {
			rn.nextIndex[peerID] = int64(len(rn.log)) + 1
			rn.matchIndex[peerID] = 0
		}
	}

	// Send immediate heartbeat
	go rn.sendHeartbeats()
}

// sendHeartbeats sends heartbeat messages to all followers
func (rn *RaftNode) sendHeartbeats() {
	fmt.Printf("[%s] sendHeartbeats called\n", rn.id)
	rn.mu.RLock()
	if rn.state != Leader {
		fmt.Printf("[%s] sendHeartbeats: not leader, state=%s\n", rn.id, rn.state)
		rn.mu.RUnlock()
		return
	}

	term := rn.currentTerm
	commitIndex := rn.commitIndex
	fmt.Printf("[%s] sendHeartbeats: starting, term=%d, peers=%v\n", rn.id, term, rn.peers)

	// Count peers to send heartbeats to
	peerCount := 0
	for _, peer := range rn.peers {
		peerID := peer
		if colonIndex := strings.Index(peer, ":"); colonIndex > 0 {
			peerID = peer[:colonIndex]
		}
		if peerID != rn.id {
			peerCount++
		}
	}
	rn.mu.RUnlock()

	// Channel to wait for all heartbeat responses
	done := make(chan bool, peerCount)

	for _, peer := range rn.peers {
		// Extract node ID from peer address (format: "node-id:port")
		peerID := peer
		if colonIndex := strings.Index(peer, ":"); colonIndex > 0 {
			peerID = peer[:colonIndex]
		}

		if peerID == rn.id {
			continue
		}

		go func(peer, peerID string) {
			defer func() { done <- true }() // Signal completion

			rn.mu.RLock()
			nextIndex := rn.nextIndex[peerID]
			prevLogIndex := nextIndex - 1
			prevLogTerm := int64(0)

			if prevLogIndex > 0 && prevLogIndex <= int64(len(rn.log)) {
				prevLogTerm = rn.log[prevLogIndex-1].Term
			}

			var entries []LogEntry
			if nextIndex <= int64(len(rn.log)) {
				entries = rn.log[nextIndex-1:]
			}
			rn.mu.RUnlock()

			req := &AppendEntriesRequest{
				Term:         term,
				LeaderID:     rn.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: commitIndex,
			}

			resp, err := rn.sendAppendEntries(peer, req)
			if err != nil {
				fmt.Printf("DEBUG: Failed to send heartbeat to %s: %v\n", peer, err)
				return
			}

			fmt.Printf("DEBUG: Heartbeat to %s successful, response: term=%d, success=%t\n", peer, resp.Term, resp.Success)

			rn.mu.Lock()
			if resp.Term > rn.currentTerm {
				rn.currentTerm = resp.Term
				rn.state = Follower
				rn.votedFor = ""
			} else if resp.Success {
				rn.matchIndex[peerID] = prevLogIndex + int64(len(entries))
				rn.nextIndex[peerID] = rn.matchIndex[peerID] + 1
				fmt.Printf("DEBUG: Updated matchIndex[%s] = %d\n", peerID, rn.matchIndex[peerID])
			} else {
				if rn.nextIndex[peerID] > 1 {
					rn.nextIndex[peerID]--
				}
			}
			rn.mu.Unlock()
		}(peer, peerID)
	}

	// Wait for all heartbeats to complete (with timeout)
	timeout := time.After(time.Second * 2)
	completed := 0
	for completed < peerCount {
		select {
		case <-done:
			completed++
		case <-timeout:
			fmt.Printf("DEBUG: Heartbeat timeout, completed %d/%d\n", completed, peerCount)
			return
		}
	}
	fmt.Printf("DEBUG: All heartbeats completed (%d/%d)\n", completed, peerCount)
}

// replicateToFollowers replicates new entries to followers
func (rn *RaftNode) replicateToFollowers() {
	fmt.Printf("[%s] replicateToFollowers called\n", rn.id)

	// Send heartbeats synchronously and wait for completion
	rn.sendHeartbeats()
	fmt.Printf("DEBUG: Heartbeats completed, checking commit index\n")

	// Update commit index after replication responses are received
	rn.updateCommitIndex()
	fmt.Printf("DEBUG: Commit index updated to %d\n", rn.commitIndex)
}

// updateCommitIndex updates the commit index based on majority consensus
func (rn *RaftNode) updateCommitIndex() {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.state != Leader {
		return
	}

	oldCommitIndex := rn.commitIndex
	fmt.Printf("DEBUG: Updating commit index from %d\n", oldCommitIndex)
	// Find the highest index that majority of servers have replicated
	fmt.Printf("DEBUG: Current log length: %d, commitIndex: %d\n condition %t \n", int64(len(rn.log)), rn.commitIndex, (rn.commitIndex+1 <= int64(len(rn.log))))
	for index := rn.commitIndex + 1; index <= int64(len(rn.log)); index++ {
		fmt.Printf("DEBUG: Checking index %d for majority replication\n", index)
		// Only commit entries from current term for safety (Raft safety requirement)
		if rn.log[index-1].Term != rn.currentTerm {
			fmt.Printf("DEBUG: Skipping index %d, term mismatch (current term: %d, entry term: %d)\n",
				index, rn.currentTerm, rn.log[index-1].Term)
			continue
		}

		count := 1 // Count leader
		fmt.Printf("DEBUG: Checking index peers %d for majority replication\n peers %+v\n", index, rn.peers)
		for _, peer := range rn.peers {
			// Extract node ID from peer address (format: "node-id:port")
			peerID := peer
			if colonIndex := strings.Index(peer, ":"); colonIndex > 0 {
				peerID = peer[:colonIndex]
			}

			fmt.Printf("DEBUG: Checking peer %s with matchIndex %d for index %d\n", peerID, rn.matchIndex[peerID], index)

			if peerID != rn.id && rn.matchIndex[peerID] >= index {
				count++
				fmt.Printf("DEBUG: Peer %s has replicated up to index %d\n", peerID, rn.matchIndex[peerID])
			}
		}

		fmt.Printf("DEBUG: Index %d has %d/%d replicas (need majority)\n", index, count, len(rn.peers))
		if count > len(rn.peers)/2 {
			rn.commitIndex = index
			fmt.Printf("📈 Commit index updated from %d to %d (majority=%d/%d)\n",
				oldCommitIndex, rn.commitIndex, count, len(rn.peers))
		} else {
			fmt.Printf("DEBUG: Index %d not committed yet (only %d/%d replicas)\n", index, count, len(rn.peers))
		}
	}
}

// applyLoop applies committed log entries to the state machine
func (rn *RaftNode) applyLoop() {
	for {
		select {
		case <-rn.stopCh:
			return
		default:
			rn.mu.Lock()
			if rn.commitIndex > rn.lastApplied {
				// Apply entries from lastApplied to commitIndex
				for rn.lastApplied < rn.commitIndex {
					arrayIndex := rn.lastApplied // 0-based array index
					if arrayIndex >= 0 && arrayIndex < int64(len(rn.log)) {
						entry := rn.log[arrayIndex]
						rn.lastApplied++
						rn.mu.Unlock()

						// Apply to state machine
						if err := rn.storage.Apply(entry); err != nil {
							fmt.Printf("Error applying entry: %v\n", err)
						} else {
							fmt.Printf("✅ Successfully applied entry: Type=%s, Key=%s, LogIndex=%d, ArrayIndex=%d, lastApplied=%d\n",
								entry.Type, entry.Key, entry.Index, arrayIndex, rn.lastApplied)
						}

						select {
						case rn.applyCh <- entry:
						default:
						}

						rn.mu.Lock() // Re-acquire lock for next iteration
					} else {
						fmt.Printf("🚨 Array index out of bounds: arrayIndex=%d, logLen=%d, commitIndex=%d, lastApplied=%d\n",
							arrayIndex, len(rn.log), rn.commitIndex, rn.lastApplied)
						break
					}
				}
				rn.mu.Unlock()
			} else {
				rn.mu.Unlock()
				time.Sleep(time.Millisecond * 10)
			}
		}
	}
}

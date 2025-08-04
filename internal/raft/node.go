package raft

import (
	"fmt"
	"math/rand"
	"net/http"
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
		electionTimeout:  time.Millisecond * time.Duration(150+rand.Intn(150)), // 150-300ms
		heartbeatTimeout: time.Millisecond * 50,
		lastHeartbeat:    time.Now(),
		httpClient: &http.Client{
			Timeout: time.Second * 5,
		},
		storage: storage,
	}

	// Initialize leader state
	for _, peer := range peers {
		if peer != id {
			node.nextIndex[peer] = 1
			node.matchIndex[peer] = 0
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

	if rn.state != Leader {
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
		if peer == rn.id {
			continue
		}

		wg.Add(1)
		go func(peerID string) {
			defer wg.Done()

			req := &RequestVoteRequest{
				Term:         term,
				CandidateID:  rn.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}

			resp, err := rn.sendRequestVote(peerID, req)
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
		}(peer)
	}

	wg.Wait()
}

// becomeLeader transitions the node to leader state
func (rn *RaftNode) becomeLeader() {
	rn.state = Leader
	fmt.Printf("Node %s became leader for term %d\n", rn.id, rn.currentTerm)

	// Initialize leader state
	for _, peer := range rn.peers {
		if peer != rn.id {
			rn.nextIndex[peer] = int64(len(rn.log)) + 1
			rn.matchIndex[peer] = 0
		}
	}

	// Send immediate heartbeat
	go rn.sendHeartbeats()
}

// sendHeartbeats sends heartbeat messages to all followers
func (rn *RaftNode) sendHeartbeats() {
	rn.mu.RLock()
	if rn.state != Leader {
		rn.mu.RUnlock()
		return
	}

	term := rn.currentTerm
	commitIndex := rn.commitIndex
	rn.mu.RUnlock()

	for _, peer := range rn.peers {
		if peer == rn.id {
			continue
		}

		go func(peerID string) {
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

			resp, err := rn.sendAppendEntries(peerID, req)
			if err != nil {
				return
			}

			rn.mu.Lock()
			if resp.Term > rn.currentTerm {
				rn.currentTerm = resp.Term
				rn.state = Follower
				rn.votedFor = ""
			} else if resp.Success {
				rn.matchIndex[peerID] = prevLogIndex + int64(len(entries))
				rn.nextIndex[peerID] = rn.matchIndex[peerID] + 1
			} else {
				if rn.nextIndex[peerID] > 1 {
					rn.nextIndex[peerID]--
				}
			}
			rn.mu.Unlock()
		}(peer)
	}
}

// replicateToFollowers replicates new entries to followers
func (rn *RaftNode) replicateToFollowers() {
	rn.sendHeartbeats()

	// Update commit index
	rn.updateCommitIndex()
}

// updateCommitIndex updates the commit index based on majority consensus
func (rn *RaftNode) updateCommitIndex() {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.state != Leader {
		return
	}

	// Find the highest index that majority of servers have replicated
	for index := rn.commitIndex + 1; index <= int64(len(rn.log)); index++ {
		if rn.log[index-1].Term != rn.currentTerm {
			continue
		}

		count := 1 // Count leader
		for _, peer := range rn.peers {
			if peer != rn.id && rn.matchIndex[peer] >= index {
				count++
			}
		}

		if count > len(rn.peers)/2 {
			rn.commitIndex = index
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
				entry := rn.log[rn.lastApplied]
				rn.lastApplied++
				rn.mu.Unlock()

				// Apply to state machine
				if err := rn.storage.Apply(entry); err != nil {
					fmt.Printf("Error applying entry: %v\n", err)
				}

				select {
				case rn.applyCh <- entry:
				default:
				}
			} else {
				rn.mu.Unlock()
				time.Sleep(time.Millisecond * 10)
			}
		}
	}
}

package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"time"
)

// RequestVoteRequest represents a vote request RPC
type RequestVoteRequest struct {
	Term         int64  `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex int64  `json:"last_log_index"`
	LastLogTerm  int64  `json:"last_log_term"`
}

// RequestVoteResponse represents a vote response RPC
type RequestVoteResponse struct {
	Term        int64 `json:"term"`
	VoteGranted bool  `json:"vote_granted"`
}

// AppendEntriesRequest represents an append entries RPC
type AppendEntriesRequest struct {
	Term         int64      `json:"term"`
	LeaderID     string     `json:"leader_id"`
	PrevLogIndex int64      `json:"prev_log_index"`
	PrevLogTerm  int64      `json:"prev_log_term"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int64      `json:"leader_commit"`
}

// AppendEntriesResponse represents an append entries response RPC
type AppendEntriesResponse struct {
	Term    int64 `json:"term"`
	Success bool  `json:"success"`
}

// startHTTPServer starts the HTTP server for peer communication
func (rn *RaftNode) startHTTPServer() {
	fmt.Printf(" XXXX DEBUG XXXX: startHTTPServer called with address: %s \n", rn.address)

	mux := http.NewServeMux()
	mux.HandleFunc("/raft/request-vote", rn.httpRequestVote)
	mux.HandleFunc("/raft/append-entries", rn.httpAppendEntries)

	// Extract port from address and bind to all interfaces
	_, port, err := net.SplitHostPort(rn.address)
	if err != nil {
		fmt.Printf("Invalid address format: %v\n", err)
		return
	}

	fmt.Printf("DEBUG: Extracted port: %s\n", port)

	listenAddr := "0.0.0.0:" + port // Listen on all interfaces explicitly

	fmt.Printf("DEBUG: Will listen on: %s\n", listenAddr)

	// Create listener explicitly to ensure correct binding
	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		fmt.Printf("Failed to create listener: %v\n", err)
		return
	}
	defer listener.Close()

	server := &http.Server{
		Handler: mux,
	}

	fmt.Printf("Starting Raft HTTP server on %s (listening on %s)\n", rn.address, listenAddr)
	fmt.Printf("Actual listener address: %s\n", listener.Addr().String())

	if err := server.Serve(listener); err != nil {
		fmt.Printf("Raft server error: %v\n", err)
	}
}

// httpRequestVote handles incoming vote requests
func (rn *RaftNode) httpRequestVote(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req RequestVoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// Send to channel for processing
	select {
	case rn.requestVoteCh <- &req:
	default:
		http.Error(w, "Server busy", http.StatusServiceUnavailable)
		return
	}

	// Wait for response (simplified - in production would use proper request-response pattern)
	resp := rn.handleRequestVoteSync(&req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// httpAppendEntries handles incoming append entries requests
func (rn *RaftNode) httpAppendEntries(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req AppendEntriesRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	// Send to channel for processing
	select {
	case rn.appendEntriesCh <- &req:
	default:
		http.Error(w, "Server busy", http.StatusServiceUnavailable)
		return
	}

	// Wait for response (simplified)
	resp := rn.handleAppendEntriesSync(&req)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// handleRequestVote processes vote requests
func (rn *RaftNode) handleRequestVote(req *RequestVoteRequest) {
	// This is called from the main loop - just process synchronously
	resp := rn.handleRequestVoteSync(req)
	_ = resp // Response would be sent back through channel in real implementation
}

// handleRequestVoteSync processes vote requests synchronously
func (rn *RaftNode) handleRequestVoteSync(req *RequestVoteRequest) *RequestVoteResponse {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	resp := &RequestVoteResponse{
		Term:        rn.currentTerm,
		VoteGranted: false,
	}

	// If term is outdated, reject
	if req.Term < rn.currentTerm {
		return resp
	}

	// If term is newer, update and become follower
	if req.Term > rn.currentTerm {
		rn.currentTerm = req.Term
		rn.state = Follower
		rn.votedFor = ""
	}

	resp.Term = rn.currentTerm

	// Check if we can vote for this candidate
	if rn.votedFor == "" || rn.votedFor == req.CandidateID {
		// Check if candidate's log is at least as up-to-date as ours
		lastLogIndex := int64(len(rn.log))
		lastLogTerm := int64(0)
		if lastLogIndex > 0 {
			lastLogTerm = rn.log[lastLogIndex-1].Term
		}

		logOk := (req.LastLogTerm > lastLogTerm) ||
			(req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)

		if logOk {
			rn.votedFor = req.CandidateID
			rn.lastHeartbeat = time.Now()
			resp.VoteGranted = true
		}
	}

	return resp
}

// handleAppendEntries processes append entries requests
func (rn *RaftNode) handleAppendEntries(req *AppendEntriesRequest) {
	// This is called from the main loop
	resp := rn.handleAppendEntriesSync(req)
	_ = resp // Response would be sent back through channel in real implementation
}

// handleAppendEntriesSync processes append entries requests synchronously
func (rn *RaftNode) handleAppendEntriesSync(req *AppendEntriesRequest) *AppendEntriesResponse {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	resp := &AppendEntriesResponse{
		Term:    rn.currentTerm,
		Success: false,
	}

	// If term is outdated, reject
	if req.Term < rn.currentTerm {
		return resp
	}

	// If term is newer, update and become follower
	if req.Term > rn.currentTerm {
		rn.currentTerm = req.Term
		rn.state = Follower
		rn.votedFor = ""
	}

	resp.Term = rn.currentTerm
	rn.lastHeartbeat = time.Now()

	// Become follower if we're not already
	if rn.state != Follower {
		rn.state = Follower
		rn.votedFor = ""
	}

	// Check if we have the previous log entry
	if req.PrevLogIndex > 0 {
		if req.PrevLogIndex > int64(len(rn.log)) {
			return resp // We don't have enough entries
		}

		if rn.log[req.PrevLogIndex-1].Term != req.PrevLogTerm {
			return resp // Previous entry doesn't match
		}
	}

	// Remove conflicting entries and append new ones
	if len(req.Entries) > 0 {
		// Find conflicting entry
		conflictIndex := -1
		for i, entry := range req.Entries {
			logIndex := req.PrevLogIndex + int64(i) + 1
			if logIndex <= int64(len(rn.log)) {
				if rn.log[logIndex-1].Term != entry.Term {
					conflictIndex = i
					break
				}
			} else {
				conflictIndex = i
				break
			}
		}

		// Remove conflicting entries and append new ones
		if conflictIndex >= 0 {
			newLogSize := req.PrevLogIndex + int64(conflictIndex)
			if newLogSize < int64(len(rn.log)) {
				rn.log = rn.log[:newLogSize]
			}

			// Append new entries
			for i := conflictIndex; i < len(req.Entries); i++ {
				rn.log = append(rn.log, req.Entries[i])
			}
		}
	}

	// Update commit index
	if req.LeaderCommit > rn.commitIndex {
		rn.commitIndex = min(req.LeaderCommit, int64(len(rn.log)))
	}

	resp.Success = true
	return resp
}

// sendRequestVote sends a vote request to a peer
func (rn *RaftNode) sendRequestVote(peerID string, req *RequestVoteRequest) (*RequestVoteResponse, error) {
	peerAddr := rn.getPeerAddress(peerID)
	if peerAddr == "" {
		return nil, fmt.Errorf("unknown peer: %s", peerID)
	}

	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	url := fmt.Sprintf("http://%s/raft/request-vote", peerAddr)
	resp, err := rn.httpClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var voteResp RequestVoteResponse
	if err := json.NewDecoder(resp.Body).Decode(&voteResp); err != nil {
		return nil, err
	}

	return &voteResp, nil
}

// sendAppendEntries sends an append entries request to a peer
func (rn *RaftNode) sendAppendEntries(peerID string, req *AppendEntriesRequest) (*AppendEntriesResponse, error) {
	peerAddr := rn.getPeerAddress(peerID)
	if peerAddr == "" {
		return nil, fmt.Errorf("unknown peer: %s", peerID)
	}

	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	url := fmt.Sprintf("http://%s/raft/append-entries", peerAddr)
	resp, err := rn.httpClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var appendResp AppendEntriesResponse
	if err := json.NewDecoder(resp.Body).Decode(&appendResp); err != nil {
		return nil, err
	}

	return &appendResp, nil
}

// getPeerAddress returns the address for a peer ID
func (rn *RaftNode) getPeerAddress(peerID string) string {
	// This is simplified - in a real implementation, you'd maintain a peer address map
	// For now, assume peer ID format is "nodeX:port"
	return peerID
}

// min returns the minimum of two int64 values
func min(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

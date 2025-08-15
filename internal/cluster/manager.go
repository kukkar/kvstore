package cluster

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/kvstore/internal/config"
	"github.com/kvstore/internal/store"
)

// ClusterManager manages a cluster of KV store nodes
type ClusterManager struct {
	config  *config.Config
	storage store.Storage

	// Cluster state
	nodes  map[string]*NodeInfo
	leader string

	// Health checking
	healthTicker *time.Ticker
	stopCh       chan struct{}
}

// NodeInfo contains information about a cluster node
type NodeInfo struct {
	ID       string    `json:"id"`
	Address  string    `json:"address"`
	State    string    `json:"state"`
	Term     int64     `json:"term"`
	IsLeader bool      `json:"is_leader"`
	Healthy  bool      `json:"healthy"`
	LastSeen time.Time `json:"last_seen"`
}

// NewClusterManager creates a new cluster manager
func NewClusterManager(cfg *config.Config, storage store.Storage) *ClusterManager {
	return &ClusterManager{
		config:  cfg,
		storage: storage,
		nodes:   make(map[string]*NodeInfo),
		stopCh:  make(chan struct{}),
	}
}

// Start starts the cluster manager
func (cm *ClusterManager) Start() error {
	// Initialize known peers
	for _, peer := range cm.config.Peers {
		cm.nodes[peer] = &NodeInfo{
			ID:       peer,
			Address:  cm.mapToHTTPAddress(peer), // Map Raft address to HTTP address
			State:    "Unknown",
			Healthy:  false,
			LastSeen: time.Time{},
		}
	}

	// Start health checking
	cm.healthTicker = time.NewTicker(time.Second * 5)
	go cm.healthCheckLoop()

	return nil
}

// mapToHTTPAddress maps Raft peer address to HTTP API address
func (cm *ClusterManager) mapToHTTPAddress(raftAddress string) string {
	// Map internal Raft addresses to HTTP API addresses
	switch raftAddress {
	case "kvstore-node1:9090":
		return "kvstore-node1:8080"
	case "kvstore-node2:9091":
		return "kvstore-node2:8081"
	case "kvstore-node3:9092":
		return "kvstore-node3:8082"
	default:
		// If no mapping found, assume same host but different port
		// This is a fallback - in production you'd have proper service discovery
		return raftAddress
	}
}

// Stop stops the cluster manager
func (cm *ClusterManager) Stop() {
	if cm.healthTicker != nil {
		cm.healthTicker.Stop()
	}
	close(cm.stopCh)
}

// GetClusterStatus returns the current cluster status
func (cm *ClusterManager) GetClusterStatus() *ClusterStatus {
	healthyNodes := 0
	totalNodes := len(cm.nodes)

	for _, node := range cm.nodes {
		if node.Healthy {
			healthyNodes++
		}
	}

	return &ClusterStatus{
		TotalNodes:   totalNodes,
		HealthyNodes: healthyNodes,
		Leader:       cm.leader,
		Nodes:        cm.nodes,
		HasQuorum:    healthyNodes > totalNodes/2,
	}
}

// ClusterStatus represents the current state of the cluster
type ClusterStatus struct {
	TotalNodes   int                  `json:"total_nodes"`
	HealthyNodes int                  `json:"healthy_nodes"`
	Leader       string               `json:"leader"`
	Nodes        map[string]*NodeInfo `json:"nodes"`
	HasQuorum    bool                 `json:"has_quorum"`
}

// healthCheckLoop periodically checks the health of all nodes
func (cm *ClusterManager) healthCheckLoop() {
	for {
		select {
		case <-cm.stopCh:
			return
		case <-cm.healthTicker.C:
			cm.performHealthCheck()
		}
	}
}

// performHealthCheck checks the health of all cluster nodes
func (cm *ClusterManager) performHealthCheck() {
	for nodeID, node := range cm.nodes {
		go func(id string, info *NodeInfo) {
			healthy := cm.checkNodeHealth(info.Address)

			info.Healthy = healthy
			if healthy {
				info.LastSeen = time.Now()

				// Try to get node status
				if status := cm.getNodeStatus(info.Address); status != nil {
					info.State = status.State
					info.Term = status.Term
					info.IsLeader = status.IsLeader

					if status.IsLeader {
						cm.leader = id
					}
				}
			}
		}(nodeID, node)
	}
}

// checkNodeHealth checks if a node is healthy
func (cm *ClusterManager) checkNodeHealth(address string) bool {
	client := &http.Client{Timeout: time.Second * 2}

	url := fmt.Sprintf("http://%s/health", address)
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()

	return resp.StatusCode == 200
}

// NodeStatus represents the status returned by a node
type NodeStatus struct {
	State    string `json:"state"`
	Term     int64  `json:"term"`
	IsLeader bool   `json:"is_leader"`
}

// getNodeStatus gets detailed status from a node
func (cm *ClusterManager) getNodeStatus(address string) *NodeStatus {
	client := &http.Client{Timeout: time.Second * 2}

	url := fmt.Sprintf("http://%s/api/v1/status", address)
	resp, err := client.Get(url)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil
	}

	var status NodeStatus
	if err := json.NewDecoder(resp.Body).Decode(&status); err != nil {
		return nil
	}

	return &status
}

// DetectFailureAndTriggerFailover detects failed leaders and triggers failover
func (cm *ClusterManager) DetectFailureAndTriggerFailover() error {
	status := cm.GetClusterStatus()

	// Check if we have a leader
	if status.Leader == "" {
		return fmt.Errorf("no leader detected in cluster")
	}

	// Check if leader is healthy
	leaderNode, exists := status.Nodes[status.Leader]
	if !exists || !leaderNode.Healthy {
		fmt.Printf("Leader %s is unhealthy, failover will be handled by Raft\n", status.Leader)

		// In Raft, failover is automatic - followers will start election
		// We just need to detect the new leader
		cm.leader = ""

		// Wait for new leader election
		return cm.waitForNewLeader()
	}

	return nil
}

// waitForNewLeader waits for a new leader to be elected
func (cm *ClusterManager) waitForNewLeader() error {
	timeout := time.Now().Add(time.Second * 30)

	for time.Now().Before(timeout) {
		cm.performHealthCheck()

		if cm.leader != "" {
			fmt.Printf("New leader elected: %s\n", cm.leader)
			return nil
		}

		time.Sleep(time.Second)
	}

	return fmt.Errorf("timeout waiting for new leader election")
}

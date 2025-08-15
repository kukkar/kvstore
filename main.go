package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/kvstore/internal/config"
	"github.com/kvstore/internal/server"
	"github.com/kvstore/internal/store"
)

func main() {
	var port = flag.Int("port", 8080, "Server port")
	var dataDir = flag.String("data-dir", "./data", "Data directory")
	var nodeId = flag.String("node-id", "node1", "Node identifier")
	var replication = flag.Bool("replication", false, "Enable replication")
	var peers = flag.String("peers", "", "Comma-separated list of peer addresses")
	var raftPort = flag.Int("raft-port", 9090, "Raft communication port")
	flag.Parse()

	// Load configuration
	cfg := config.DefaultConfig()
	cfg.Port = *port
	cfg.DataDir = *dataDir
	cfg.NodeID = *nodeId
	cfg.ReplicationEnabled = *replication

	if *peers != "" {
		// Parse peers list
		peersList := strings.Split(*peers, ",")
		cfg.Peers = peersList
	}

	var storage store.Storage
	var err error

	if cfg.ReplicationEnabled {
		// Create replicated storage with Raft
		nodeAddr := fmt.Sprintf("%s:%d", cfg.NodeID, *raftPort)
		log.Printf("DEBUG: nodeAddr=%s, cfg.NodeID=%s, raftPort=%d", nodeAddr, cfg.NodeID, *raftPort)
		storage, err = store.NewReplicatedStore(cfg.DataDir, cfg.NodeID, nodeAddr, cfg.Peers)
		if err != nil {
			log.Fatalf("Failed to initialize replicated storage: %v", err)
		}
		log.Printf("Starting in replicated mode with peers: %v", cfg.Peers)
	} else {
		// Create single-node storage
		storage, err = store.NewLSMStore(cfg.DataDir)
		if err != nil {
			log.Fatalf("Failed to initialize storage: %v", err)
		}
		log.Printf("Starting in single-node mode")
	}
	defer storage.Close()

	// Initialize server
	srv := server.NewHTTPServer(cfg, storage)

	// Start server
	go func() {
		log.Printf("Starting KV store server on port %d", cfg.Port)
		if err := srv.Start(); err != nil {
			log.Fatalf("Server failed to start: %v", err)
		}
	}()

	// Graceful shutdown
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	<-c

	log.Println("Shutting down server...")
	srv.Stop()
	log.Println("Server stopped")
}

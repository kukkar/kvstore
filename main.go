package kvstore

import (
	"flag"
	"kvstore/internal/store"
	"log"
	"os"
	"os/signal"
	"syscall"

	"kvstore/internal/server"

	"kvstore/internal/config"
)

func main() {

	var port = flag.Int("port", 8080, "Server port")
	var dataDir = flag.String("data-dir", "./data", "Data directory")

	flag.Parse()

	// Load configuration
	cfg := config.DefaultConfig()
	cfg.Port = *port
	cfg.DataDir = *dataDir

	storage, err := store.NewLSMStore(cfg.DataDir)
	if err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}

	log.Printf("Starting in single-node mode")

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

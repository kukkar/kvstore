.PHONY: build run test benchmark clean install deps

# Default target
all: build

# Build the main application
build:
	@echo "Building KV store..."
	go mod tidy
	go build -o bin/kvstore ./main.go
	@echo "Build complete: bin/kvstore"

# Build benchmark tool
build-benchmark:
	@echo "Building benchmark tool..."
	go build -o bin/benchmark ./benchmark/main.go
	@echo "Benchmark tool built: bin/benchmark"

# Install dependencies
deps:
	@echo "Installing dependencies..."
	go mod download
	go mod tidy

# Run the server
run: build
	@echo "Starting KV store server..."
	./bin/kvstore -port=8080 -data-dir=./data

# Run tests
test: build
	@echo "Running tests..."
	chmod +x test.sh
	./test.sh

# Run benchmark
benchmark: build build-benchmark
	@echo "Running benchmark..."
	./bin/benchmark

# Start server in background for testing
start-bg: build
	@echo "Starting server in background..."
	./bin/kvstore -port=8080 -data-dir=./data > server.log 2>&1 &
	@echo $$! > server.pid
	@sleep 2

# Stop background server
stop-bg:
	@if [ -f server.pid ]; then \
		kill `cat server.pid` && rm server.pid; \
		echo "Server stopped"; \
	else \
		echo "No server PID file found"; \
	fi

# Run full test suite
test-all: start-bg test benchmark stop-bg

# Clean build artifacts
clean:
	@echo "Cleaning..."
	rm -rf bin/
	rm -rf data/
	rm -f server.log server.pid
	@echo "Clean complete"

# Development setup
dev-setup: deps
	@echo "Setting up development environment..."
	mkdir -p bin data
	@echo "Development setup complete"

# Docker build (if needed)
docker-build:
	@echo "Building Docker image..."
	docker build -t kvstore:latest .

# Show help
help:
	@echo "KV Store Makefile"
	@echo "================="
	@echo ""
	@echo "Available targets:"
	@echo "  build          - Build the main application"
	@echo "  build-benchmark- Build the benchmark tool"
	@echo "  deps           - Install Go dependencies"
	@echo "  run            - Run the server"
	@echo "  test           - Run basic tests"
	@echo "  benchmark      - Run performance benchmarks"
	@echo "  start-bg       - Start server in background"
	@echo "  stop-bg        - Stop background server"
	@echo "  test-all       - Run complete test suite"
	@echo "  clean          - Remove build artifacts"
	@echo "  dev-setup      - Setup development environment"
	@echo "  docker-build   - Build Docker image"
	@echo "  help           - Show this help"

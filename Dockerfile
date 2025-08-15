# Build stage
FROM golang:1.21-alpine AS builder

WORKDIR /app

    # Copy go mod files  
    COPY go.mod ./
    COPY go.su[m] ./
    
    # Download dependencies
    RUN go mod download
    
    # Copy source code
COPY . .

# Build the application
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o kvstore ./main.go

# Final stage
FROM alpine:latest

# Add ca-certificates for HTTPS requests
RUN apk --no-cache add ca-certificates

WORKDIR /root/

# Copy the binary from builder stage
COPY --from=builder /app/kvstore .

# Create data directory
RUN mkdir -p /data

# Expose port
EXPOSE 8080

# Set default environment variables
ENV PORT=8080
ENV DATA_DIR=/data
ENV NODE_ID=docker-node

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD wget --no-verbose --tries=1 --spider http://localhost:8080/health || exit 1

# Run the application
CMD ["./kvstore", "-port=8080", "-data-dir=/data", "-node-id=docker-node"]

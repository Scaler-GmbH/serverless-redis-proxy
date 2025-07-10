# serverless-redis-proxy

This is a Go implementation of a serverless redis proxy server, providing an HTTP interface to Redis with some level of compatibility with webdis.

## Features

- **HTTP Interface to Redis**: Provides a REST-like HTTP interface to Redis
- **Webdis Compatibility**: Compatible with Webdis HTTP Redis interface
- **Multiple Database Support**: Support for Redis database selection (0/, 1/, etc.)
- **Pipeline Commands**: Support for Redis pipeline operations
- **EVALSHA Support**: Support for both Redis Lua scripts and local Go helper scripts
- **Authentication**: Basic HTTP authentication support
- **OpenTelemetry Integration**: Metrics and tracing support with auto-configured Grafana dashboards in local docker environment
- **Connection Pooling**: Efficient Redis connection pooling
- **Security**: Banned dangerous commands for production use
- **Complete Dev Stack**: Integrated Prometheus, Grafana, and OpenTelemetry collector in docker-compose

## Requirements

- Go 1.23 or higher
- For development: Docker and Docker Compose (Orbstack on OSX is recommended)
- Redis server (included in Docker setup)

## Quick Start with Docker

The easiest way to get started is using the included Docker Compose setup:

```bash
# Start the complete stack (Redis, app, Prometheus, Grafana, OpenTelemetry)
make docker-up

# Generate some test traffic
```
for i in {1..20}; do curl -u test: http://localhost:1337/PING; curl -u test: "http://localhost:1337/SET/grafana_fix${i}/value${i}"; curl -u test: "http://localhost:1337/GET/grafana_fix${i}"; done
```

# View logs
make docker-logs-app

# Stop everything
make docker-down
```

**Access Points:**
- **Application**: http://localhost:1337
- **Grafana Dashboard**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9093

## Makefile Commands

### Docker Operations
```bash
# Build and manage Docker stack
make docker-build        # Build Docker image
make docker-up          # Start all services
make docker-down        # Stop all services
make docker-restart     # Restart all services
make docker-status      # Show service status

# Logs and debugging
make docker-logs        # View all logs
make docker-logs-app    # View application logs only
make docker-shell      # Open shell in app container

# Maintenance
make docker-clean       # Clean up Docker resources
make docker-rebuild     # Rebuild and restart everything
```

### Development Commands
```bash
# Building and testing
make build             # Build the application
make build-prod        # Build optimized production binary
make test              # Run all tests
make test-coverage     # Run tests with coverage report
make check             # Run all quality checks (format, vet, test)

# Cross-platform builds
make build-linux       # Build for Linux x86_64
make build-windows     # Build for Windows x86_64
make build-macos       # Build for macOS (Intel and Apple Silicon)
make build-all         # Build for all platforms

# Development tools
make fmt               # Format Go code
make vet               # Run go vet
make lint              # Run staticcheck linter
make dev               # Run with hot reload (requires air)
```

### Utility Commands
```bash
make clean             # Clean build artifacts
make deps              # Download and tidy dependencies
make install           # Install binary to GOPATH/bin
make version           # Show version information
make help              # Show all available commands
```

## Manual Installation & Build

```bash
# Clone and build
go mod tidy
go build -o serverless-redis-proxy .
```

## Configuration

### Environment Variables

- `REDIS_HOST`: Redis server hostname (default: 127.0.0.1)
- `REDIS_PORT`: Redis server port (default: 6379)
- `REDIS_PASSWORD`: Redis password (optional)
- `BASIC_AUTH`: Basic auth password (format: just the password, e.g., "test")
- `OTEL_ENABLE`: Enable OpenTelemetry (set to "true")
- `OTEL_EXPORTER_OTLP_ENDPOINT`: OTLP endpoint for telemetry (e.g., http://otel-collector:4318)
- `OTEL_SERVICE_NAME`: Service name for telemetry (default: serverless-redis-proxy)

### Authentication

The server uses a simplified basic auth format:
- Set `BASIC_AUTH=mypassword` (just the password)
- Clients authenticate with: `curl -u mypassword: http://localhost:1337/...`

Example:
```bash
# Server configuration
BASIC_AUTH=test ./serverless-redis-proxy

# Client request
curl -u test: http://localhost:1337/PING
```

### Command Line Usage

```bash
# Show help
./serverless-redis-proxy --help

# Start on specific port
./serverless-redis-proxy 8080

# With authentication and Redis settings
REDIS_HOST=127.0.0.1 REDIS_PORT=6379 BASIC_AUTH=test ./serverless-redis-proxy
```

## API Usage

Some basic examples:

### GET Requests

```bash
# Basic commands (with authentication)
curl -u test: http://localhost:1337/PING
curl -u test: http://localhost:1337/SET/hello/world
curl -u test: http://localhost:1337/GET/hello

# Database selection
curl -u test: http://localhost:1337/1/SET/mykey/myvalue
curl -u test: http://localhost:1337/1/GET/mykey
```

### POST Requests

```bash
# Raw command in body
curl -u test: -X POST -d 'SET/mykey/myvalue' http://localhost:1337/

# JSON pipeline commands
curl -u test: -X POST \
  -H "Content-Type: application/json" \
  -d '[["SET", "key1", "value1"], ["GET", "key1"], ["INCR", "counter"]]' \
  http://localhost:1337/0/PIPELINE
```

### EVALSHA with Go Scripts

```bash
# CheckUserSets script
curl -u test: http://localhost:1337/EVALSHA/931c1c2f8694f9133c3b93929d3b1eb0ded545eb/unused/userid/set1/set2

# SetSessionWithExpiration script
curl -u test: http://localhost:1337/EVALSHA/bbad9574eb9807643d01af7edaa8581a4bc2daea/unused/sessionid/key1/value1/key2/value2/3600
```

## Monitoring and Observability

### Grafana Dashboard

The Docker setup includes an auto-configured Grafana dashboard with:

- **📈 Total HTTP Requests & Redis Commands** (real-time counters)
- **⚡ Request & Command Rate Charts** (time series)
- **⚠️ Error Tracking** (with color-coded thresholds)
- **🔄 Auto-refresh** every 5 seconds

**Access:** http://localhost:3000 (admin/admin)
**Dashboard:** "serverless-redis-proxy Metrics" http://localhost:3000/d/serverless-redis-proxy/serverless-redis-proxy-metrics?orgId=1&from=now-5m&to=now&timezone=browser&refresh=5s 

### Metrics Available

- `serverless_redis_proxy_serverless_redis_proxy_http_requests_total`
- `serverless_redis_proxy_serverless_redis_proxy_redis_commands_total`
- `serverless_redis_proxy_serverless_redis_proxy_errors_total`

### Prometheus Queries

```bash
# Check metrics directly
curl "http://localhost:9093/api/v1/query?query=serverless_redis_proxy_serverless_redis_proxy_http_requests_total"

# Get request rate
curl "http://localhost:9093/api/v1/query?query=rate(serverless_redis_proxy_serverless_redis_proxy_http_requests_total[5m])"
```

## Testing

### Automated Testing

```bash
# Run all tests
make test

# Run tests with coverage
make test-coverage

# Run tests in short mode
make test-short
```

### Manual Testing

```bash
# Start the stack
make docker-up

# Test basic functionality
curl -u test: http://localhost:1337/PING
curl -u test: http://localhost:1337/SET/test/value
curl -u test: http://localhost:1337/GET/test

# Generate traffic for metrics
for i in {1..100}; do curl -u test: http://localhost:1337/PING; done

# Check Grafana dashboard at http://localhost:3000
```

### Test Requirements

- Redis server running on localhost:6379 (automatically provided by Docker)
- No authentication required for unit tests

## Development

### Project Structure

```
/
├── main.go                    # Entry point
├── Dockerfile                 # Multi-stage Docker build
├── docker-compose.yml         # Complete monitoring stack
├── Makefile                   # Comprehensive build system
├── pkg/
│   ├── auth/                 # Authentication middleware
│   ├── handlers/             # HTTP request handlers
│   ├── redis/                # Redis connection and commands
│   ├── scripts/              # EVALSHA script implementations
│   └── telemetry/            # OpenTelemetry integration
├── tests/                    # Test files
├── grafana/                  # Grafana provisioning
│   └── provisioning/
│       ├── datasources/      # Auto-configured Prometheus
│       └── dashboards/       # Pre-built dashboards
├── otel-collector-config.yaml # OpenTelemetry configuration
├── prometheus.yml            # Prometheus configuration
├── go.mod                    # Go module definition
└── README.md                 # This file
```

### Development Workflow

```bash
# Start development environment
make dev                      # Hot reload (requires air)

# Code quality
make fmt                      # Format code
make vet                      # Check for issues
make lint                     # Run linter
make check                    # Run all checks + tests

# Build and test
make build                    # Build binary
make test                     # Run tests
make test-coverage           # Generate coverage report
```

### Adding New Scripts

To add a new EVALSHA script:

1. Create a new Go file in `pkg/scripts/`
2. Implement the script function with signature: 
   ```go
   func(ctx context.Context, pool *redis.ConnectionPool, dbNumber int, args []interface{}) (interface{}, error)
   ```
3. Register the script in `pkg/scripts/manager.go`

### Production Deployment

```bash
# Build optimized binary
make build-prod

# Cross-compilation
make build-linux              # For Linux deployment
make build-windows            # For Windows deployment
make build-macos              # For macOS deployment
make build-all                # All platforms

# Docker production build
make docker-build
```

## Performance

The Go version provides significant performance improvements:

- **Concurrency**: Better handling of concurrent requests
- **Memory Usage**: Lower memory footprint
- **Startup Time**: Faster startup time
- **Connection Pooling**: Efficient Redis connection management with go-redis

## Security

Security features and restrictions:

- **Banned Commands**: Dangerous commands (FLUSHDB, FLUSHALL, KEYS, etc.) are blocked
- **Basic Authentication**: Simple password-based authentication
- **Input Sanitization**: All commands are sanitized and validated
- **Non-root Container**: Docker container runs as non-root user
- **Health Checks**: Built-in health monitoring

## Troubleshooting

### Common Issues

```bash
# Check service status
make docker-status

# View application logs
make docker-logs-app

# Restart specific service
make docker-restart-app

# Clean up and restart
make docker-clean
make docker-up
```

### Port Conflicts

If you encounter port conflicts:
- Application: http://localhost:1337
- Grafana: http://localhost:3000
- Prometheus: http://localhost:9093
- Redis: localhost:6380 (mapped to avoid conflicts)

### Authentication Issues

```bash
# Correct authentication format
curl -u test: http://localhost:1337/PING

# NOT this (common mistake)
curl -u test:test http://localhost:1337/PING
```


## License

MIT
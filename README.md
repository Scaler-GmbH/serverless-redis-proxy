# serverless-redis-proxy

This is a Go implementation of a serverless redis proxy server, providing an HTTP interface to Redis with some level of compatibility with webdis.

## Features

- **HTTP Interface to Redis**: Provides a REST-like HTTP interface to Redis
- **Webdis Compatibility**: Compatible with Webdis HTTP Redis interface
- **Dragonfly Cluster Support**: Transparent HTTP access to a multi-master Dragonfly cluster
- **Database Compatibility**: Standalone/emulated modes preserve logical databases; cluster mode can collapse legacy database paths onto database 0 or namespace them with automatic `db<N>:` key prefixes
- **Pipeline Commands**: Support for Redis pipeline operations
- **Atomic Transactions**: Same-slot `WATCH`/`MULTI`/`EXEC` in one HTTP request
- **Transparent Fan-out**: Cross-slot `MGET`, `MSET`, `DEL`, `UNLINK`, `EXISTS`, and `TOUCH`
- **Failure Ride-through**: MOVED/READONLY/LOADING handling with at-most-once write safety
- **Allowlisted EVALSHA Support**: Operator-provisioned Lua and local Go helpers; arbitrary Lua is blocked
- **Authentication**: Basic HTTP authentication support
- **OpenTelemetry Integration**: Metrics and tracing support with auto-configured Grafana dashboards in local docker environment
- **Connection Pooling**: Efficient Redis connection pooling
- **Security**: Banned dangerous commands for production use
- **Complete Dev Stack**: Integrated Prometheus, Grafana, and OpenTelemetry collector in docker-compose

## Dragonfly cluster mode

The proxy exposes one stable HTTP endpoint while speaking RESP2 to every Dragonfly
master. Dragonfly remains the routing authority through `CLUSTER SLOTS` and `MOVED`;
the proprietary control plane is not on the data path. Seed addresses are configured
at deployment and the last-good master set is persisted for cold-start recovery.

```sh
REDIS_MODE=cluster \
REDIS_SEEDS=10.0.0.11:6379,10.0.0.12:6379,10.0.0.13:6379 \
REDIS_TOPOLOGY_CACHE=/var/lib/redis-proxy/topology.json \
BASIC_AUTH_CREDENTIALS=app:replace-me \
./serverless-redis-proxy
```

Important semantics:

- Real cluster mode has one keyspace. By default, every database path is accepted and
  mapped to database `0` for legacy-client compatibility. There is no logical separation:
  `/0/SET/key/a` and `/7/SET/key/b` address the same key. Collapsed requests include
  `X-Proxy-Database-Collapsed: true`, and `SELECT <db>` is accepted as a no-op. Set
  `CLUSTER_COLLAPSE_DATABASES=false` to reject non-zero database paths with HTTP 400
  and reject `SELECT` instead.
- Alternatively, set `CLUSTER_PREFIX_DATABASES=true` to restore logical separation by
  auto-prefixing keys: `/4/SET/mykey/v` stores backend key `db4:mykey` on database 0.
  Database 0 stays unprefixed for backwards compatibility. The prefix is applied to
  every key position (including pipelines, transactions, `WATCH` keys, and `EVALSHA`
  key arguments) and stripped from `SCAN` and `RANDOMKEY` results; `SCAN` on database
  0 hides other databases' prefixed keys. Prefixed requests include
  `X-Proxy-Database-Prefixed: true`, and `SELECT <db>` remains a no-op (the namespace
  always comes from the URL path). Prefixing supersedes `CLUSTER_COLLAPSE_DATABASES`.
  Caveats: `DBSIZE` and `INFO` stay cluster-global across all namespaces, and keys
  without client hash tags land on different slots per database, so multi-key
  atomicity still requires shared hash tags (`db4:{user}:a` hashes on `user`).
- Cross-slot fan-out is transparent but non-atomic. Commands whose correctness depends
  on atomicity (`MSETNX`, `RENAME`, `COPY`, `SMOVE`, store-style set/zset operations)
  remain same-slot only.
- Non-idempotent writes are not retried after an unknown network outcome. The proxy
  returns HTTP 504 with `X-Proxy-Outcome: unknown` instead of risking duplicate writes.
- `MOVED`, `READONLY`, `LOADING`, and Dragonfly's untyped
  `ERR Cluster is not yet configured` are handled internally.
- Global pub/sub is unavailable in Dragonfly cluster mode. `SPUBLISH` is supported;
  subscribe-side sharded pub/sub and blocking commands require a streaming HTTP API
  and are deliberately rejected.
- Arbitrary Lua bodies are rejected. Only registered `EVALSHA` helpers are accepted,
  preventing scripts from forging a `MOVED` reply to an attacker-controlled host.
- `SCAN` uses a proxy cursor that pins each Dragonfly cursor to its issuing node,
  filters keys by current slot ownership, and tolerates empty pages.
- `DBSIZE` is approximate during slot migration because source and target temporarily
  hold the same keys.

### Same-slot transaction API

```sh
curl -u app:replace-me -H 'Content-Type: application/json' \
  -d '{
    "watch": ["{account:1}:version"],
    "commands": [
      {"command":"SET","args":["{account:1}:name","Ada"]},
      {"command":"INCR","args":["{account:1}:version"]}
    ]
  }' http://localhost:1337/0/TRANSACTION
```

The aggregate of watched and queued keys must hash to one slot. Commands that would
silently weaken Dragonfly transaction atomicity are rejected before dispatch.

### Configuration

- `REDIS_MODE`: `cluster`, `emulated`, or `standalone` (default).
- `REDIS_SEEDS`: comma-separated cluster bootstrap addresses.
- `REDIS_TOPOLOGY_CACHE`: writable last-good seed cache.
- `CLUSTER_COLLAPSE_DATABASES`: map non-zero database paths to database `0` in cluster
  mode (default `true`); set to `false` for strict HTTP 400 rejection.
- `CLUSTER_PREFIX_DATABASES`: namespace non-zero database paths onto database `0`
  with automatic `db<N>:` key prefixes in cluster mode (default `false`); supersedes
  `CLUSTER_COLLAPSE_DATABASES` when enabled.
- `REDIS_PASSWORD`: Dragonfly password.
- `REDIS_TLS`, `REDIS_TLS_SERVER_NAME`, `REDIS_TLS_CA_FILE`,
  `REDIS_TLS_CERT_FILE`, `REDIS_TLS_KEY_FILE`: optional backend TLS/mTLS.
- `RIDE_THROUGH_SECONDS`: failover retry budget (default 90).
- `REDIS_REQUEST_TIMEOUT_SECONDS`: backend command timeout (default 45).
- `MAX_INFLIGHT`, `MAX_PIPELINE_COMMANDS`, `MAX_REQUEST_BODY_BYTES`: load limits.
- `MAX_QUEUE`, `BACKPRESSURE_QUEUE_TIMEOUT_MS`: bounded overload queue.
- `BASIC_AUTH_CREDENTIALS`: comma-separated `id:secret` credentials.
- `BASIC_AUTH_POLICIES`: optional `id=GET|SET;admin=*` command policy.
- `AUTH_REQUESTS_PER_SECOND`: optional per-credential rate limit.
- `TLS_CERT_FILE`, `TLS_KEY_FILE`: optional direct HTTPS; otherwise terminate TLS at ingress.
- `CP_DISCOVERY`: optional control-plane bootstrap, disabled by default and never
  required while serving traffic.

`GET /healthz` reports process liveness and `GET /readyz` reports backend readiness;
neither endpoint exposes credentials.

### Local three-node cluster

```sh
make cluster-up
make cluster-test
make cluster-down
```

This starts three Dragonfly masters in real `--cluster_mode=yes`, pushes a
`DFLYCLUSTER CONFIG` over their admin listeners, and runs the proxy at port `1338`.

Use `make emulated-up emulated-test` to verify logical databases and global pub/sub
against Dragonfly's distinct `--cluster_mode=emulated`.

### Recovery SLO measurement

`make proxy-rto` continuously exercises the HTTP endpoint and emits a
`client-rto.json`-compatible report. To gate a Barestack control-plane scenario:

```sh
CONTROL_PLANE_DIR=/path/to/dragonfly-cluster \
SCENARIO=F4 BUDGET=0s DURATION=120s \
make barestack-chaos-gate

CONTROL_PLANE_DIR=/path/to/dragonfly-cluster \
SCENARIO=I2 BUDGET=30s DURATION=120s \
make barestack-chaos-gate
```

The gate starts proxy traffic before fault injection and fails when the observed
client error window exceeds the supplied budget.

## Requirements

- Go 1.26 or higher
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

- `REDIS_MODE`: Use `standalone` (default), `emulated`, or `cluster`
- `REDIS_HOST`: Redis server hostname (default: 127.0.0.1)
- `REDIS_PORT`: Redis server port (default: 6379)
- `REDIS_SEEDS`: Required cluster bootstrap addresses when `REDIS_MODE=cluster`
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

Operator-managed Lua scripts can instead be placed in `REDIS_SCRIPT_DIR` as
`*.lua`. Their SHA-1 is registered at startup and preloaded on every master.
Clients must call `EVALSHA <sha> <numkeys> ...` with at least one declared key;
scripts using `allow-undeclared-keys` are rejected at startup.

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
# Makefile for serverless-redis-proxy Go project

# Variables
BINARY_NAME=serverless-redis-proxy
BINARY_PATH=./$(BINARY_NAME)
MAIN_FILE=.
TEST_PATH=./tests/...
COVERAGE_FILE=coverage.out
DOCKER_COMPOSE_FILE=docker-compose.yml

# Default target
.DEFAULT_GOAL := help

# Build the application
.PHONY: build
build: ## Build the application binary
	@echo "Building $(BINARY_NAME)..."
	go build -o $(BINARY_NAME) $(MAIN_FILE)
	@echo "Build complete: $(BINARY_PATH)"

# Build with optimizations for production
.PHONY: build-prod
build-prod: ## Build optimized production binary
	@echo "Building production $(BINARY_NAME)..."
	go build -ldflags="-s -w" -o $(BINARY_NAME) $(MAIN_FILE)
	@echo "Production build complete: $(BINARY_PATH)"

# Run tests
.PHONY: test
test: ## Run all tests
	@echo "Running tests..."
	go test -v $(TEST_PATH)

# Run tests with coverage
.PHONY: test-coverage
test-coverage: ## Run tests with coverage report
	@echo "Running tests with coverage..."
	go test -v -coverprofile=$(COVERAGE_FILE) $(TEST_PATH)
	go tool cover -html=$(COVERAGE_FILE) -o coverage.html
	@echo "Coverage report generated: coverage.html"

# Run tests in short mode (faster)
.PHONY: test-short
test-short: ## Run tests in short mode
	@echo "Running tests (short mode)..."
	go test -short $(TEST_PATH)

# Clean build artifacts
.PHONY: clean
clean: ## Clean build artifacts and temporary files
	@echo "Cleaning build artifacts..."
	rm -f $(BINARY_NAME)
	rm -f $(COVERAGE_FILE)
	rm -f coverage.html
	go clean
	@echo "Clean complete"

# Run the application with default settings
.PHONY: run
run: build ## Build and run the application with default settings
	@echo "Starting $(BINARY_NAME) on port 1337..."
	./$(BINARY_NAME)

# Run the application with custom port
.PHONY: run-port
run-port: build ## Build and run the application on specified port (usage: make run-port PORT=8080)
	@echo "Starting $(BINARY_NAME) on port $(PORT)..."
	./$(BINARY_NAME) $(PORT)

# Run with Redis authentication
.PHONY: run-auth
run-auth: build ## Run with Redis and basic authentication
	@echo "Starting $(BINARY_NAME) with authentication..."
	REDIS_HOST=127.0.0.1 REDIS_PORT=6379 BASIC_AUTH=test ./$(BINARY_NAME)

# Download dependencies
.PHONY: deps
deps: ## Download and tidy dependencies
	@echo "Downloading dependencies..."
	go mod download
	go mod tidy
	@echo "Dependencies updated"

# Format code
.PHONY: fmt
fmt: ## Format Go code
	@echo "Formatting code..."
	go fmt ./...
	@echo "Code formatted"

# Vet code for issues
.PHONY: vet
vet: ## Run go vet to check for issues
	@echo "Vetting code..."
	go vet ./...
	@echo "Vet complete"

# Run staticcheck if available
.PHONY: lint
lint: ## Run staticcheck linter (requires: go install honnef.co/go/tools/cmd/staticcheck@latest)
	@echo "Running staticcheck..."
	@command -v staticcheck >/dev/null 2>&1 || { echo "staticcheck not found. Install with: go install honnef.co/go/tools/cmd/staticcheck@latest"; exit 1; }
	staticcheck ./...
	@echo "Lint complete"

# Run all quality checks
.PHONY: check
check: fmt vet test ## Run all quality checks (format, vet, test)
	@echo "All quality checks passed"

# Cross-compile for different platforms
.PHONY: build-linux
build-linux: ## Build for Linux x86_64
	@echo "Building for Linux x86_64..."
	GOOS=linux GOARCH=amd64 go build -ldflags="-s -w" -o $(BINARY_NAME)-linux $(MAIN_FILE)
	@echo "Linux build complete: $(BINARY_NAME)-linux"

.PHONY: build-windows
build-windows: ## Build for Windows x86_64
	@echo "Building for Windows x86_64..."
	GOOS=windows GOARCH=amd64 go build -ldflags="-s -w" -o $(BINARY_NAME).exe $(MAIN_FILE)
	@echo "Windows build complete: $(BINARY_NAME).exe"

.PHONY: build-macos
build-macos: ## Build for macOS (Intel and Apple Silicon)
	@echo "Building for macOS Intel..."
	GOOS=darwin GOARCH=amd64 go build -ldflags="-s -w" -o $(BINARY_NAME)-macos-intel $(MAIN_FILE)
	@echo "Building for macOS Apple Silicon..."
	GOOS=darwin GOARCH=arm64 go build -ldflags="-s -w" -o $(BINARY_NAME)-macos-arm $(MAIN_FILE)
	@echo "macOS builds complete"

.PHONY: build-all
build-all: build-linux build-windows build-macos ## Build for all platforms
	@echo "All platform builds complete"

# Development server with hot reload (requires air: go install github.com/cosmtrek/air@latest)
.PHONY: dev
dev: ## Run development server with hot reload (requires air)
	@command -v air >/dev/null 2>&1 || { echo "air not found. Install with: go install github.com/cosmtrek/air@latest"; exit 1; }
	air

# Install the binary to GOPATH/bin
.PHONY: install
install: ## Install the binary to GOPATH/bin
	@echo "Installing $(BINARY_NAME)..."
	go install $(MAIN_FILE)
	@echo "Installation complete"

# Show application version and build info
.PHONY: version
version: build ## Show version information
	@echo "Application: $(BINARY_NAME)"
	@echo "Go version: $(shell go version)"
	@echo "Binary size: $(shell ls -lh $(BINARY_NAME) | awk '{print $$5}')"

# Benchmark tests
.PHONY: bench
bench: ## Run benchmark tests
	@echo "Running benchmarks..."
	go test -bench=. -benchmem $(TEST_PATH)

# Generate documentation
.PHONY: docs
docs: ## Generate documentation
	@echo "Generating documentation..."
	godoc -http=:6060 &
	@echo "Documentation server started at http://localhost:6060"

# Docker Compose commands
.PHONY: docker-build
docker-build: ## Build Docker image
	@echo "Building Docker image..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) build

.PHONY: docker-up
docker-up: ## Start all services with Docker Compose
	@echo "Starting all services..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) up -d
	@echo "Services started. Access the application at http://localhost:1337"
	@echo "Grafana available at http://localhost:3000 (admin/admin)"
	@echo "Prometheus available at http://localhost:9093"

.PHONY: docker-down
docker-down: ## Stop all services
	@echo "Stopping all services..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) down
	@echo "Services stopped"

.PHONY: docker-logs
docker-logs: ## View logs from all services
	docker-compose -f $(DOCKER_COMPOSE_FILE) logs -f

.PHONY: docker-logs-app
docker-logs-app: ## View logs from the application only
	docker-compose -f $(DOCKER_COMPOSE_FILE) logs -f serverless-redis-proxy

.PHONY: docker-status
docker-status: ## Show status of all services
	docker-compose -f $(DOCKER_COMPOSE_FILE) ps

.PHONY: docker-restart
docker-restart: ## Restart all services
	@echo "Restarting all services..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) restart
	@echo "Services restarted"

.PHONY: docker-restart-app
docker-restart-app: ## Restart only the application
	@echo "Restarting application..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) restart serverless-redis-proxy
	@echo "Application restarted"

.PHONY: docker-shell
docker-shell: ## Open shell in the application container
	docker-compose -f $(DOCKER_COMPOSE_FILE) exec serverless-redis-proxy sh

.PHONY: docker-clean
docker-clean: ## Clean up Docker resources
	@echo "Cleaning up Docker resources..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) down --volumes --remove-orphans
	docker system prune -f
	@echo "Docker cleanup complete"

.PHONY: docker-rebuild
docker-rebuild: ## Rebuild and restart all services
	@echo "Rebuilding and restarting all services..."
	docker-compose -f $(DOCKER_COMPOSE_FILE) down
	docker-compose -f $(DOCKER_COMPOSE_FILE) build --no-cache
	docker-compose -f $(DOCKER_COMPOSE_FILE) up -d
	@echo "Rebuild and restart complete"

.PHONY: cluster-up
cluster-up: ## Start a three-master Dragonfly cluster and proxy
	docker compose -f docker-compose.cluster.yml up -d --build

.PHONY: cluster-down
cluster-down: ## Stop the Dragonfly cluster test harness
	docker compose -f docker-compose.cluster.yml down --volumes --remove-orphans

.PHONY: cluster-test
cluster-test: ## Run cluster conformance smoke tests
	./scripts/cluster-smoke-test.sh

.PHONY: emulated-up
emulated-up: ## Start Dragonfly emulated mode and a proxy
	docker compose -f docker-compose.emulated.yml up -d --build

.PHONY: emulated-test
emulated-test: ## Run Dragonfly emulated-mode compatibility tests
	./scripts/emulated-smoke-test.sh

.PHONY: emulated-down
emulated-down: ## Stop the Dragonfly emulated-mode harness
	docker compose -f docker-compose.emulated.yml down --volumes --remove-orphans

.PHONY: proxy-rto
proxy-rto: ## Measure client-visible RTO through the HTTP proxy
	go run ./cmd/proxy-rto -url "$${PROXY_URL:-http://localhost:1338}" -auth "$${PROXY_AUTH:-test:}" -duration "$${DURATION:-60s}" -ops "$${OPS:-100}" -budget "$${BUDGET:-0s}"

.PHONY: barestack-chaos-gate
barestack-chaos-gate: ## Run a Barestack chaos scenario while measuring proxy client RTO
	SCENARIO="$(SCENARIO)" ./scripts/barestack-chaos-gate.sh

# Security scan (requires gosec: go install github.com/securego/gosec/v2/cmd/gosec@latest)
.PHONY: security
security: ## Run security scan with gosec
	@command -v gosec >/dev/null 2>&1 || { echo "gosec not found. Install with: go install github.com/securego/gosec/v2/cmd/gosec@latest"; exit 1; }
	gosec ./...

# Help target - shows all available targets
.PHONY: help
help: ## Show this help message
	@echo "Available targets:"
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo ""
	@echo "Examples:"
	@echo "  make build           # Build the application"
	@echo "  make test            # Run all tests"
	@echo "  make docker-up       # Start full stack with Docker"
	@echo "  make docker-logs-app # View application logs"
	@echo "  make check           # Run all quality checks" 
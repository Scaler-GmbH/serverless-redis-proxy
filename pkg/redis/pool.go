package redis

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// ConnectionPool manages Redis client creation and caching
type ConnectionPool struct {
	redisAuth string
	redisHost string
	redisPort int
	clients   map[int]*redis.Client
	mu        sync.RWMutex
}

// NewConnectionPool creates a new Redis connection pool
func NewConnectionPool() (*ConnectionPool, error) {
	redisAuth := os.Getenv("REDIS_PASSWORD")
	redisHost := os.Getenv("REDIS_HOST")
	if redisHost == "" {
		redisHost = "127.0.0.1"
	}

	redisPortStr := os.Getenv("REDIS_PORT")
	if redisPortStr == "" {
		redisPortStr = "6379"
	}

	redisPort, err := strconv.Atoi(redisPortStr)
	if err != nil {
		return nil, fmt.Errorf("invalid REDIS_PORT: %w", err)
	}

	return &ConnectionPool{
		redisAuth: redisAuth,
		redisHost: redisHost,
		redisPort: redisPort,
		clients:   make(map[int]*redis.Client),
	}, nil
}

// GetClient returns a cached Redis client for the specified database
// Creates and caches new clients as needed
func (p *ConnectionPool) GetClient(dbNumber int) *redis.Client {
	// Try to get existing client with read lock
	p.mu.RLock()
	if client, exists := p.clients[dbNumber]; exists {
		p.mu.RUnlock()
		return client
	}
	p.mu.RUnlock()

	// Need to create new client, get write lock
	p.mu.Lock()
	defer p.mu.Unlock()

	// Double-check in case another goroutine created it
	if client, exists := p.clients[dbNumber]; exists {
		return client
	}

	// Create new client with proper pooling configuration
	opts := &redis.Options{
		Addr:         fmt.Sprintf("%s:%d", p.redisHost, p.redisPort),
		DB:           dbNumber,
		PoolSize:     20, // Increased pool size for better concurrency
		MinIdleConns: 5,  // Keep more idle connections ready
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		PoolTimeout:  10 * time.Second, // Timeout when getting connection from pool
	}

	if p.redisAuth != "" {
		opts.Password = p.redisAuth
	}

	client := redis.NewClient(opts)
	p.clients[dbNumber] = client
	return client
}

// Close closes all cached Redis clients
func (p *ConnectionPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var lastErr error
	for dbNumber, client := range p.clients {
		if err := client.Close(); err != nil {
			lastErr = err
		}
		delete(p.clients, dbNumber)
	}
	return lastErr
}

// BannedCommands contains the list of banned Redis commands
var BannedCommands = map[string]bool{
	"flushdb":           true,
	"flushall":          true,
	"dump":              true,
	"configset":         true,
	"config":            true,
	"slaveof":           true,
	"slaveofnoone":      true,
	"replicaof":         true,
	"replicaofnoone":    true,
	"modulelist":        true,
	"moduleload":        true,
	"moduleunload":      true,
	"monitor":           true,
	"memorydoctor":      true,
	"memoryhelp":        true,
	"memorymallocstats": true,
	"memorypurge":       true,
	"memorystats":       true,
	"memoryusage":       true,
	"shutdown":          true,
	"save":              true,
	"slowlog":           true,
	"sync":              true,
	"scriptdebug":       true,
	"scriptflush":       true,
	"scriptkill":        true,
	"scriptload":        true,
	"scriptexists":      true,
	"bgsave":            true,
	"bgrewriteaof":      true,
	"keys":              true,
}

// IsCommandBanned checks if a command is banned
func IsCommandBanned(command string) bool {
	return BannedCommands[strings.ToLower(command)]
}

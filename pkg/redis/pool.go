package redis

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// ConnectionPool manages Redis client creation
type ConnectionPool struct {
	redisAuth string
	redisHost string
	redisPort int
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
	}, nil
}

// GetClient returns a Redis client for the specified database
// Each client has its own built-in connection pooling
func (p *ConnectionPool) GetClient(dbNumber int) *redis.Client {
	opts := &redis.Options{
		Addr:         fmt.Sprintf("%s:%d", p.redisHost, p.redisPort),
		DB:           dbNumber,
		PoolSize:     10, // Built-in connection pooling
		MinIdleConns: 2,  // Keep some idle connections
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		PoolTimeout:  10 * time.Second, // Timeout when getting connection from pool
	}

	if p.redisAuth != "" {
		opts.Password = p.redisAuth
	}

	return redis.NewClient(opts)
}

// Close is a no-op since we're not caching clients
func (p *ConnectionPool) Close() error {
	return nil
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

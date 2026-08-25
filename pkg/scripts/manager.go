package scripts

import (
	"context"
	"fmt"
	"strconv"

	"serverless-redis-proxy/pkg/redis"
)

// ScriptFunction represents a script function that can be executed
type ScriptFunction func(ctx context.Context, pool *redis.ConnectionPool, dbNumber int, args []interface{}) (interface{}, error)

// scriptRegistry holds all registered scripts
var scriptRegistry = make(map[string]ScriptFunction)

// RegisterScript registers a script function with a given hash
func RegisterScript(hash string, fn ScriptFunction) {
	scriptRegistry[hash] = fn
}

// ExecuteScript executes a script by its hash
func ExecuteScript(ctx context.Context, pool *redis.ConnectionPool, scriptHash string, dbNumber int, args []interface{}) (interface{}, bool, error) {
	if fn, exists := scriptRegistry[scriptHash]; exists {
		// In prefix mode the original database number is kept so the nested
		// ExecuteCommand/ExecutePipeline calls apply the db<N>: prefix.
		collapsed := pool.CollapseDatabases() && dbNumber != 0
		if collapsed {
			dbNumber = 0
		}
		result, err := fn(ctx, pool, dbNumber, args)
		return result, collapsed, err
	}
	return nil, false, fmt.Errorf("script %s not found", scriptHash)
}

// Helper function to convert args to strings
func ArgsToStrings(args []interface{}) []string {
	result := make([]string, len(args))
	for i, arg := range args {
		switch v := arg.(type) {
		case string:
			result[i] = v
		case int:
			result[i] = strconv.Itoa(v)
		case int64:
			result[i] = strconv.FormatInt(v, 10)
		case float64:
			result[i] = strconv.FormatFloat(v, 'f', -1, 64)
		default:
			result[i] = fmt.Sprintf("%v", v)
		}
	}
	return result
}

// Helper function to convert string to int
func StringToInt(s string) (int, error) {
	return strconv.Atoi(s)
}

// Helper function to execute pipeline commands with simplified client handling
func ExecutePipeline(ctx context.Context, pool *redis.ConnectionPool, dbNumber int, commands []redis.PipelineCommand) (*redis.CommandResult, error) {
	result := pool.ExecutePipeline(ctx, dbNumber, commands)
	return result, nil
}

// Register all scripts
func init() {
	RegisterScript("931c1c2f8694f9133c3b93929d3b1eb0ded545eb", CheckUserSets)
	RegisterScript("bbad9574eb9807643d01af7edaa8581a4bc2daea", SetSessionWithExpiration)
}

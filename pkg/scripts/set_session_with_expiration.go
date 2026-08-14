package scripts

import (
	"context"
	"fmt"

	"serverless-redis-proxy/pkg/redis"
)

// SetSessionWithExpiration sets session data with expiration time using pipeline commands.
// This is the Go equivalent of scripts/bbad9574eb9807643d01af7edaa8581a4bc2daea.js
//
// Args:
//   - args[0] is typically unused (reserved for script name in Lua compatibility)
//   - args[1] is the session ID (Redis key)
//   - args[2...n-1] are key-value pairs to set in the hash
//   - args[n] is the expiration time in seconds (last argument)
//
// Returns: "OK" on success
func SetSessionWithExpiration(ctx context.Context, pool *redis.ConnectionPool, dbNumber int, args []interface{}) (interface{}, error) {
	// Validate input - need at least sessionId and expiration time
	if len(args) < 3 {
		return nil, fmt.Errorf("required arguments: <session_id> [key1 value1 key2 value2 ...] <expiration_time>")
	}

	// Convert arguments to strings
	stringArgs := ArgsToStrings(args)

	sessionID := stringArgs[1]                   // Session ID (Redis key)
	keyValuePairs := stringArgs[2 : len(args)-1] // Key-value pairs (excluding last argument)
	expirationTime := stringArgs[len(args)-1]    // Expiration time (last argument)

	// Validate expiration time
	if _, err := StringToInt(expirationTime); err != nil {
		return nil, fmt.Errorf("invalid expiration time: %s", expirationTime)
	}

	// Create pipeline commands
	commands := make([]redis.PipelineCommand, 0, 2)

	// If we have key-value pairs to set
	if len(keyValuePairs) > 0 {
		// Convert key-value pairs to interface{} slice
		hsetArgs := make([]interface{}, len(keyValuePairs)+1)
		hsetArgs[0] = sessionID
		for i, pair := range keyValuePairs {
			hsetArgs[i+1] = pair
		}

		commands = append(commands, redis.PipelineCommand{
			Command: "hset",
			Args:    hsetArgs,
		})
	}

	// Always add expire command
	commands = append(commands, redis.PipelineCommand{
		Command: "expire",
		Args:    []interface{}{sessionID, expirationTime},
	})

	// Execute atomically on the single slot/master that owns the session key.
	result := pool.ExecuteTransaction(ctx, dbNumber, redis.TransactionRequest{Commands: commands})

	// Check if pipeline was successful
	if !result.Success {
		return nil, fmt.Errorf("operation failed: %s", result.Error)
	}

	// Check individual command results for errors
	if responses, ok := result.Result.([]interface{}); ok {
		for i, response := range responses {
			if respMap, ok := response.(map[string]interface{}); ok {
				if errorMsg, exists := respMap["error"]; exists {
					return nil, fmt.Errorf("command %d failed: %v", i, errorMsg)
				}
			}
		}
	}

	return "OK", nil
}

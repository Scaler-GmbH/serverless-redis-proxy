package scripts

import (
	"context"
	"fmt"

	"serverless-redis-proxy/pkg/redis"
)

// CheckUserSets checks which Redis sets contain a specific user ID using pipelined SISMEMBER commands.
// This is the Go equivalent of scripts/931c1c2f8694f9133c3b93929d3b1eb0ded545eb.js
//
// Args:
//   - args[0] is typically unused (reserved for script name in Lua compatibility)
//   - args[1] is the user ID to check
//   - args[2...n] are the set names to check for membership
//
// Returns: Array of set names where the user ID is a member
func CheckUserSets(ctx context.Context, pool *redis.ConnectionPool, dbNumber int, args []interface{}) (interface{}, error) {
	// Validate input
	if len(args) < 2 {
		return nil, fmt.Errorf("required arguments: <user_id> <set_1> <set_2> ...")
	}

	// Convert arguments to strings
	stringArgs := ArgsToStrings(args)

	userID := stringArgs[1] // First argument is the user_id (KEYS[1] in Lua)
	sets := stringArgs[2:]  // Remaining arguments are the sets to check

	if len(sets) == 0 {
		return []string{}, nil
	}

	// Pipeline all SISMEMBER commands
	commands := make([]redis.PipelineCommand, len(sets))
	for i, set := range sets {
		commands[i] = redis.PipelineCommand{
			Command: "sismember",
			Args:    []interface{}{set, userID},
		}
	}

	// Execute pipeline
	result, err := ExecutePipeline(ctx, pool, dbNumber, commands)
	if err != nil {
		return nil, fmt.Errorf("pipeline execution failed: %w", err)
	}

	if !result.Success {
		return nil, fmt.Errorf("pipeline failed: %s", result.Error)
	}

	// Process pipeline responses
	resultSets := make([]string, 0, len(sets))

	if responses, ok := result.Result.([]interface{}); ok {
		for i, response := range responses {
			if i >= len(sets) {
				break
			}

			// Check if this is a successful response with result = 1
			if respMap, ok := response.(map[string]interface{}); ok {
				if resultVal, exists := respMap["result"]; exists {
					// Check if the result is 1 (member exists)
					if resultVal == int64(1) || resultVal == 1 {
						resultSets = append(resultSets, sets[i])
					}
				}
			}
		}
	}

	// Return just the result array to match Lua script behavior
	return resultSets, nil
}

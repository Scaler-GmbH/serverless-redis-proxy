package redis

import (
	"context"
	"fmt"
	"strings"

	"github.com/redis/go-redis/v9"
)

// CommandResult represents the result of a Redis command execution
type CommandResult struct {
	Success bool        `json:"success"`
	Result  interface{} `json:"result"`
	Error   string      `json:"error,omitempty"`
	Status  int         `json:"status"`
}

// PipelineCommand represents a single command in a pipeline
type PipelineCommand struct {
	Command string        `json:"command"`
	Args    []interface{} `json:"args"`
}

// ExecuteCommand executes a Redis command
func (p *ConnectionPool) ExecuteCommand(ctx context.Context, command string, dbNumber int, args ...interface{}) *CommandResult {
	// Check if command is banned
	if IsCommandBanned(command) {
		return &CommandResult{
			Success: false,
			Error:   "Command not allowed.",
			Status:  403,
		}
	}

	// Get client (go-redis handles connection pooling internally)
	client := p.GetClient(dbNumber)
	defer client.Close() // Close client after use since we're not caching

	// Execute the command
	cmd := redis.NewCmd(ctx, append([]interface{}{command}, args...)...)
	if err := client.Process(ctx, cmd); err != nil {
		return &CommandResult{
			Success: false,
			Error:   formatError(err),
			Status:  400,
		}
	}

	result := cmd.Val()
	if err := cmd.Err(); err != nil {
		return &CommandResult{
			Success: false,
			Error:   formatError(err),
			Status:  400,
		}
	}

	// Handle "OK" responses
	if result == "OK" {
		result = map[string]interface{}{}
	}

	return &CommandResult{
		Success: true,
		Result:  result,
		Status:  200,
	}
}

// ExecutePipeline executes multiple Redis commands in a pipeline
func (p *ConnectionPool) ExecutePipeline(ctx context.Context, dbNumber int, commands []PipelineCommand) *CommandResult {
	// Get client (go-redis handles connection pooling internally)
	client := p.GetClient(dbNumber)
	defer client.Close() // Close client after use since we're not caching

	// Check for banned commands
	for _, pipeCmd := range commands {
		if IsCommandBanned(pipeCmd.Command) {
			return &CommandResult{
				Success: false,
				Error:   fmt.Sprintf("Command %s not allowed.", pipeCmd.Command),
				Status:  403,
			}
		}
	}

	// Create pipeline
	pipe := client.Pipeline()
	cmds := make([]redis.Cmder, len(commands))

	for i, pipeCmd := range commands {
		cmdArgs := append([]interface{}{pipeCmd.Command}, pipeCmd.Args...)
		cmds[i] = redis.NewCmd(ctx, cmdArgs...)
		pipe.Process(ctx, cmds[i])
	}

	// Execute pipeline
	_, err := pipe.Exec(ctx)
	if err != nil && err != redis.Nil {
		return &CommandResult{
			Success: false,
			Error:   formatError(err),
			Status:  400,
		}
	}

	// Process results
	results := make([]interface{}, len(cmds))
	for i, cmd := range cmds {
		val := cmd.(*redis.Cmd).Val()
		err := cmd.Err()
		if err != nil {
			// Individual command error
			results[i] = map[string]interface{}{
				"error": formatError(err),
			}
		} else {
			// Handle "OK" responses
			if val == "OK" {
				val = map[string]interface{}{}
			}
			results[i] = map[string]interface{}{
				"result": val,
			}
		}
	}

	return &CommandResult{
		Success: true,
		Result:  results,
		Status:  200,
	}
}

// formatError formats Redis errors to match the original implementation
func formatError(err error) string {
	if err == nil {
		return ""
	}

	errStr := err.Error()

	// Split by newlines and take the first line
	lines := strings.Split(errStr, "\n")
	if len(lines) > 0 {
		errStr = lines[0]
	}

	// Remove carriage returns
	errStr = strings.ReplaceAll(errStr, "\r", "")

	// Remove common prefixes
	errStr = strings.TrimPrefix(errStr, "Error: ")
	errStr = strings.TrimPrefix(errStr, "-ERR ")

	return errStr
}

// IsNumeric checks if a string is numeric
func IsNumeric(s string) bool {
	if s == "" {
		return false
	}

	for _, r := range s {
		if r < '0' || r > '9' {
			if r != '.' && r != '-' && r != '+' {
				return false
			}
		}
	}
	return true
}

// TransformArrayToObject transforms Redis array responses to objects when appropriate
func TransformArrayToObject(cmdName string, result interface{}) interface{} {
	arr, ok := result.([]interface{})
	if !ok || len(arr) == 0 || len(arr)%2 != 0 {
		return result
	}

	// Commands that should always return arrays
	forceArray := false
	switch strings.ToLower(cmdName) {
	case "hmget":
		forceArray = true
	}

	if forceArray {
		return result
	}

	// Check if we can convert to object
	keys := make([]string, len(arr)/2)
	values := make([]interface{}, len(arr)/2)

	for i := 0; i < len(arr); i += 2 {
		key, keyOk := arr[i].(string)
		if !keyOk {
			return result
		}
		keys[i/2] = key
		values[i/2] = arr[i+1]
	}

	// Check if all keys are numeric and all values are numeric
	allKeysNumeric := true
	allValuesNumeric := true

	for i, key := range keys {
		if !IsNumeric(key) {
			allKeysNumeric = false
		}
		if valueStr, ok := values[i].(string); !ok || !IsNumeric(valueStr) {
			allValuesNumeric = false
		}
	}

	// Check if keys and values differ
	keysAndValuesDiffer := false
	for i, key := range keys {
		if valueStr, ok := values[i].(string); ok && key != valueStr {
			keysAndValuesDiffer = true
			break
		}
	}

	// Only convert to object if conditions are met
	if keysAndValuesDiffer && !(allKeysNumeric && allValuesNumeric) {
		obj := make(map[string]interface{})
		for i, key := range keys {
			obj[key] = values[i]
		}
		return obj
	}

	return result
}

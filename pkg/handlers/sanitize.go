package handlers

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

// SanitizedCommand represents a sanitized Redis command
type SanitizedCommand struct {
	DBNumber int
	Command  string
	Args     []interface{}
}

// SanitizeCommand sanitizes and validates a command string
func SanitizeCommand(cmd string, payload interface{}) (*SanitizedCommand, error) {
	// Remove trailing slash if present
	if strings.HasSuffix(cmd, "/") {
		cmd = cmd[:len(cmd)-1]
	}

	// URL decode the command for compatibility with webdis
	decodedCmd, err := url.QueryUnescape(cmd)
	if err != nil {
		return nil, fmt.Errorf("invalid URL encoding: %w", err)
	}
	cmd = decodedCmd

	// If the cmd doesn't start with a number followed by a slash, prepend "0/"
	matched, _ := regexp.MatchString(`^\d+/`, cmd)
	if !matched {
		cmd = "0/" + cmd
	}

	// Split the cmd into an array of strings
	cmdArray := strings.Split(cmd, "/")

	// Ensure we have at least database and command
	if len(cmdArray) < 2 {
		return nil, fmt.Errorf("invalid request format")
	}

	// Parse database number
	dbNumber, err := strconv.Atoi(cmdArray[0])
	if err != nil {
		return nil, fmt.Errorf("invalid database number")
	}

	command := cmdArray[1]
	args := make([]interface{}, len(cmdArray)-2)
	if len(args) > 1024 {
		return nil, fmt.Errorf("too many command arguments")
	}
	for i, arg := range cmdArray[2:] {
		if len(arg) > 16<<20 {
			return nil, fmt.Errorf("command argument exceeds 16 MiB")
		}
		args[i] = arg
	}

	// Validate pipeline payload if it's a pipeline command
	if strings.ToLower(command) == "pipeline" {
		if err := validatePipelinePayload(payload); err != nil {
			return nil, err
		}
	}
	if strings.EqualFold(command, "transaction") && payload == nil {
		return nil, fmt.Errorf("transaction payload cannot be nil")
	}

	return &SanitizedCommand{
		DBNumber: dbNumber,
		Command:  command,
		Args:     args,
	}, nil
}

// validatePipelinePayload validates the pipeline payload structure
func validatePipelinePayload(payload interface{}) error {
	if payload == nil {
		return fmt.Errorf("pipeline payload cannot be nil")
	}

	// Convert payload to JSON and back to ensure it's the right structure
	jsonData, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("invalid pipeline payload format")
	}

	var pipelineCommands [][]interface{}
	if err := json.Unmarshal(jsonData, &pipelineCommands); err != nil {
		return fmt.Errorf("invalid pipeline payload format")
	}

	if len(pipelineCommands) == 0 {
		return fmt.Errorf("pipeline payload cannot be empty")
	}

	// Validate each pipeline command
	for i, pipeCmd := range pipelineCommands {
		if len(pipeCmd) == 0 {
			return fmt.Errorf("pipeline command %d cannot be empty", i)
		}

		// Check that all elements are strings or numbers
		for j, arg := range pipeCmd {
			switch arg.(type) {
			case string, float64, int, int64:
				// These types are acceptable
			default:
				return fmt.Errorf("pipeline command %d, argument %d must be string or number", i, j)
			}
		}
	}

	return nil
}

// ConvertPipelinePayload converts pipeline payload to the expected format
func ConvertPipelinePayload(payload interface{}) ([]map[string]interface{}, error) {
	jsonData, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("invalid pipeline payload format")
	}

	var pipelineCommands [][]interface{}
	if err := json.Unmarshal(jsonData, &pipelineCommands); err != nil {
		return nil, fmt.Errorf("invalid pipeline payload format")
	}

	result := make([]map[string]interface{}, len(pipelineCommands))
	for i, pipeCmd := range pipelineCommands {
		if len(pipeCmd) == 0 {
			return nil, fmt.Errorf("pipeline command %d cannot be empty", i)
		}

		command, ok := pipeCmd[0].(string)
		if !ok {
			return nil, fmt.Errorf("pipeline command %d must start with a string", i)
		}

		args := make([]interface{}, len(pipeCmd)-1)
		copy(args, pipeCmd[1:])

		result[i] = map[string]interface{}{
			"command": command,
			"args":    args,
		}
	}

	return result, nil
}

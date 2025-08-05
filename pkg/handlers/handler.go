package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"serverless-redis-proxy/pkg/auth"
	"serverless-redis-proxy/pkg/redis"
	"serverless-redis-proxy/pkg/scripts"
	"serverless-redis-proxy/pkg/telemetry"
)

// Handler handles HTTP requests
type Handler struct {
	redisPool *redis.ConnectionPool
	auth      *auth.BasicAuthMiddleware
}

// NewHandler creates a new handler instance
func NewHandler(redisPool *redis.ConnectionPool, authMiddleware *auth.BasicAuthMiddleware) *Handler {
	return &Handler{
		redisPool: redisPool,
		auth:      authMiddleware,
	}
}

// HandleRequest handles incoming HTTP requests
func (h *Handler) HandleRequest(w http.ResponseWriter, r *http.Request) {
	ctx := context.Background()

	// Track request
	telemetry.TrackRequest(r.Method)

	var cmd string
	var payload interface{}

	// Parse request based on method
	switch r.Method {
	case http.MethodGet:
		cmd = strings.TrimPrefix(r.URL.Path, "/")

	case http.MethodPost:
		contentType := r.Header.Get("Content-Type")

		if !strings.Contains(contentType, "application/json") {
			// Raw webdis-like command with size limit (1MB max)
			limitedReader := io.LimitReader(r.Body, 1024*1024) // 1MB limit
			body, err := io.ReadAll(limitedReader)
			if err != nil {
				telemetry.TrackError("body_read")
				http.Error(w, "Error reading request body", http.StatusBadRequest)
				return
			}
			cmd = string(body)
		} else {
			// JSON payload (for pipeline commands) with size limit (1MB max)
			cmd = strings.TrimPrefix(r.URL.Path, "/")
			limitedReader := io.LimitReader(r.Body, 1024*1024) // 1MB limit
			decoder := json.NewDecoder(limitedReader)
			if err := decoder.Decode(&payload); err != nil {
				telemetry.TrackError("json_parse")
				http.Error(w, "Bad Request", http.StatusBadRequest)
				return
			}
		}

	default:
		telemetry.TrackError("method_not_allowed")
		http.Error(w, "Only GET and POST requests are allowed", http.StatusMethodNotAllowed)
		return
	}

	// Sanitize command
	sanitizedCmd, err := SanitizeCommand(cmd, payload)
	if err != nil {
		telemetry.TrackError("invalid_request")
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Check authorization
	if !h.auth.CheckAuth(r, sanitizedCmd.Command) {
		telemetry.TrackError("unauthorized")
		h.auth.WriteUnauthorizedResponse(w)
		return
	}

	// Track command
	telemetry.TrackCommand(sanitizedCmd.Command)

	// Handle EVALSHA command
	if strings.ToLower(sanitizedCmd.Command) == "evalsha" {
		result, err := h.handleEvalsha(ctx, sanitizedCmd)
		if err != nil {
			// If script not found, fall through to regular Redis handling
			if !strings.Contains(err.Error(), "not found") {
				h.writeErrorResponse(w, err.Error(), http.StatusBadRequest, "EVALSHA")
				return
			}
		} else {
			h.writeJSONResponse(w, map[string]interface{}{
				sanitizedCmd.Command: result,
			}, "EVALSHA")
			return
		}
	}

	// Handle pipeline command
	if strings.ToLower(sanitizedCmd.Command) == "pipeline" {
		h.handlePipeline(ctx, w, sanitizedCmd, payload)
		return
	}

	// Execute regular Redis command
	result := h.redisPool.ExecuteCommand(ctx, sanitizedCmd.Command, sanitizedCmd.DBNumber, sanitizedCmd.Args...)

	// Format response
	responseData := h.sanitizeRedisResponse(sanitizedCmd.Command, result)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", sanitizedCmd.Command)
	w.WriteHeader(result.Status)

	json.NewEncoder(w).Encode(responseData)
}

// handleEvalsha handles EVALSHA commands with script loading
func (h *Handler) handleEvalsha(ctx context.Context, cmd *SanitizedCommand) (interface{}, error) {
	if len(cmd.Args) < 1 {
		return nil, fmt.Errorf("EVALSHA requires at least script hash argument")
	}

	scriptHash := cmd.Args[0].(string)
	args := cmd.Args[1:]

	// Try to execute local script first
	result, err := scripts.ExecuteScript(ctx, h.redisPool, scriptHash, cmd.DBNumber, args)
	if err == nil {
		return result, nil
	}

	// If script not found, fall through to regular Redis handling
	if strings.Contains(err.Error(), "not found") {
		return nil, fmt.Errorf("script %s not found", scriptHash)
	}

	return nil, err
}

// handlePipeline handles pipeline commands
func (h *Handler) handlePipeline(ctx context.Context, w http.ResponseWriter, cmd *SanitizedCommand, payload interface{}) {
	// Convert payload to pipeline commands
	pipelineCommands, err := ConvertPipelinePayload(payload)
	if err != nil {
		telemetry.TrackError("invalid_request")
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Convert to Redis pipeline commands
	redisCommands := make([]redis.PipelineCommand, len(pipelineCommands))
	for i, pipeCmd := range pipelineCommands {
		redisCommands[i] = redis.PipelineCommand{
			Command: pipeCmd["command"].(string),
			Args:    pipeCmd["args"].([]interface{}),
		}
	}

	// Execute pipeline
	result := h.redisPool.ExecutePipeline(ctx, cmd.DBNumber, redisCommands)

	if !result.Success {
		h.writeErrorResponse(w, result.Error, result.Status, "PIPELINE")
		return
	}

	// Return pipeline results
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", "PIPELINE")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(result.Result)
}

// sanitizeRedisResponse formats Redis responses to match Webdis format
func (h *Handler) sanitizeRedisResponse(cmdName string, result *redis.CommandResult) interface{} {
	if !result.Success {
		return map[string]interface{}{
			"error": result.Error,
		}
	}

	// Handle pipeline responses
	if strings.ToLower(cmdName) == "pipeline" {
		return result.Result
	}

	// Transform array to object if appropriate
	transformedResult := redis.TransformArrayToObject(cmdName, result.Result)

	// Format response to match Webdis format
	return map[string]interface{}{
		cmdName: transformedResult,
	}
}

// writeJSONResponse writes a JSON response
func (h *Handler) writeJSONResponse(w http.ResponseWriter, data interface{}, command string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", command)
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(data)
}

// writeErrorResponse writes an error response
func (h *Handler) writeErrorResponse(w http.ResponseWriter, message string, status int, command string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", command)
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"error": message,
	})
}

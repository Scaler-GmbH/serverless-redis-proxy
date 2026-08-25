package handlers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"serverless-redis-proxy/pkg/auth"
	"serverless-redis-proxy/pkg/redis"
	"serverless-redis-proxy/pkg/scripts"
	"serverless-redis-proxy/pkg/telemetry"
)

// Handler handles HTTP requests
type Handler struct {
	redisPool *redis.ConnectionPool
	auth      *auth.BasicAuthMiddleware
	maxBody   int64
}

// NewHandler creates a new handler instance
func NewHandler(redisPool *redis.ConnectionPool, authMiddleware *auth.BasicAuthMiddleware) *Handler {
	maxBody := int64(1 << 20)
	if configured, err := strconv.ParseInt(os.Getenv("MAX_REQUEST_BODY_BYTES"), 10, 64); err == nil && configured > 0 {
		maxBody = configured
	}
	return &Handler{
		redisPool: redisPool,
		auth:      authMiddleware,
		maxBody:   maxBody,
	}
}

// HandleRequest handles incoming HTTP requests
func (h *Handler) HandleRequest(w http.ResponseWriter, r *http.Request) {
	started := time.Now()
	// Track request
	telemetry.TrackRequest(r.Method)
	r.Body = http.MaxBytesReader(w, r.Body, h.maxBody)

	var cmd string
	var payload interface{}

	// Parse request based on method
	switch r.Method {
	case http.MethodGet:
		cmd = strings.TrimPrefix(r.URL.Path, "/")

	case http.MethodPost:
		contentType := r.Header.Get("Content-Type")

		if !strings.Contains(contentType, "application/json") {
			// Raw webdis-like command
			body, err := io.ReadAll(r.Body)
			if err != nil {
				telemetry.TrackError("body_read")
				http.Error(w, "Error reading request body", http.StatusBadRequest)
				return
			}
			cmd = string(body)
		} else {
			// JSON payload (for pipeline commands)
			cmd = strings.TrimPrefix(r.URL.Path, "/")
			decoder := json.NewDecoder(r.Body)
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

	ctx, cancel := context.WithTimeout(r.Context(), h.redisPool.RequestTimeout())
	defer cancel()
	if strings.EqualFold(r.URL.Query().Get("retry"), "at-least-once") {
		ctx = redis.WithAtLeastOnce(ctx)
	}
	if !h.redisPool.Acquire(ctx) {
		w.Header().Set("Retry-After", "1")
		h.writeErrorResponse(w, "proxy is at capacity or draining", http.StatusServiceUnavailable, sanitizedCmd.Command)
		return
	}
	defer h.redisPool.Release()

	// Track command
	telemetry.TrackCommand(sanitizedCmd.Command)

	// Handle EVALSHA command
	if strings.ToLower(sanitizedCmd.Command) == "evalsha" {
		result, collapsed, err := h.handleEvalsha(ctx, sanitizedCmd)
		if err != nil {
			backend := h.redisPool.ExecuteRegisteredScript(ctx, sanitizedCmd.DBNumber, sanitizedCmd.Args)
			if backend.DatabaseCollapsed {
				w.Header().Set("X-Proxy-Database-Collapsed", "true")
			}
			if backend.DatabasePrefixed {
				w.Header().Set("X-Proxy-Database-Prefixed", "true")
			}
			if backend.Success {
				h.writeJSONResponse(w, map[string]interface{}{"EVALSHA": backend.Result}, "EVALSHA")
				return
			}
			h.writeErrorResponse(w, backend.Error, backend.Status, "EVALSHA")
			return
		} else {
			if collapsed {
				w.Header().Set("X-Proxy-Database-Collapsed", "true")
				telemetry.TrackDatabaseCollapse("evalsha")
			}
			if h.redisPool.PrefixDatabases() && sanitizedCmd.DBNumber != 0 {
				w.Header().Set("X-Proxy-Database-Prefixed", "true")
			}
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
	if strings.EqualFold(sanitizedCmd.Command, "transaction") {
		h.handleTransaction(ctx, w, sanitizedCmd, payload)
		return
	}

	// Execute regular Redis command
	result := h.redisPool.ExecuteCommand(ctx, sanitizedCmd.Command, sanitizedCmd.DBNumber, sanitizedCmd.Args...)

	// Format response
	responseData := h.sanitizeRedisResponse(sanitizedCmd.Command, result)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", sanitizedCmd.Command)
	w.Header().Set("X-Proxy-Cluster-Mode", string(h.redisPool.Mode()))
	w.Header().Set("X-Proxy-Retries", strconv.Itoa(result.Retries))
	if result.DatabaseCollapsed {
		w.Header().Set("X-Proxy-Database-Collapsed", "true")
	}
	if result.DatabasePrefixed {
		w.Header().Set("X-Proxy-Database-Prefixed", "true")
	}
	if result.Slot >= 0 {
		w.Header().Set("X-Proxy-Slot", strconv.Itoa(result.Slot))
	}
	if result.Outcome != "" {
		w.Header().Set("X-Proxy-Outcome", result.Outcome)
	}
	if result.Status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "1")
	}
	w.WriteHeader(result.Status)

	_ = json.NewEncoder(w).Encode(responseData)
	log.Printf("audit request_id=%q credential_id=%q command=%q db=%d db_collapsed=%t db_prefixed=%t status=%d retries=%d slot=%d duration=%s",
		requestID(r), h.auth.Identity(r), strings.ToUpper(sanitizedCmd.Command), sanitizedCmd.DBNumber,
		result.DatabaseCollapsed, result.DatabasePrefixed, result.Status, result.Retries, result.Slot, time.Since(started))
}

// handleEvalsha handles EVALSHA commands with script loading
func (h *Handler) handleEvalsha(ctx context.Context, cmd *SanitizedCommand) (interface{}, bool, error) {
	if len(cmd.Args) < 1 {
		return nil, false, fmt.Errorf("EVALSHA requires at least script hash argument")
	}

	scriptHash := cmd.Args[0].(string)
	args := cmd.Args[1:]

	// Try to execute local script first
	result, collapsed, err := scripts.ExecuteScript(ctx, h.redisPool, scriptHash, cmd.DBNumber, args)
	if err == nil {
		return result, collapsed, nil
	}

	// If script not found, fall through to regular Redis handling
	if strings.Contains(err.Error(), "not found") {
		return nil, false, fmt.Errorf("script %s not found", scriptHash)
	}

	return nil, collapsed, err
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
	if result.DatabaseCollapsed {
		w.Header().Set("X-Proxy-Database-Collapsed", "true")
	}
	if result.DatabasePrefixed {
		w.Header().Set("X-Proxy-Database-Prefixed", "true")
	}

	if !result.Success {
		h.writeErrorResponse(w, result.Error, result.Status, "PIPELINE")
		return
	}

	// Return pipeline results
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", "PIPELINE")
	w.Header().Set("X-Proxy-Cluster-Mode", string(h.redisPool.Mode()))
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(result.Result)
}

func (h *Handler) handleTransaction(ctx context.Context, w http.ResponseWriter, cmd *SanitizedCommand, payload interface{}) {
	data, err := json.Marshal(payload)
	if err != nil {
		h.writeErrorResponse(w, "invalid transaction payload", http.StatusBadRequest, "TRANSACTION")
		return
	}
	var request redis.TransactionRequest
	if err := json.Unmarshal(data, &request); err != nil {
		h.writeErrorResponse(w, "invalid transaction payload", http.StatusBadRequest, "TRANSACTION")
		return
	}
	result := h.redisPool.ExecuteTransaction(ctx, cmd.DBNumber, request)
	if result.DatabaseCollapsed {
		w.Header().Set("X-Proxy-Database-Collapsed", "true")
	}
	if result.DatabasePrefixed {
		w.Header().Set("X-Proxy-Database-Prefixed", "true")
	}
	if !result.Success {
		h.writeErrorResponse(w, result.Error, result.Status, "TRANSACTION")
		return
	}
	h.writeJSONResponse(w, result.Result, "TRANSACTION")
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
	_ = json.NewEncoder(w).Encode(data)
}

// writeErrorResponse writes an error response
func (h *Handler) writeErrorResponse(w http.ResponseWriter, message string, status int, command string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Redis-Call", command)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"error": message,
	})
}

func requestID(r *http.Request) string {
	if id := r.Header.Get("X-Request-ID"); id != "" {
		return id
	}
	return fmt.Sprintf("%d", time.Now().UnixNano())
}

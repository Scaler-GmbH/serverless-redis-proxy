package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"serverless-redis-proxy/pkg/auth"
	"serverless-redis-proxy/pkg/handlers"
	"serverless-redis-proxy/pkg/redis"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test configuration
const (
	testBasicAuth = "Rld4dllYOHgwOGFfWGllV3RBbVBpbEQ1NUxVOg==" // Same as original tests
)

// Test fixtures
type testFixture struct {
	handler *handlers.Handler
	pool    *redis.ConnectionPool
}

func setupTestFixture(t *testing.T, withAuth bool) *testFixture {
	// Setup test environment
	os.Setenv("REDIS_HOST", "127.0.0.1")
	os.Setenv("REDIS_PORT", "6379")
	os.Setenv("REDIS_PASSWORD", "")

	// Create Redis pool
	redisPool, err := redis.NewConnectionPool()
	if err != nil {
		t.Skipf("Redis connection failed: %v", err)
		return nil
	}

	// Create auth middleware
	var authPassword string
	if withAuth {
		authPassword = testBasicAuth
	}
	authMiddleware := auth.NewBasicAuthMiddleware(authPassword)

	// Create handler
	handler := handlers.NewHandler(redisPool, authMiddleware)

	return &testFixture{
		handler: handler,
		pool:    redisPool,
	}
}

func (f *testFixture) cleanup() {
	if f.pool != nil {
		f.pool.Close()
	}
}

// Helper function to make test requests
func (f *testFixture) makeRequest(method, path string, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	var req *http.Request
	if body != nil {
		req = httptest.NewRequest(method, path, bytes.NewBuffer(body))
	} else {
		req = httptest.NewRequest(method, path, nil)
	}

	// Add headers
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	recorder := httptest.NewRecorder()
	f.handler.HandleRequest(recorder, req)
	return recorder
}

// Helper function to make authenticated request
func (f *testFixture) makeAuthRequest(method, path string, body []byte, contentType string) *httptest.ResponseRecorder {
	headers := map[string]string{
		"Authorization": "Basic " + testBasicAuth,
	}
	if contentType != "" {
		headers["Content-Type"] = contentType
	}
	return f.makeRequest(method, path, body, headers)
}

// Helper function to parse JSON response
func parseJSONResponse(t *testing.T, recorder *httptest.ResponseRecorder) map[string]interface{} {
	var response map[string]interface{}
	err := json.Unmarshal(recorder.Body.Bytes(), &response)
	require.NoError(t, err, "Failed to parse JSON response: %s", recorder.Body.String())
	return response
}

// Helper function to parse JSON array response
func parseJSONArrayResponse(t *testing.T, recorder *httptest.ResponseRecorder) []interface{} {
	var response []interface{}
	err := json.Unmarshal(recorder.Body.Bytes(), &response)
	require.NoError(t, err, "Failed to parse JSON array response: %s", recorder.Body.String())
	return response
}

func TestBasicJSONTests(t *testing.T) {
	fixture := setupTestFixture(t, true)
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("SET command returns correct JSON response", func(t *testing.T) {
		// Clean up first
		recorder := fixture.makeAuthRequest("GET", "/DEL/hello", nil, "")

		// Test SET command
		recorder = fixture.makeAuthRequest("GET", "/SET/hello/world", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"SET": map[string]interface{}{}}
		assert.Equal(t, expected, response)
	})

	t.Run("GET command returns correct JSON response", func(t *testing.T) {
		// Set a value first
		fixture.makeAuthRequest("GET", "/SET/hello/world", nil, "")

		// Test GET command
		recorder := fixture.makeAuthRequest("GET", "/GET/hello", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"GET": "world"}
		assert.Equal(t, expected, response)
	})

	t.Run("INCR command returns correct JSON response", func(t *testing.T) {
		// Clean up first
		fixture.makeAuthRequest("GET", "/DEL/hello", nil, "")

		// Test INCR command
		recorder := fixture.makeAuthRequest("GET", "/INCR/hello", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"INCR": float64(1)} // JSON unmarshals numbers as float64
		assert.Equal(t, expected, response)
	})

	t.Run("List operations return correct JSON response", func(t *testing.T) {
		// Clean up first
		fixture.makeAuthRequest("GET", "/DEL/hello", nil, "")

		// Add items to list
		fixture.makeAuthRequest("GET", "/RPUSH/hello/abc", nil, "")
		fixture.makeAuthRequest("GET", "/RPUSH/hello/def", nil, "")

		// Test LRANGE command
		recorder := fixture.makeAuthRequest("GET", "/LRANGE/hello/0/-1", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		// Should convert to object format like original
		expected := map[string]interface{}{"LRANGE": map[string]interface{}{"abc": "def"}}
		assert.Equal(t, expected, response)
	})

	t.Run("Error returns correct JSON response", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/UNKNOWN/COMMAND", nil, "")
		assert.Equal(t, http.StatusBadRequest, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		assert.Contains(t, response, "error")
		assert.IsType(t, "", response["error"])
	})
}

func TestDatabaseSwitchTests(t *testing.T) {
	fixture := setupTestFixture(t, true)
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("Can switch between databases", func(t *testing.T) {
		// Set values in different databases
		recorder := fixture.makeAuthRequest("GET", "/0/SET/key/val0", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)

		recorder = fixture.makeAuthRequest("GET", "/1/SET/key/val1", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)

		// Test retrieval from database 0
		recorder = fixture.makeAuthRequest("GET", "/0/GET/key", nil, "")
		response := parseJSONResponse(t, recorder)
		assert.Equal(t, "val0", response["GET"])

		// Test retrieval from database 1
		recorder = fixture.makeAuthRequest("GET", "/1/GET/key", nil, "")
		response = parseJSONResponse(t, recorder)
		assert.Equal(t, "val1", response["GET"])

		// Test default database (should be 0)
		recorder = fixture.makeAuthRequest("GET", "/GET/key", nil, "")
		response = parseJSONResponse(t, recorder)
		assert.Equal(t, "val0", response["GET"])
	})
}

func TestRedisHashAndScriptCommands(t *testing.T) {
	fixture := setupTestFixture(t, true)
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("HSET command returns correct JSON response", func(t *testing.T) {
		// Clean up first
		fixture.makeAuthRequest("GET", "/DEL/myhash", nil, "")

		// Test HSET command
		recorder := fixture.makeAuthRequest("GET", "/HSET/myhash/field1/value1", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"HSET": float64(1)} // JSON unmarshals numbers as float64
		assert.Equal(t, expected, response)
	})

	t.Run("HGET command returns correct JSON response", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/HGET/myhash/field1", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"HGET": "value1"}
		assert.Equal(t, expected, response)
	})

	t.Run("HMSET command returns correct JSON response", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/HMSET/myhash/field2/value2/field3/value3", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"HMSET": map[string]interface{}{}} // OK as empty object
		assert.Equal(t, expected, response)
	})

	t.Run("HMGET command returns correct JSON response", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/HMGET/myhash/field1/field2/field3", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		// HMGET should always return an array
		expectedValues := []interface{}{"value1", "value2", "value3"}
		expected := map[string]interface{}{"HMGET": expectedValues}
		assert.Equal(t, expected, response)
	})

	t.Run("EVALSHA with Go script returns correct JSON response", func(t *testing.T) {
		// Test the CheckUserSets script
		recorder := fixture.makeAuthRequest("GET", "/EVALSHA/931c1c2f8694f9133c3b93929d3b1eb0ded545eb/unused/testuser/set1/set2", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		assert.Contains(t, response, "EVALSHA")
		// Should return empty array since sets don't exist
		assert.IsType(t, []interface{}{}, response["EVALSHA"])
	})

	t.Run("EVALSHA with session script returns correct JSON response", func(t *testing.T) {
		// Test the SetSessionWithExpiration script
		recorder := fixture.makeAuthRequest("GET", "/EVALSHA/bbad9574eb9807643d01af7edaa8581a4bc2daea/unused/sessionid/key1/value1/key2/value2/3600", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		expected := map[string]interface{}{"EVALSHA": "OK"}
		assert.Equal(t, expected, response)
	})

	t.Run("EVALSHA with invalid SHA returns error", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/EVALSHA/invalidsha123/1/testkey/testarg", nil, "")
		assert.Equal(t, http.StatusBadRequest, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONResponse(t, recorder)
		assert.Contains(t, response, "error")
		// When local script not found, it falls through to Redis which returns NOSCRIPT error
		assert.Contains(t, response["error"].(string), "NOSCRIPT")
	})
}

func TestPipelineCommands(t *testing.T) {
	fixture := setupTestFixture(t, true)
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("Pipeline returns correct JSON response", func(t *testing.T) {
		pipelineData := [][]interface{}{
			{"HSET", "piptest", "a", "b"},
			{"EXPIRE", "piptest", "2"},
		}

		jsonData, err := json.Marshal(pipelineData)
		require.NoError(t, err)

		recorder := fixture.makeAuthRequest("POST", "/0/PIPELINE", jsonData, "application/json")
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))

		response := parseJSONArrayResponse(t, recorder)
		expected := []interface{}{
			map[string]interface{}{"result": float64(1)}, // JSON unmarshals numbers as float64
			map[string]interface{}{"result": float64(1)},
		}
		assert.Equal(t, expected, response)
	})

	t.Run("Complex pipeline with mixed commands", func(t *testing.T) {
		pipelineData := [][]interface{}{
			{"SET", "pipeline-key", "pipeline-value"},
			{"GET", "pipeline-key"},
			{"INCR", "pipeline-counter"},
			{"GET", "pipeline-counter"},
		}

		jsonData, err := json.Marshal(pipelineData)
		require.NoError(t, err)

		recorder := fixture.makeAuthRequest("POST", "/0/PIPELINE", jsonData, "application/json")
		assert.Equal(t, http.StatusOK, recorder.Code)

		response := parseJSONArrayResponse(t, recorder)
		assert.Len(t, response, 4)

		// Check each result
		for i, result := range response {
			resultMap, ok := result.(map[string]interface{})
			require.True(t, ok, "Result %d should be a map", i)
			assert.Contains(t, resultMap, "result", "Result %d should contain 'result' key", i)
		}
	})

	t.Run("Pipeline with error handling", func(t *testing.T) {
		// Create a scenario where individual commands can fail but pipeline succeeds
		pipelineData := [][]interface{}{
			{"SET", "pipeline_test_key", "123"}, // This should succeed
			{"GET", "nonexistent_key_xyz"},      // This should succeed but return nil
			{"INCR", "pipeline_test_key"},       // This should fail - can't INCR a string
		}

		jsonData, err := json.Marshal(pipelineData)
		require.NoError(t, err)

		recorder := fixture.makeAuthRequest("POST", "/0/PIPELINE", jsonData, "application/json")

		// Check if it's a complete pipeline failure or individual command failures
		if recorder.Code == http.StatusBadRequest {
			// Entire pipeline failed - this is also valid behavior
			response := parseJSONResponse(t, recorder)
			assert.Contains(t, response, "error")
			assert.IsType(t, "", response["error"])
		} else {
			// Individual commands failed within successful pipeline
			assert.Equal(t, http.StatusOK, recorder.Code)
			response := parseJSONArrayResponse(t, recorder)
			assert.GreaterOrEqual(t, len(response), 1)

			// At least one result should be present
			for _, result := range response {
				resultMap, ok := result.(map[string]interface{})
				require.True(t, ok, "Result should be a map")
				// Each result should have either "result" or "error" key
				assert.True(t,
					resultMap["result"] != nil || resultMap["error"] != nil,
					"Result should have either result or error key")
			}
		}
	})
}

func TestAuthentication(t *testing.T) {
	fixture := setupTestFixture(t, true)
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("Unauthorized request returns 401", func(t *testing.T) {
		recorder := fixture.makeRequest("GET", "/SET/key/value", nil, nil)
		assert.Equal(t, http.StatusUnauthorized, recorder.Code)
		assert.Equal(t, "text/plain", recorder.Header().Get("Content-Type"))
		assert.Equal(t, "Unauthorized", recorder.Body.String())
	})

	t.Run("Authorized request succeeds", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/SET/key/value", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
	})

	t.Run("PING command works without auth", func(t *testing.T) {
		recorder := fixture.makeRequest("GET", "/PING", nil, nil)
		assert.Equal(t, http.StatusOK, recorder.Code)

		response := parseJSONResponse(t, recorder)
		assert.Contains(t, response, "PING")
	})
}

func TestFailClosedAuthentication(t *testing.T) {
	fixture := setupTestFixture(t, false) // No auth configured
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("PING works without auth when not configured", func(t *testing.T) {
		recorder := fixture.makeRequest("GET", "/PING", nil, nil)
		assert.Equal(t, http.StatusOK, recorder.Code)

		response := parseJSONResponse(t, recorder)
		assert.Contains(t, response, "PING")
	})

	t.Run("Non-PING commands fail when auth not configured", func(t *testing.T) {
		recorder := fixture.makeRequest("GET", "/SET/key/value", nil, nil)
		assert.Equal(t, http.StatusUnauthorized, recorder.Code)
		assert.Equal(t, "Unauthorized", recorder.Body.String())
	})
}

func TestSecurityAndErrorHandling(t *testing.T) {
	fixture := setupTestFixture(t, true) // Use auth for testing security features
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("Banned commands return 403", func(t *testing.T) {
		bannedCommands := []string{"FLUSHDB", "FLUSHALL", "KEYS", "CONFIG"}

		for _, cmd := range bannedCommands {
			t.Run(fmt.Sprintf("Command %s is banned", cmd), func(t *testing.T) {
				recorder := fixture.makeAuthRequest("GET", "/"+cmd, nil, "")
				assert.Equal(t, http.StatusForbidden, recorder.Code)

				response := parseJSONResponse(t, recorder)
				assert.Contains(t, response, "error")
				assert.Equal(t, "Command not allowed.", response["error"])
			})
		}
	})

	t.Run("Invalid HTTP methods return 405", func(t *testing.T) {
		methods := []string{"PUT", "DELETE", "PATCH"}

		for _, method := range methods {
			t.Run(fmt.Sprintf("Method %s not allowed", method), func(t *testing.T) {
				recorder := fixture.makeRequest(method, "/SET/key/value", nil, nil)
				assert.Equal(t, http.StatusMethodNotAllowed, recorder.Code)
			})
		}
	})

	t.Run("Invalid JSON in POST returns 400", func(t *testing.T) {
		invalidJSON := []byte(`{"invalid": json}`)
		recorder := fixture.makeRequest("POST", "/PIPELINE", invalidJSON, map[string]string{
			"Content-Type": "application/json",
		})
		assert.Equal(t, http.StatusBadRequest, recorder.Code)
	})

	t.Run("Invalid command format returns 400", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/", nil, "")
		assert.Equal(t, http.StatusBadRequest, recorder.Code)
	})
}

func TestResponseHeaders(t *testing.T) {
	fixture := setupTestFixture(t, false)
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("Response headers are correct", func(t *testing.T) {
		recorder := fixture.makeRequest("GET", "/PING", nil, nil)

		assert.Equal(t, "application/json", recorder.Header().Get("Content-Type"))
		assert.Equal(t, "PING", recorder.Header().Get("X-Redis-Call"))
	})
}

func TestEdgeCases(t *testing.T) {
	fixture := setupTestFixture(t, true) // Use auth for these tests
	if fixture == nil {
		return
	}
	defer fixture.cleanup()

	t.Run("URL decoding works correctly", func(t *testing.T) {
		// Test URL encoded characters
		recorder := fixture.makeAuthRequest("GET", "/SET/test%20key/test%20value", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)

		recorder = fixture.makeAuthRequest("GET", "/GET/test%20key", nil, "")
		response := parseJSONResponse(t, recorder)
		assert.Equal(t, "test value", response["GET"])
	})

	t.Run("Trailing slashes are handled", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/SET/key/value/", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
	})

	t.Run("Database number parsing", func(t *testing.T) {
		recorder := fixture.makeAuthRequest("GET", "/15/SET/key/value", nil, "")
		assert.Equal(t, http.StatusOK, recorder.Code)
	})
}

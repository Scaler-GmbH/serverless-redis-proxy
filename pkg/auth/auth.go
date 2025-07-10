package auth

import (
	"fmt"
	"net/http"
	"strings"
)

// BasicAuthMiddleware handles basic authentication
type BasicAuthMiddleware struct {
	basicAuthPassword string
}

// NewBasicAuthMiddleware creates a new basic auth middleware
func NewBasicAuthMiddleware(basicAuthPassword string) *BasicAuthMiddleware {
	return &BasicAuthMiddleware{
		basicAuthPassword: basicAuthPassword,
	}
}

// CheckAuth checks if the request is authorized
func (m *BasicAuthMiddleware) CheckAuth(r *http.Request, cmdName string) bool {
	// If no basic auth password is set, allow all requests
	if m.basicAuthPassword == "" {
		return true
	}

	// PING command is always allowed
	if strings.ToUpper(cmdName) == "PING" {
		return true
	}

	// Check authorization header
	authHeader := r.Header.Get("Authorization")
	expectedAuth := fmt.Sprintf("Basic %s", m.basicAuthPassword)

	return authHeader == expectedAuth
}

// WriteUnauthorizedResponse writes an unauthorized response
func (m *BasicAuthMiddleware) WriteUnauthorizedResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusUnauthorized)
	w.Write([]byte("Unauthorized"))
}

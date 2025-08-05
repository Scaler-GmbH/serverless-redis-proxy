package auth

import (
	"crypto/subtle"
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
	// PING command is always allowed, even without auth
	if strings.ToUpper(cmdName) == "PING" {
		return true
	}

	// If no basic auth password is set, deny all non-PING requests (fail-closed)
	if m.basicAuthPassword == "" {
		return false
	}

	// Check authorization header using constant-time comparison
	authHeader := r.Header.Get("Authorization")
	expectedAuth := fmt.Sprintf("Basic %s", m.basicAuthPassword)

	return subtle.ConstantTimeCompare([]byte(authHeader), []byte(expectedAuth)) == 1
}

// WriteUnauthorizedResponse writes an unauthorized response
func (m *BasicAuthMiddleware) WriteUnauthorizedResponse(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusUnauthorized)
	w.Write([]byte("Unauthorized"))
}

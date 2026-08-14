package auth

import (
	"net/http/httptest"
	"testing"
)

func TestBasicAuthDoesNotBypassPing(t *testing.T) {
	middleware := NewBasicAuthMiddleware("dXNlcjpwYXNz")
	request := httptest.NewRequest("GET", "/PING", nil)
	if middleware.CheckAuth(request, "PING") {
		t.Fatal("PING must not bypass authentication")
	}
	request.Header.Set("Authorization", "Basic dXNlcjpwYXNz")
	if !middleware.CheckAuth(request, "PING") {
		t.Fatal("valid constant-time credential was rejected")
	}
}

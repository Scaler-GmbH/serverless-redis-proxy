package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"serverless-redis-proxy/pkg/auth"
	"serverless-redis-proxy/pkg/handlers"
	"serverless-redis-proxy/pkg/redis"
	"serverless-redis-proxy/pkg/telemetry"

	"github.com/gorilla/mux"
)

func main() {
	// Check for help flags
	args := os.Args[1:]
	for _, arg := range args {
		if arg == "--help" || arg == "-h" || arg == "-help" || arg == "?" {
			fmt.Println("Usage: REDIS_PASSWORD=mypassword REDIS_HOST=127.0.0.1 REDIS_PORT=6379 BASIC_AUTH=mybasicauthpassword ./serverless-redis-proxy <port>")
			os.Exit(1)
		}
	}

	// Setup basic auth
	basicAuthPassword := os.Getenv("BASIC_AUTH")
	if basicAuthPassword != "" {
		// Add trailing colon if not present
		if !strings.HasSuffix(basicAuthPassword, ":") {
			basicAuthPassword = basicAuthPassword + ":"
		}
		// Base64 encode
		basicAuthPassword = base64.StdEncoding.EncodeToString([]byte(basicAuthPassword))
		fmt.Println("BASIC_AUTH_PASSWORD", basicAuthPassword)
	} else {
		fmt.Println("WARNING: BASIC_AUTH is not set, all requests will be allowed")
	}

	// Get port from command line or default to 1337
	port := 1337
	if len(args) > 0 {
		if p, err := strconv.Atoi(args[0]); err == nil {
			port = p
		}
	}

	// Initialize telemetry
	telemetryShutdown, err := telemetry.Init()
	if err != nil {
		log.Printf("Failed to initialize telemetry: %v", err)
	}
	defer telemetryShutdown()

	// Initialize Redis connection pool
	redisPool, err := redis.NewConnectionPool()
	if err != nil {
		log.Fatal("Failed to initialize Redis pool:", err)
	}
	defer redisPool.Close()

	// Initialize authentication middleware
	authMiddleware := auth.NewBasicAuthMiddleware(basicAuthPassword)

	// Initialize handlers
	handlerInstance := handlers.NewHandler(redisPool, authMiddleware)

	// Setup HTTP router
	r := mux.NewRouter()
	r.PathPrefix("/").HandlerFunc(handlerInstance.HandleRequest)

	// Setup HTTP server
	server := &http.Server{
		Addr:         fmt.Sprintf("0.0.0.0:%d", port),
		Handler:      r,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	// Start server in a goroutine
	go func() {
		fmt.Printf("serverless-redis-proxy webserver running. Access it at: http://0.0.0.0:%d/\n", port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal("Server failed to start:", err)
		}
	}()

	// Wait for interrupt signal to gracefully shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("Shutting down server...")

	// Graceful shutdown with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatal("Server forced to shutdown:", err)
	}

	fmt.Println("HTTP webserver stopped.")
}

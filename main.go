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
	} else if os.Getenv("BASIC_AUTH_CREDENTIALS") == "" {
		log.Println("WARNING: BASIC_AUTH and BASIC_AUTH_CREDENTIALS are not set; Redis HTTP commands are unauthenticated")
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
	if redisPool.PrefixDatabases() {
		log.Println("Dragonfly cluster database prefixing is enabled; non-zero database paths map to database 0 with a db<N>: key prefix")
	} else if redisPool.CollapseDatabases() {
		log.Println("Dragonfly cluster database collapse is enabled; all database paths share database 0")
	}

	// Initialize authentication middleware
	authMiddleware := auth.NewBasicAuthMiddleware(basicAuthPassword)

	// Initialize handlers
	handlerInstance := handlers.NewHandler(redisPool, authMiddleware)

	// Setup HTTP router
	r := mux.NewRouter()
	r.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}).Methods(http.MethodGet)
	r.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if !redisPool.Ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"not_ready"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	}).Methods(http.MethodGet)
	r.PathPrefix("/").HandlerFunc(handlerInstance.HandleRequest)

	// Setup HTTP server
	server := &http.Server{
		Addr:              fmt.Sprintf("0.0.0.0:%d", port),
		Handler:           r,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      105 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}

	// Start server in a goroutine
	go func() {
		fmt.Printf("serverless-redis-proxy webserver running. Access it at: http://0.0.0.0:%d/\n", port)
		cert, key := os.Getenv("TLS_CERT_FILE"), os.Getenv("TLS_KEY_FILE")
		var err error
		if cert != "" || key != "" {
			if cert == "" || key == "" {
				log.Fatal("both TLS_CERT_FILE and TLS_KEY_FILE are required")
			}
			err = server.ListenAndServeTLS(cert, key)
		} else {
			err = server.ListenAndServe()
		}
		if err != nil && err != http.ErrServerClosed {
			log.Fatal("Server failed to start:", err)
		}
	}()

	// Wait for interrupt signal to gracefully shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("Shutting down server...")
	redisPool.SetDraining(true)

	// Graceful shutdown with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatal("Server forced to shutdown:", err)
	}

	fmt.Println("HTTP webserver stopped.")
}

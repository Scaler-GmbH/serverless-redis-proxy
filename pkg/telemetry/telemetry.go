package telemetry

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.34.0"
	"go.opentelemetry.io/otel/trace"
)

var (
	tracer                  trace.Tracer
	meter                   metric.Meter
	requestCounter          metric.Int64Counter
	commandCounter          metric.Int64Counter
	errorCounter            metric.Int64Counter
	retryCounter            metric.Int64Counter
	topologyCounter         metric.Int64Counter
	unknownOutcomeCounter   metric.Int64Counter
	databaseCollapseCounter metric.Int64Counter
	databasePrefixCounter   metric.Int64Counter
	fanoutHistogram         metric.Int64Histogram
	masterProbeCounter      metric.Int64Counter
)

// Init initializes OpenTelemetry
func Init() (func(), error) {
	// Create resource
	res, err := resource.Merge(
		resource.Default(),
		resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceNameKey.String("serverless-redis-proxy"),
			semconv.ServiceVersionKey.String("1.0.0"),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	// Set up propagator
	otel.SetTextMapPropagator(propagation.TraceContext{})

	// Initialize tracing if enabled
	var tracerShutdown func()
	if shouldEnableTracing() {
		tracerShutdown, err = setupTracing(res)
		if err != nil {
			log.Printf("Failed to setup tracing: %v", err)
		}
	}

	// Initialize metrics if enabled
	var metricsShutdown func()
	if shouldEnableMetrics() {
		metricsShutdown, err = setupMetrics(res)
		if err != nil {
			log.Printf("Failed to setup metrics: %v", err)
		}
	}

	// Initialize tracer and meter
	tracer = otel.Tracer("serverless-redis-proxy", trace.WithInstrumentationVersion("1.0.0"))
	meter = otel.Meter("serverless-redis-proxy", metric.WithInstrumentationVersion("1.0.0"))

	// Create metrics instruments
	setupMetricInstruments()

	return func() {
		if tracerShutdown != nil {
			tracerShutdown()
		}
		if metricsShutdown != nil {
			metricsShutdown()
		}
	}, nil
}

// shouldEnableTracing checks if tracing should be enabled
func shouldEnableTracing() bool {
	return os.Getenv("OTEL_ENABLE") == "true" ||
		os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != ""
}

// shouldEnableMetrics checks if metrics should be enabled
func shouldEnableMetrics() bool {
	return os.Getenv("OTEL_ENABLE") == "true" ||
		os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != ""
}

// setupTracing sets up tracing with OTLP exporter
func setupTracing(res *resource.Resource) (func(), error) {
	// Create OTLP trace exporter
	traceExporter, err := otlptracehttp.New(context.Background())
	if err != nil {
		return nil, fmt.Errorf("failed to create trace exporter: %w", err)
	}

	// Create trace provider
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(traceExporter),
		sdktrace.WithResource(res),
	)

	otel.SetTracerProvider(tp)

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := tp.Shutdown(ctx); err != nil {
			log.Printf("Failed to shutdown tracer provider: %v", err)
		}
	}, nil
}

// setupMetrics sets up metrics with OTLP exporter
func setupMetrics(res *resource.Resource) (func(), error) {
	// Create OTLP metric exporter
	metricExporter, err := otlpmetrichttp.New(context.Background())
	if err != nil {
		return nil, fmt.Errorf("failed to create metric exporter: %w", err)
	}

	// Create metric provider
	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(
			metricExporter,
			sdkmetric.WithInterval(10*time.Second),
		)),
	)

	otel.SetMeterProvider(mp)

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := mp.Shutdown(ctx); err != nil {
			log.Printf("Failed to shutdown meter provider: %v", err)
		}
	}, nil
}

// setupMetricInstruments creates the metric instruments
func setupMetricInstruments() {
	var err error

	// Create request counter
	requestCounter, err = meter.Int64Counter(
		"serverless_redis_proxy_http_requests_total",
		metric.WithDescription("Number of HTTP requests"),
		metric.WithUnit("{request}"),
	)
	if err != nil {
		log.Printf("Failed to create request counter: %v", err)
	}

	// Create command counter
	commandCounter, err = meter.Int64Counter(
		"serverless_redis_proxy_redis_commands_total",
		metric.WithDescription("Number of Redis commands executed"),
		metric.WithUnit("{command}"),
	)
	if err != nil {
		log.Printf("Failed to create command counter: %v", err)
	}

	// Create error counter
	errorCounter, err = meter.Int64Counter(
		"serverless_redis_proxy_errors_total",
		metric.WithDescription("Number of errors"),
		metric.WithUnit("{error}"),
	)
	if err != nil {
		log.Printf("Failed to create error counter: %v", err)
	}
	retryCounter, _ = meter.Int64Counter("serverless_redis_proxy_backend_retries_total",
		metric.WithDescription("Backend command retry attempts"))
	topologyCounter, _ = meter.Int64Counter("serverless_redis_proxy_topology_reloads_total",
		metric.WithDescription("Dragonfly topology reloads"))
	unknownOutcomeCounter, _ = meter.Int64Counter("serverless_redis_proxy_unknown_outcomes_total",
		metric.WithDescription("Non-idempotent writes with unknown outcome"))
	databaseCollapseCounter, _ = meter.Int64Counter("serverless_redis_proxy_database_collapses_total",
		metric.WithDescription("Requests whose non-zero database was mapped to database 0"))
	databasePrefixCounter, _ = meter.Int64Counter("serverless_redis_proxy_database_prefixes_total",
		metric.WithDescription("Requests whose non-zero database was namespaced with a db<N>: key prefix"))
	fanoutHistogram, _ = meter.Int64Histogram("serverless_redis_proxy_fanout_width",
		metric.WithDescription("Number of slots contacted by a fan-out command"))
	masterProbeCounter, _ = meter.Int64Counter("serverless_redis_proxy_master_probes_total",
		metric.WithDescription("Dragonfly master reachability and role probes"))
}

func TrackMasterProbe(address string, healthy bool) {
	if masterProbeCounter != nil {
		masterProbeCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("node", address), attribute.Bool("healthy", healthy)))
	}
}

func TrackRetry(command, reason string) {
	if retryCounter != nil {
		retryCounter.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("command", strings.ToLower(command)),
			attribute.String("reason", reason),
		))
	}
}

func TrackTopologyReload(success bool) {
	if topologyCounter != nil {
		topologyCounter.Add(context.Background(), 1, metric.WithAttributes(attribute.Bool("success", success)))
	}
}

func TrackUnknownOutcome(command string) {
	if unknownOutcomeCounter != nil {
		unknownOutcomeCounter.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("command", strings.ToLower(command))))
	}
}

func TrackDatabaseCollapse(command string) {
	if databaseCollapseCounter != nil {
		databaseCollapseCounter.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("command", strings.ToLower(command))))
	}
}

func TrackDatabasePrefix(command string) {
	if databasePrefixCounter != nil {
		databasePrefixCounter.Add(context.Background(), 1,
			metric.WithAttributes(attribute.String("command", strings.ToLower(command))))
	}
}

func TrackFanout(command string, width int) {
	if fanoutHistogram != nil {
		fanoutHistogram.Record(context.Background(), int64(width),
			metric.WithAttributes(attribute.String("command", strings.ToLower(command))))
	}
}

// TrackRequest tracks HTTP requests
func TrackRequest(method string) {
	if requestCounter == nil {
		return
	}

	ctx := context.Background()
	requestCounter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("method", strings.ToLower(method)),
	))
}

// TrackCommand tracks Redis commands
func TrackCommand(command string) {
	if commandCounter == nil {
		return
	}

	ctx := context.Background()
	commandCounter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("command", strings.ToLower(command)),
	))
}

// TrackError tracks errors
func TrackError(errorType string) {
	if errorCounter == nil {
		return
	}

	ctx := context.Background()
	errorCounter.Add(ctx, 1, metric.WithAttributes(
		attribute.String("type", strings.ToLower(errorType)),
	))
}

// WithRedisSpan creates a span for Redis operations
func WithRedisSpan(ctx context.Context, command string, fn func(context.Context) error) error {
	if tracer == nil {
		return fn(ctx)
	}

	spanCtx, span := tracer.Start(ctx, fmt.Sprintf("redis.%s", command))
	defer span.End()

	span.SetAttributes(
		attribute.String("command", command),
	)

	if err := fn(spanCtx); err != nil {
		span.RecordError(err)
		span.SetStatus(2, err.Error()) // 2 = ERROR status code
		return err
	}

	return nil
}

func WithRedisAttempt(ctx context.Context, command string, slot, retry int, fn func(context.Context) error) error {
	if tracer == nil {
		return fn(ctx)
	}
	spanCtx, span := tracer.Start(ctx, fmt.Sprintf("dragonfly.%s.attempt", command))
	defer span.End()
	span.SetAttributes(
		attribute.String("command", strings.ToLower(command)),
		attribute.Int("slot", slot),
		attribute.Int("retry", retry),
	)
	if err := fn(spanCtx); err != nil {
		span.RecordError(err)
		span.SetStatus(2, err.Error())
		return err
	}
	return nil
}

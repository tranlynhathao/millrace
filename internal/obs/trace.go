package obs

import (
	"context"
	"errors"
	"log/slog"
	"os"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Tracer starts every span of the service. Without a collector its spans are
// not recorded, but the caller's trace context is still passed on.
var Tracer = otel.Tracer("github.com/tranlynhathao/millrace")

var propagator = propagation.TraceContext{}

// StartTracing sends spans to the collector OTEL_EXPORTER_OTLP_ENDPOINT
// names, and does nothing when it names none. Call stop before exiting, or
// the last spans are lost.
func StartTracing(ctx context.Context, service string, log *slog.Logger) (stop func(context.Context), err error) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func(context.Context) {}, nil
	}
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	res, err := resource.New(ctx, resource.WithHost(), resource.WithFromEnv(),
		resource.WithAttributes(attribute.String("service.name", "millrace-"+service)))
	if err != nil && !errors.Is(err, resource.ErrPartialResource) {
		return nil, err
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { log.Warn("tracing", "err", err) }))
	provider := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exporter), sdktrace.WithResource(res))
	otel.SetTracerProvider(provider)
	return func(ctx context.Context) {
		if err := provider.Shutdown(ctx); err != nil {
			log.Warn("tracing", "err", err)
		}
	}, nil
}

// Inject writes the trace context of ctx as W3C headers.
func Inject(ctx context.Context, headers map[string]string) {
	propagator.Inject(ctx, propagation.MapCarrier(headers))
}

// Extract continues the trace whose context the headers hold.
func Extract(ctx context.Context, headers map[string]string) context.Context {
	return propagator.Extract(ctx, propagation.MapCarrier(headers))
}

// ExtractMessage continues the trace a queue message belongs to.
func ExtractMessage(ctx context.Context, headers nats.Header) context.Context {
	flat := make(map[string]string, len(headers))
	for key := range headers {
		flat[key] = headers.Get(key)
	}
	return Extract(ctx, flat)
}

// End ends a span, marked as failed when err is not nil.
func End(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

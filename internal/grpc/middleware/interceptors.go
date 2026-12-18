package middleware

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
)

func ServerTracing() grpc.UnaryServerInterceptor {
	tracer := otel.Tracer("tripgo")
	propagator := otel.GetTextMapPropagator()
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		ctx = propagator.Extract(ctx, metadataCarrier(md))
		ctx, span := startSpan(ctx, tracer, info.FullMethod, trace.SpanKindServer)
		defer span.End()
		resp, err := next(ctx, req)
		finishSpan(span, err)
		return resp, err
	}
}

func ServerMetrics(duration metric.Float64Histogram) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		started := time.Now()
		resp, err := next(ctx, req)
		recordDuration(ctx, duration, started, info.FullMethod, err)
		return resp, err
	}
}

func ServerLogging(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		started := time.Now()
		resp, err := next(ctx, req)
		logger.InfoContext(ctx, "gRPC request handled", slog.String("rpc.method", info.FullMethod),
			slog.String("grpc_code", status.Code(err).String()), slog.Duration("duration", time.Since(started)))
		return resp, err
	}
}

func Recover(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "gRPC handler panicked", slog.String("rpc.method", info.FullMethod),
					slog.Any("panic", recovered), slog.String("stack", string(debug.Stack())))
				err = status.Error(grpccodes.Internal, "internal error")
			}
		}()
		return next(ctx, req)
	}
}

func DomainErrors(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		resp, err := next(ctx, req)
		if err == nil {
			return resp, nil
		}
		return nil, domainStatus(ctx, info.FullMethod, logger, err)
	}
}

func domainStatus(ctx context.Context, method string, logger *slog.Logger, err error) error {
	var validation *domain.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(grpccodes.InvalidArgument, validation.Error())
	case errors.Is(err, domain.ErrInvalidRequest):
		return status.Error(grpccodes.InvalidArgument, domain.ErrInvalidRequest.Error())
	case errors.Is(err, domain.ErrTripNotFound):
		return status.Error(grpccodes.NotFound, domain.ErrTripNotFound.Error())
	case errors.Is(err, domain.ErrTripCompleted):
		return status.Error(grpccodes.FailedPrecondition, domain.ErrTripCompleted.Error())
	case errors.Is(err, domain.ErrDriverBusy):
		return status.Error(grpccodes.AlreadyExists, domain.ErrDriverBusy.Error())
	case errors.Is(err, domain.ErrIdempotencyConflict):
		return status.Error(grpccodes.AlreadyExists, domain.ErrIdempotencyConflict.Error())
	default:
		if _, ok := status.FromError(err); ok {
			return err
		}
		logger.ErrorContext(ctx, "gRPC request failed", slog.String("rpc.method", method), slog.Any("error", err))
		return status.Error(grpccodes.Internal, "internal error")
	}
}

func Client(duration metric.Float64Histogram) grpc.UnaryClientInterceptor {
	tracer := otel.Tracer("tripgo")
	propagator := otel.GetTextMapPropagator()
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx, span := startSpan(ctx, tracer, method, trace.SpanKindClient)
		defer span.End()

		md, _ := metadata.FromOutgoingContext(ctx)
		md = md.Copy()
		propagator.Inject(ctx, metadataCarrier(md))
		ctx = metadata.NewOutgoingContext(ctx, md)
		started := time.Now()
		err := invoke(ctx, method, req, reply, cc, opts...)
		recordDuration(ctx, duration, started, method, err)
		finishSpan(span, err)
		return err
	}
}

func startSpan(ctx context.Context, tracer trace.Tracer, method string, kind trace.SpanKind) (context.Context, trace.Span) {
	return tracer.Start(ctx, method, trace.WithSpanKind(kind), trace.WithAttributes(
		attribute.String("rpc.system", "grpc"), attribute.String("rpc.method", method),
	))
}

func finishSpan(span trace.Span, err error) {
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(status.Code(err))))
	if err != nil {
		span.SetStatus(codes.Error, status.Code(err).String())
	}
}

func recordDuration(ctx context.Context, duration metric.Float64Histogram, started time.Time, method string, err error) {
	duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(
		attribute.String("rpc.method", method), attribute.Int("rpc.grpc.status_code", int(status.Code(err))),
	))
}

type metadataCarrier metadata.MD

var _ propagation.TextMapCarrier = metadataCarrier{}

func (c metadataCarrier) Get(key string) string {
	for _, value := range metadata.MD(c).Get(key) {
		return value
	}
	return ""
}

func (c metadataCarrier) Set(key, value string) {
	metadata.MD(c).Set(key, value)
}

func (c metadataCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

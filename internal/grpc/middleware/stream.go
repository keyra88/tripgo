package middleware

import (
	"context"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type streamContext struct {
	grpc.ServerStream
	ctx context.Context
}

func (s streamContext) Context() context.Context { return s.ctx }

func ServerStreaming(duration metric.Float64Histogram, logger *slog.Logger) grpc.StreamServerInterceptor {
	tracer := otel.Tracer("tripgo")
	propagator := otel.GetTextMapPropagator()
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) (err error) {
		ctx := stream.Context()
		md, _ := metadata.FromIncomingContext(ctx)
		ctx = propagator.Extract(ctx, metadataCarrier(md))
		ctx, span := startSpan(ctx, tracer, info.FullMethod, trace.SpanKindServer)
		started := time.Now()

		defer func() {
			if recovered := recover(); recovered != nil {
				logger.ErrorContext(ctx, "gRPC handler panicked", slog.String("rpc.method", info.FullMethod),
					slog.Any("panic", recovered), slog.String("stack", string(debug.Stack())))
				err = status.Error(codes.Internal, "internal error")
			}
			recordDuration(ctx, duration, started, info.FullMethod, err)
			finishSpan(span, err)
			span.End()
			logger.InfoContext(ctx, "gRPC stream closed", slog.String("rpc.method", info.FullMethod),
				slog.String("grpc_code", status.Code(err).String()), slog.Duration("duration", time.Since(started)))
		}()
		if err := next(srv, streamContext{ServerStream: stream, ctx: ctx}); err != nil {
			return domainStatus(ctx, info.FullMethod, logger, err)
		}
		return nil
	}
}

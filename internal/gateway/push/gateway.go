package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
	"github.com/keyra88/tripgo/internal/grpc/middleware"
	"github.com/keyra88/tripgo/internal/infra/resilience"
)

type Gateway struct {
	conn   *grpc.ClientConn
	client pushClient
	cfg    Config
}

type Config struct {
	Timeout, AttemptTimeout time.Duration
	Retry                   *resilience.Retry
	Limiter                 *resilience.Limiter
	Breaker                 *resilience.Breaker
}

func New(addr string, cfg Config, duration metric.Float64Histogram, opts ...grpc.DialOption) (*Gateway, error) {
	conn, err := grpc.NewClient(addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
		grpc.WithChainUnaryInterceptor(middleware.Client(duration)),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}
	return &Gateway{conn: conn, client: pushv1.NewPushServiceClient(conn), cfg: cfg}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
	defer cancel()
	request := &pushv1.SendPushRequest{
		RequestId: uuid.NewString(), RecipientId: driverID.String(),
		Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data: map[string]string{"trip_id": tripID.String()},
	}
	return g.cfg.Retry.Do(ctx, "push.send", func(ctx context.Context) (resilience.Decision, error) {
		permit, err := g.cfg.Breaker.Allow(ctx)
		if err != nil {
			return resilience.Decision{}, err
		}
		if err := g.cfg.Limiter.Allow(ctx); err != nil {
			g.cfg.Breaker.Done(ctx, permit, resilience.Neutral)
			return resilience.Decision{}, err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, g.cfg.AttemptTimeout)
		defer cancel()
		var headers, trailers metadata.MD
		_, err = g.client.SendPush(attemptCtx, request, grpc.Header(&headers), grpc.Trailer(&trailers))
		decision := classify(err, headers, trailers)
		outcome := resilience.Neutral
		if err == nil {
			outcome = resilience.Healthy
		}
		if decision.Retry {
			outcome = resilience.Failed
		}
		g.cfg.Breaker.Done(ctx, permit, outcome)
		if err != nil {
			return decision, fmt.Errorf("send position push: %w", err)
		}
		return decision, nil
	})
}

func classify(err error, headers, trailers metadata.MD) resilience.Decision {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Internal:
		return resilience.Decision{Retry: true}
	case codes.ResourceExhausted:
		decision := resilience.Decision{Retry: true}
		for _, md := range []metadata.MD{headers, trailers} {
			for _, value := range md.Get("retry-after") {
				if delay := resilience.RetryAfter(value, time.Now()); delay != nil {
					decision.After = delay
					return decision
				}
			}
		}
		for _, detail := range status.Convert(err).Details() {
			if info, ok := detail.(*errdetails.RetryInfo); ok && info.RetryDelay != nil && info.RetryDelay.CheckValid() == nil {
				delay := info.RetryDelay.AsDuration()
				if delay >= 0 {
					decision.After = &delay
					break
				}
			}
		}
		return decision
	default:
		return resilience.Decision{}
	}
}

func (g *Gateway) Close() error { return g.conn.Close() }

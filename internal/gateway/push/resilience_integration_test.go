//go:build integration

package push_test

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/keyra88/tripgo/internal/gateway/push"
	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
	"github.com/keyra88/tripgo/internal/infra/resilience"
)

const (
	retryOutcome    = "retry"
	allowedDecision = "allowed"
)

func TestPushRetryAfterAcrossGRPCTransport(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failure  func(context.Context) error
		backoff  time.Duration
		budget   time.Duration
		calls    int
		wantCode codes.Code
	}{
		{name: "zero retry-after trailer overrides backoff", backoff: 5 * time.Second, budget: 2 * time.Second, calls: 2, failure: func(ctx context.Context) error {
			if err := grpc.SetTrailer(ctx, metadata.Pairs("retry-after", "0")); err != nil {
				return err
			}
			return status.Error(codes.ResourceExhausted, "limited")
		}},
		{name: "retry info detail overrides backoff", backoff: 5 * time.Second, budget: 2 * time.Second, calls: 2, failure: func(context.Context) error {
			st, err := status.New(codes.ResourceExhausted, "limited").WithDetails(&errdetails.RetryInfo{RetryDelay: durationpb.New(0)})
			if err != nil {
				return err
			}
			return st.Err()
		}},
		{name: "retry-after header exceeds budget", backoff: time.Millisecond, budget: 800 * time.Millisecond, calls: 1, wantCode: codes.DeadlineExceeded, failure: func(ctx context.Context) error {
			if err := grpc.SetHeader(ctx, metadata.Pairs("retry-after", "10")); err != nil {
				return err
			}
			return status.Error(codes.ResourceExhausted, "limited")
		}},
		{name: "permanent error stops retry", backoff: time.Millisecond, budget: 2 * time.Second, calls: 1, wantCode: codes.InvalidArgument, failure: func(context.Context) error {
			return status.Error(codes.InvalidArgument, "bad request")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			requests := make(chan *pushv1.SendPushRequest, 3)
			gateway, reader := newTransportGateway(t, tc.budget, resilience.Policy{MaxAttempts: 3, Initial: tc.backoff, Max: tc.backoff, Multiplier: 2}, 10, healthyBreakerConfig(), func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
				requests <- req
				if calls.Add(1) == 1 {
					return nil, tc.failure(ctx)
				}
				return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
			})
			trip, driver := uuid.New(), uuid.New()
			err := gateway.RequestPosition(t.Context(), trip, driver)
			require.EqualValues(t, tc.calls, calls.Load())
			switch tc.wantCode {
			case codes.OK:
				require.NoError(t, err)
				first, second := <-requests, <-requests
				require.Equal(t, first.RequestId, second.RequestId)
				require.Equal(t, trip.String(), second.Data["trip_id"])
				require.Equal(t, driver.String(), second.RecipientId)
				require.Equal(t, map[string]int64{retryOutcome: 1, "success": 1}, counterValues(t, reader, "tripgo.retry.attempts", "outcome"))
			case codes.DeadlineExceeded:
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, map[string]int64{retryOutcome: 1, "exhausted": 1}, counterValues(t, reader, "tripgo.retry.attempts", "outcome"))
			default:
				require.Equal(t, tc.wantCode, status.Code(err))
			}
			require.Equal(t, map[string]int64{allowedDecision: int64(tc.calls)}, counterValues(t, reader, "tripgo.ratelimit.decisions", "result"))
		})
	}
}

func TestPushSharedRateLimitCountsRetriesAndConcurrentRPCs(t *testing.T) {
	var calls atomic.Int32
	gateway, reader := newTransportGateway(t, 3*time.Second, resilience.Policy{MaxAttempts: 3, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 2}, 5, healthyBreakerConfig(), func(_ context.Context, _ *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		if calls.Add(1) == 1 {
			return nil, status.Error(codes.Unavailable, "temporary failure")
		}
		return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
	})
	require.NoError(t, gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()))
	require.EqualValues(t, 2, calls.Load())
	const concurrent = 10
	start := make(chan struct{})
	results := make(chan error, concurrent)
	var wg sync.WaitGroup
	for range concurrent {
		wg.Go(func() { <-start; results <- gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()) })
	}
	close(start)
	wg.Wait()
	close(results)
	successes, throttled := 0, 0
	for err := range results {
		if err == nil {
			successes++
			continue
		}
		require.ErrorIs(t, err, resilience.ErrThrottled)
		throttled++
	}
	require.Equal(t, 3, successes)
	require.Equal(t, 7, throttled)
	require.EqualValues(t, 5, calls.Load())
	require.Equal(t, map[string]int64{allowedDecision: 5, "throttled": 7}, counterValues(t, reader, "tripgo.ratelimit.decisions", "result"))
	require.Equal(t, map[string]int64{retryOutcome: 1, "success": 4}, counterValues(t, reader, "tripgo.retry.attempts", "outcome"))
}

func TestPushCircuitBreakerIgnoresLateSuccessAndSerializesRecoveryProbes(t *testing.T) {
	old, fail, probe := uuid.New(), uuid.New(), uuid.New()
	oldStarted, oldRelease := make(chan struct{}), make(chan struct{})
	probeStarted, probeRelease := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	gateway, reader := newTransportGateway(t, 8*time.Second, resilience.Policy{MaxAttempts: 1, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 2}, 20, resilience.BreakerConfig{Failures: 1, Successes: 2, OpenTimeout: time.Second}, func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
		calls.Add(1)
		switch req.RecipientId {
		case old.String():
			close(oldStarted)
			select {
			case <-oldRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case fail.String():
			return nil, status.Error(codes.Unavailable, "outage")
		case probe.String():
			close(probeStarted)
			select {
			case <-probeRelease:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	oldResult := make(chan error, 1)
	go func() { oldResult <- gateway.RequestPosition(ctx, uuid.New(), old) }()
	awaitSignal(t, ctx, oldStarted)
	require.Equal(t, codes.Unavailable, status.Code(gateway.RequestPosition(ctx, uuid.New(), fail)))
	require.ErrorIs(t, gateway.RequestPosition(ctx, uuid.New(), uuid.New()), resilience.ErrCircuitOpen)
	close(oldRelease)
	select {
	case err := <-oldResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.ErrorIs(t, gateway.RequestPosition(ctx, uuid.New(), uuid.New()), resilience.ErrCircuitOpen)
	require.EqualValues(t, 2, calls.Load())

	probeResult := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			err := gateway.RequestPosition(ctx, uuid.New(), probe)
			if !errors.Is(err, resilience.ErrCircuitOpen) {
				probeResult <- err
				return
			}
			select {
			case <-ctx.Done():
				probeResult <- ctx.Err()
				return
			case <-ticker.C:
			}
		}
	}()
	awaitSignal(t, ctx, probeStarted)
	const concurrent = 8
	results := make(chan error, concurrent)
	var wg sync.WaitGroup
	for range concurrent {
		wg.Go(func() { results <- gateway.RequestPosition(ctx, uuid.New(), uuid.New()) })
	}
	wg.Wait()
	close(results)
	for err := range results {
		require.ErrorIs(t, err, resilience.ErrCircuitOpen)
	}
	require.EqualValues(t, 3, calls.Load())
	close(probeRelease)
	select {
	case err := <-probeResult:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NotContains(t, counterValues(t, reader, "tripgo.circuitbreaker.transitions", "to"), "closed")
	require.NoError(t, gateway.RequestPosition(ctx, uuid.New(), uuid.New()))
	require.NoError(t, gateway.RequestPosition(ctx, uuid.New(), uuid.New()))
	require.EqualValues(t, 5, calls.Load())
	require.Equal(t, map[string]int64{"open": 1, "half-open": 1, "closed": 1}, counterValues(t, reader, "tripgo.circuitbreaker.transitions", "to"))
	require.Equal(t, map[string]int64{allowedDecision: 5}, counterValues(t, reader, "tripgo.ratelimit.decisions", "result"))
}

func healthyBreakerConfig() resilience.BreakerConfig {
	return resilience.BreakerConfig{Failures: 100, Successes: 2, OpenTimeout: time.Second}
}

func newTransportGateway(t *testing.T, budget time.Duration, policy resilience.Policy, burst int, breakerConfig resilience.BreakerConfig, send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)) (*push.Gateway, *sdkmetric.ManualReader) {
	t.Helper()
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	pushv1.RegisterPushServiceServer(server, stubServer{send: send})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })
	meter := provider.Meter("test")
	retry, err := resilience.NewRetry(policy, meter, slog.Default())
	require.NoError(t, err)
	limiter, err := resilience.NewLimiter(0.0001, burst, meter, slog.Default())
	require.NoError(t, err)
	breaker, err := resilience.NewBreaker(breakerConfig, meter)
	require.NoError(t, err)
	duration, err := meter.Float64Histogram("rpc.client.duration")
	require.NoError(t, err)
	gateway, err := push.New(listener.Addr().String(), push.Config{Timeout: budget, AttemptTimeout: budget, Retry: retry, Limiter: limiter, Breaker: breaker}, duration)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, gateway.Close()) })
	return gateway, reader
}

func counterValues(t *testing.T, reader *sdkmetric.ManualReader, name, label string) map[string]int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	values := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == name {
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				for _, point := range sum.DataPoints {
					v, ok := point.Attributes.Value(attribute.Key(label))
					require.True(t, ok)
					values[v.AsString()] += point.Value
				}
			}
		}
	}
	return values
}

func awaitSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

package push

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
	"github.com/keyra88/tripgo/internal/infra/resilience"
)

func TestClassifyPushErrors(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded, codes.Internal, codes.ResourceExhausted} {
		require.True(t, classify(status.Error(code, "temporary"), nil, nil).Retry)
	}
	for _, code := range []codes.Code{codes.InvalidArgument, codes.PermissionDenied, codes.NotFound, codes.Canceled, codes.Unauthenticated} {
		require.False(t, classify(status.Error(code, "permanent"), nil, nil).Retry)
	}
	decision := classify(status.Error(codes.ResourceExhausted, "limited"), nil, metadata.Pairs("retry-after", "4"))
	require.True(t, decision.Retry)
	require.Equal(t, 4*time.Second, *decision.After)
}

func TestGatewayRetryBudgetAndStableID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockpushClient(ctrl)
		m := noop.NewMeterProvider().Meter("test")
		retry, err := resilience.NewRetry(resilience.Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}, m, slog.Default())
		require.NoError(t, err)
		limiter, err := resilience.NewLimiter(10, 4, m, slog.Default())
		require.NoError(t, err)
		breaker, err := resilience.NewBreaker(resilience.BreakerConfig{Failures: 10, Successes: 1, OpenTimeout: time.Second}, m)
		require.NoError(t, err)
		gateway := &Gateway{client: client, cfg: Config{Timeout: 250 * time.Millisecond, AttemptTimeout: 100 * time.Millisecond, Retry: retry, Limiter: limiter, Breaker: breaker}}
		var requestID string
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			requestID = req.RequestId
			<-ctx.Done()
			return nil, status.Error(codes.DeadlineExceeded, "timeout")
		})
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *pushv1.SendPushRequest, _ ...grpc.CallOption) (*pushv1.SendPushResponse, error) {
			require.Equal(t, requestID, req.RequestId)
			<-ctx.Done()
			return nil, status.Error(codes.DeadlineExceeded, "timeout")
		})
		start := time.Now()
		err = gateway.RequestPosition(t.Context(), uuid.New(), uuid.New())
		require.Error(t, err)
		require.Equal(t, 250*time.Millisecond, time.Since(start))
	})
}

func TestGatewayOpenCircuitDoesNotCallNetwork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockpushClient(ctrl)
		m := noop.NewMeterProvider().Meter("test")
		retry, err := resilience.NewRetry(resilience.Policy{MaxAttempts: 1, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}, m, slog.Default())
		require.NoError(t, err)
		limiter, err := resilience.NewLimiter(10, 4, m, slog.Default())
		require.NoError(t, err)
		breaker, err := resilience.NewBreaker(resilience.BreakerConfig{Failures: 1, Successes: 1, OpenTimeout: time.Second}, m)
		require.NoError(t, err)
		gateway := &Gateway{client: client, cfg: Config{Timeout: time.Second, AttemptTimeout: time.Second, Retry: retry, Limiter: limiter, Breaker: breaker}}
		client.EXPECT().SendPush(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Unavailable, "outage"))
		require.Error(t, gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()))
		start := time.Now()
		require.ErrorIs(t, gateway.RequestPosition(t.Context(), uuid.New(), uuid.New()), resilience.ErrCircuitOpen)
		require.Equal(t, start, time.Now())
	})
}

package push_test

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/keyra88/tripgo/internal/gateway/push"
	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
	"github.com/keyra88/tripgo/internal/infra/resilience"
)

type stubServer struct {
	pushv1.UnimplementedPushServiceServer
	send func(context.Context, *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error)
}

func (s stubServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	return s.send(ctx, req)
}

func TestPushGatewayRequestAndStatusMetrics(t *testing.T) {
	trip, accepted, unavailable, exhausted, slow := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	received := make(chan *pushv1.SendPushRequest, 4)
	pushv1.RegisterPushServiceServer(server, stubServer{
		send: func(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
			received <- req
			switch req.GetRecipientId() {
			case unavailable.String():
				return nil, status.Error(codes.Unavailable, "unavailable")
			case exhausted.String():
				return nil, status.Error(codes.ResourceExhausted, "limited")
			case slow.String():
				<-ctx.Done()
				return nil, status.FromContextError(ctx.Err()).Err()
			default:
				return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
			}
		},
	})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, meter.Shutdown(context.WithoutCancel(t.Context()))) })
	duration, err := meter.Meter("test").Float64Histogram("rpc.client.duration")
	require.NoError(t, err)
	m := noop.NewMeterProvider().Meter("resilience")
	retry, err := resilience.NewRetry(resilience.Policy{MaxAttempts: 1, Initial: time.Millisecond, Max: time.Millisecond, Multiplier: 2}, m, slog.Default())
	require.NoError(t, err)
	limiter, err := resilience.NewLimiter(100, 10, m, slog.Default())
	require.NoError(t, err)
	breaker, err := resilience.NewBreaker(resilience.BreakerConfig{Failures: 10, Successes: 1, OpenTimeout: time.Second}, m)
	require.NoError(t, err)
	gateway, err := push.New("passthrough:///test", push.Config{Timeout: 500 * time.Millisecond, AttemptTimeout: 500 * time.Millisecond, Retry: retry, Limiter: limiter, Breaker: breaker}, duration,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, gateway.Close()) })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, tc := range []struct {
		id   uuid.UUID
		code codes.Code
	}{
		{id: accepted, code: codes.OK},
		{id: unavailable, code: codes.Unavailable},
		{id: exhausted, code: codes.ResourceExhausted},
		{id: slow, code: codes.DeadlineExceeded},
	} {
		err := gateway.RequestPosition(ctx, trip, tc.id)
		require.Equal(t, tc.code, status.Code(err), "%v", err)
		select {
		case req := <-received:
			_, err := uuid.Parse(req.GetRequestId())
			require.NoError(t, err)
			require.Equal(t, tc.id.String(), req.GetRecipientId())
			require.Equal(t, pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, req.GetKind())
			require.Equal(t, trip.String(), req.GetData()["trip_id"])
		case <-ctx.Done():
			t.Fatal("gateway did not send the request")
		}
	}

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &collected))
	require.Len(t, collected.ScopeMetrics, 1)
	require.Len(t, collected.ScopeMetrics[0].Metrics, 1)
	histogram, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
	require.True(t, ok)
	counts := make(map[int64]uint64)
	for _, point := range histogram.DataPoints {
		code, exists := point.Attributes.Value(attribute.Key("rpc.grpc.status_code"))
		require.True(t, exists)
		counts[code.AsInt64()] = point.Count
	}
	require.Equal(t, map[int64]uint64{
		int64(codes.OK): 1, int64(codes.Unavailable): 1, int64(codes.ResourceExhausted): 1, int64(codes.DeadlineExceeded): 1,
	}, counts)
}

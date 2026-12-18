package push

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
	"github.com/keyra88/tripgo/internal/grpc/middleware"
)

type Gateway struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
}

func New(addr string, timeout time.Duration, duration metric.Float64Histogram, opts ...grpc.DialOption) (*Gateway, error) {
	conn, err := grpc.NewClient(addr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(middleware.Client(duration)),
	}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("create push gRPC client: %w", err)
	}
	return &Gateway{conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

func (g *Gateway) RequestPosition(ctx context.Context, tripID, driverID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, g.timeout)
	defer cancel()

	_, err := g.client.SendPush(ctx, &pushv1.SendPushRequest{
		RequestId:   uuid.NewString(),
		RecipientId: driverID.String(),
		Kind:        pushv1.PushKind_PUSH_KIND_REQUEST_POSITION,
		Data:        map[string]string{"trip_id": tripID.String()},
	})
	if err != nil {
		return fmt.Errorf("send position push: %w", err)
	}
	return nil
}

func (g *Gateway) Close() error {
	return g.conn.Close()
}

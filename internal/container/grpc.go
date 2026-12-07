package container

import (
	"context"
	"fmt"
	"log/slog"
	"net"

	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/middleware"
	tripgrpc "github.com/keyra88/tripgo/internal/grpc/trip"
)

type grpcServer struct {
	server *grpc.Server
	health *health.Server
	addr   string
}

func newGRPCServer(addr string, usecases tripgrpc.Usecases, duration metric.Float64Histogram, logger *slog.Logger) *grpcServer {
	server := grpc.NewServer(grpc.ChainStreamInterceptor(middleware.ServerStreaming(duration, logger)), grpc.ChainUnaryInterceptor(
		middleware.ServerTracing(), middleware.ServerMetrics(duration), middleware.ServerLogging(logger),
		middleware.Recover(logger), middleware.DomainErrors(logger),
	))
	tripv1.RegisterTripServiceServer(server, tripgrpc.New(usecases))
	checks := health.NewServer()
	checks.SetServingStatus(tripv1.TripService_ServiceDesc.ServiceName, healthv1.HealthCheckResponse_SERVING)
	healthv1.RegisterHealthServer(server, checks)
	reflection.Register(server)
	return &grpcServer{server: server, health: checks, addr: addr}
}

func (s *grpcServer) serve(ctx context.Context) error {
	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(ctx, "tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	if err := s.server.Serve(listener); err != nil {
		return fmt.Errorf("serve gRPC: %w", err)
	}
	return nil
}

func (s *grpcServer) shutdown(ctx context.Context) error {
	s.health.Shutdown()
	done := make(chan struct{})
	go func() {
		s.server.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		s.server.Stop()
		return ctx.Err()
	}
}

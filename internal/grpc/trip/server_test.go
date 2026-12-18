package trip_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/middleware"
	tripgrpc "github.com/keyra88/tripgo/internal/grpc/trip"
	"github.com/keyra88/tripgo/internal/usecase/trip/create"
)

func TestTripRPCStatusCodes(t *testing.T) {
	id := uuid.New()
	now := time.Now().UTC()
	point := &tripv1.Coordinates{Latitude: proto.Float64(58), Longitude: proto.Float64(39)}
	stored := &domain.Trip{ID: id, UserID: id, DriverID: id, Price: 125, StartedAt: now, Status: domain.StatusActive}
	position := &domain.Position{ID: 42, TripID: id, RecordedAt: now}
	cases := []struct {
		name string
		err  error
		code codes.Code
	}{
		{name: "success", code: codes.OK},
		{name: "invalid argument", err: domain.NewValidationError("price", "invalid value"), code: codes.InvalidArgument},
		{name: "missing trip", err: domain.ErrTripNotFound, code: codes.NotFound},
		{name: "completed trip", err: domain.ErrTripCompleted, code: codes.FailedPrecondition},
		{name: "driver busy", err: domain.ErrDriverBusy, code: codes.AlreadyExists},
		{name: "internal error", err: errors.New("db secret"), code: codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var usecaseErr error
			if tc.err != nil {
				usecaseErr = fmt.Errorf("wrapped: %w", tc.err)
			}
			client := tripClient(t, tripgrpc.Usecases{
				Create: func(_ context.Context, in create.CreateTripInput) (*domain.Trip, bool, error) {
					assertTripInput(t, in, id)
					return stored, false, usecaseErr
				},
				Get: func(_ context.Context, _ uuid.UUID) (*domain.Trip, error) {
					return stored, usecaseErr
				},
				Finish: func(_ context.Context, _ uuid.UUID) (*domain.Trip, error) {
					return stored, usecaseErr
				},
				AddPosition: func(_ context.Context, in domain.Position) (*domain.Position, error) {
					assertPositionInput(t, in, id, now)
					return position, usecaseErr
				},
				ListPositions: func(_ context.Context, _ uuid.UUID) ([]domain.Position, error) {
					return []domain.Position{*position}, usecaseErr
				},
			})

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			key := id.String()
			trip, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
				UserId: key, DriverId: key, StartPoint: point, EndPoint: point, Price: proto.Int64(125), IdempotencyKey: &key,
			})
			checkRPC(t, "CreateTrip", tc.code, err)
			got, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: key})
			checkRPC(t, "GetTrip", tc.code, err)
			finished, err := client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: key})
			checkRPC(t, "FinishTrip", tc.code, err)
			saved, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
				TripId: key, Coordinates: point, RecordedAt: timestamppb.New(now),
			})
			checkRPC(t, "AddPosition", tc.code, err)
			listed, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{
				TripId: key, From: timestamppb.New(now), To: timestamppb.New(now), Limit: 1,
			})
			checkRPC(t, "ListPositions", tc.code, err)

			if tc.code == codes.OK {
				require.Equal(t, key, trip.GetId())
				require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, trip.GetStatus())
				require.True(t, proto.Equal(trip, got))
				require.True(t, proto.Equal(trip, finished))
				require.Len(t, listed.GetPositions(), 1)
				require.True(t, proto.Equal(saved, listed.GetPositions()[0]))
			}
		})
	}
}

func TestTripRPCRejectsMalformedRequests(t *testing.T) {
	client := tripClient(t, tripgrpc.Usecases{})
	id := uuid.NewString()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	_, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{})
	checkRPC(t, "CreateTrip", codes.InvalidArgument, err)
	_, err = client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: "bad"})
	checkRPC(t, "GetTrip", codes.InvalidArgument, err)
	_, err = client.FinishTrip(ctx, &tripv1.FinishTripRequest{})
	checkRPC(t, "FinishTrip", codes.InvalidArgument, err)
	_, err = client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: id, Coordinates: &tripv1.Coordinates{Latitude: proto.Float64(0), Longitude: proto.Float64(0)},
	})
	checkRPC(t, "AddPosition", codes.InvalidArgument, err)
	_, err = client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id, Limit: -1})
	checkRPC(t, "ListPositions", codes.InvalidArgument, err)
}

func TestTripRPCRejectsMissingCoordinateFields(t *testing.T) {
	client := tripClient(t, tripgrpc.Usecases{})
	id := uuid.NewString()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	complete := &tripv1.Coordinates{Latitude: proto.Float64(0), Longitude: proto.Float64(0)}
	for _, missing := range []*tripv1.Coordinates{
		{},
		{Latitude: proto.Float64(0)},
		{Longitude: proto.Float64(0)},
	} {
		request := &tripv1.CreateTripRequest{
			UserId: id, DriverId: id, Price: proto.Int64(1),
			StartPoint: missing, EndPoint: complete,
		}
		_, err := client.CreateTrip(ctx, request)
		checkRPC(t, tripv1.TripService_CreateTrip_FullMethodName, codes.InvalidArgument, err)

		request.StartPoint, request.EndPoint = complete, missing
		_, err = client.CreateTrip(ctx, request)
		checkRPC(t, tripv1.TripService_CreateTrip_FullMethodName, codes.InvalidArgument, err)

		_, err = client.AddPosition(ctx, &tripv1.AddPositionRequest{
			TripId: id, Coordinates: missing, RecordedAt: timestamppb.Now(),
		})
		checkRPC(t, tripv1.TripService_AddPosition_FullMethodName, codes.InvalidArgument, err)
	}
}

func TestTripRPCRecoversFromPanic(t *testing.T) {
	client := tripClient(t, tripgrpc.Usecases{Get: func(context.Context, uuid.UUID) (*domain.Trip, error) {
		panic("private cause")
	}})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: uuid.NewString()})
	checkRPC(t, "GetTrip", codes.Internal, err)
}

func tripClient(t *testing.T, usecases tripgrpc.Usecases) tripv1.TripServiceClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	duration, err := noop.NewMeterProvider().Meter("test").Float64Histogram("rpc.server.duration")
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(
		middleware.ServerTracing(), middleware.ServerMetrics(duration), middleware.ServerLogging(logger),
		middleware.Recover(logger), middleware.DomainErrors(logger),
	))
	tripv1.RegisterTripServiceServer(server, tripgrpc.New(usecases))
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		server.Stop()
		<-done
	})
	conn, err := grpc.NewClient("passthrough:///trip-test",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return tripv1.NewTripServiceClient(conn)
}

func checkRPC(t *testing.T, method string, expected codes.Code, err error) {
	t.Helper()
	require.Equal(t, expected, status.Code(err), "%s: %v", method, err)
	if expected == codes.Internal {
		require.Equal(t, "internal error", status.Convert(err).Message())
	}
}

func assertTripInput(t *testing.T, in create.CreateTripInput, expected uuid.UUID) {
	t.Helper()
	if in.UserID != expected || in.DriverID != expected || in.IdempotencyKey == nil || *in.IdempotencyKey != expected ||
		in.Price != 125 || in.StartPoint != (domain.Point{Latitude: 58, Longitude: 39}) || in.StartPoint != in.EndPoint {
		t.Errorf("unexpected converted trip input: %+v", in)
	}
}

func assertPositionInput(t *testing.T, in domain.Position, expected uuid.UUID, at time.Time) {
	t.Helper()
	if in.TripID != expected || in.Coordinates != (domain.Point{Latitude: 58, Longitude: 39}) || !in.RecordedAt.Equal(at) {
		t.Errorf("unexpected converted position: %+v", in)
	}
}

//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/keyra88/tripgo/api"
	"github.com/keyra88/tripgo/internal/config"
	"github.com/keyra88/tripgo/internal/container"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
)

func TestWatchTripPositionsAcrossTransports(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.GRPCAddr = loopbackAddress(t)
	cfg.HTTPAddr = ephemeralHTTPAddr

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cnt, err := container.New(ctx, cfg)
	require.NoError(t, err)
	shutdown := sync.OnceValue(func() error {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), cfg.ShutdownTimeout)
		defer cancel()
		return cnt.Shutdown(ctx)
	})
	t.Cleanup(func() { require.NoError(t, shutdown()) })
	cleanDB(t, cnt.Pool)
	cnt.Start(t.Context())

	conn, err := grpc.NewClient(cfg.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	client := tripv1.NewTripServiceClient(conn)

	trip := createWatchTrip(t, ctx, client)
	first := watchActiveTrip(t, ctx, client, trip)
	second := watchActiveTrip(t, ctx, client, trip)
	base := "/api/v1/trips/" + trip
	at := time.Now().UTC().Truncate(time.Microsecond)
	resp := positionRequest(cnt.Server.Handler, http.MethodPost, base+"/positions", positionBody(t, at))
	require.Equal(t, http.StatusCreated, resp.Code, resp.Body.String())
	var httpPosition api.TripPosition
	require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &httpPosition))

	grpcPosition, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: trip, RecordedAt: timestamppb.New(at.Add(time.Second)),
		Coordinates: &tripv1.Coordinates{Latitude: proto.Float64(58.2), Longitude: proto.Float64(39.9)},
	})
	require.NoError(t, err)
	resp = positionRequest(cnt.Server.Handler, http.MethodPost, base+"/finish", nil)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

	for _, stream := range []grpc.ServerStreamingClient[tripv1.Position]{first, second} {
		fromHTTP, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, httpPosition.Id, fromHTTP.GetId())
		require.Equal(t, trip, fromHTTP.GetTripId())
		require.True(t, at.Equal(fromHTTP.GetRecordedAt().AsTime()))
		fromGRPC, err := stream.Recv()
		require.NoError(t, err)
		require.True(t, proto.Equal(grpcPosition, fromGRPC))
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
	for _, tc := range []struct {
		id   string
		code codes.Code
	}{
		{id: trip, code: codes.FailedPrecondition},
		{id: uuid.NewString(), code: codes.NotFound},
		{id: "invalid", code: codes.InvalidArgument},
	} {
		stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: tc.id})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.Equal(t, tc.code, status.Code(err))
	}

	active := createWatchTrip(t, ctx, client)
	stream := watchActiveTrip(t, ctx, client, active)
	require.NoError(t, shutdown())
	_, err = stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func createWatchTrip(t *testing.T, ctx context.Context, client tripv1.TripServiceClient) string {
	t.Helper()
	trip, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
		UserId: uuid.NewString(), DriverId: uuid.NewString(),
		Price:      proto.Int64(1),
		StartPoint: &tripv1.Coordinates{Latitude: proto.Float64(0), Longitude: proto.Float64(0)},
		EndPoint:   &tripv1.Coordinates{Latitude: proto.Float64(1), Longitude: proto.Float64(0)},
	}, grpc.WaitForReady(true))
	require.NoError(t, err)
	return trip.GetId()
}

func watchActiveTrip(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, trip string) grpc.ServerStreamingClient[tripv1.Position] {
	t.Helper()
	stream, err := client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: trip})
	require.NoError(t, err)
	_, err = stream.Header()
	require.NoError(t, err)
	return stream
}

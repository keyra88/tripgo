package watchpositions_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/middleware"
	tripgrpc "github.com/keyra88/tripgo/internal/grpc/trip"
	"github.com/keyra88/tripgo/internal/grpc/trip/watchpositions"
	"github.com/keyra88/tripgo/internal/model"
	"github.com/keyra88/tripgo/internal/usecase/trip/positionstream"
)

type fixture struct {
	hub    *positionstream.Hub
	id     uuid.UUID
	client tripv1.TripServiceClient
	save   positionstream.SavePosition
	finish positionstream.FinishTrip
	ended  <-chan endEvent
}

type endEvent struct {
	name string
	code codes.Code
}

type watchStats struct {
	events chan endEvent
}

func (h *watchStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (h *watchStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if end, ok := event.(*stats.End); ok {
		names := metadata.ValueFromIncomingContext(ctx, "watcher")
		if len(names) != 0 {
			h.events <- endEvent{name: names[0], code: status.Code(end.Error)}
		}
	}
}

func (h *watchStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (h *watchStats) HandleConn(context.Context, stats.ConnStats)                       {}

func newWatchFixture(t *testing.T, buffer int) fixture {
	t.Helper()
	ignoreExisting := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, ignoreExisting) })
	hub := positionstream.New(buffer)
	id := uuid.New()
	events := make(chan endEvent, 8)
	dur, err := noop.NewMeterProvider().Meter("test").Float64Histogram("rpc.server.duration")
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	server := grpc.NewServer(
		grpc.StatsHandler(&watchStats{events: events}),
		grpc.StreamInterceptor(middleware.ServerStreaming(dur, logger)),
	)
	get := func(_ context.Context, tripID uuid.UUID) (*model.Trip, error) {
		if tripID != id {
			return nil, domain.ErrTripNotFound
		}
		return &model.Trip{ID: tripID, Status: model.StatusActive}, nil
	}
	tripv1.RegisterTripServiceServer(server, tripgrpc.New(tripgrpc.Usecases{
		WatchPositions: watchpositions.New(hub, get, time.Second),
	}))
	listener := bufconn.Listen(1 << 20)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve(listener)
	}()
	t.Cleanup(func() {
		hub.Shutdown()
		server.Stop()
		<-done
	})
	conn, err := grpc.NewClient("passthrough:///position-watch",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStaticStreamWindowSize(64<<10), grpc.WithStaticConnWindowSize(1<<20),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	save := hub.WithSavedPositions(func(_ context.Context, position model.Position) (*model.Position, error) {
		return &position, nil
	})
	finish := hub.WithFinishedTrips(func(_ context.Context, id uuid.UUID) (*model.Trip, error) {
		return &model.Trip{ID: id, Status: model.StatusCompleted}, nil
	})
	return fixture{hub: hub, id: id, client: tripv1.NewTripServiceClient(conn), save: save, finish: finish, ended: events}
}

func (f fixture) watch(t *testing.T, ctx context.Context, name string) grpc.ServerStreamingClient[tripv1.Position] {
	t.Helper()
	ctx = metadata.AppendToOutgoingContext(ctx, "watcher", name)
	stream, err := f.client.WatchTripPositions(ctx, &tripv1.WatchTripPositionsRequest{TripId: f.id.String()})
	require.NoError(t, err)
	_, err = stream.Header()
	require.NoError(t, err)
	return stream
}

func (f fixture) publish(t *testing.T, ctx context.Context, id int64) {
	t.Helper()
	_, err := f.save(ctx, model.Position{
		ID: id, TripID: f.id, Coordinates: model.Point{Latitude: 58.2, Longitude: 39.9}, RecordedAt: time.Now().UTC(),
	})
	require.NoError(t, err)
}

func assertNextPosition(t *testing.T, stream grpc.ServerStreamingClient[tripv1.Position], id int64) {
	t.Helper()
	position, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, id, position.GetId())
}

func TestWatchTripPositionsBroadcastsAndClosesOnFinish(t *testing.T) {
	f := newWatchFixture(t, 4)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f.publish(t, ctx, 1)
	first := f.watch(t, ctx, "first")
	second := f.watch(t, ctx, "second")
	f.publish(t, ctx, 2)
	f.publish(t, ctx, 3)
	_, err := f.finish(ctx, f.id)
	require.NoError(t, err)

	for _, stream := range []grpc.ServerStreamingClient[tripv1.Position]{first, second} {
		assertNextPosition(t, stream, 2)
		assertNextPosition(t, stream, 3)
		_, err := stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
}

func TestWatchTripPositionsEndsOnDisconnectAndShutdown(t *testing.T) {
	f := newWatchFixture(t, 4)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clientCtx, disconnect := context.WithCancel(ctx)
	stream := f.watch(t, clientCtx, "disconnect")
	disconnect()
	_, err := stream.Recv()
	require.Equal(t, codes.Canceled, status.Code(err))
	select {
	case event := <-f.ended:
		require.Equal(t, "disconnect", event.name)
	case <-ctx.Done():
		t.Fatal("disconnected stream did not exit")
	}

	stream = f.watch(t, ctx, "shutdown")
	f.hub.Shutdown()
	_, err = stream.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))
}

func TestWatchTripPositionsClosesSlowClientUnderFlowControl(t *testing.T) {
	f := newWatchFixture(t, 64)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	slow := f.watch(t, ctx, "slow")
	fast := f.watch(t, ctx, "fast")
	var lastID int64
	for id := int64(1); id <= 10_000; id++ {
		f.publish(t, ctx, id)
		assertNextPosition(t, fast, id)
		select {
		case event := <-f.ended:
			require.Equal(t, "slow", event.name)
			require.Equal(t, codes.ResourceExhausted, event.code)
			lastID = id
		default:
		}
		if lastID != 0 {
			break
		}
	}
	require.Positive(t, lastID, "slow stream must exit before its client starts reading")

	f.publish(t, ctx, lastID+1)
	assertNextPosition(t, fast, lastID+1)
	for {
		_, err := slow.Recv()
		if err != nil {
			require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
			break
		}
	}
}

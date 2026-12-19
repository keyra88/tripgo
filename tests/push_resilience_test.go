//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/keyra88/tripgo/api"
	"github.com/keyra88/tripgo/internal/config"
	"github.com/keyra88/tripgo/internal/container"
	pushv1 "github.com/keyra88/tripgo/internal/generated/push/v1"
	"github.com/keyra88/tripgo/internal/infra/resilience"
)

type outagePushServer struct {
	pushv1.UnimplementedPushServiceServer
	healthy   atomic.Bool
	failed    chan string
	succeeded chan string
}

func (s *outagePushServer) SendPush(ctx context.Context, req *pushv1.SendPushRequest) (*pushv1.SendPushResponse, error) {
	trip := req.GetData()["trip_id"]
	if !s.healthy.Load() {
		select {
		case s.failed <- trip:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return nil, status.Error(codes.Unavailable, "simulated Push outage")
	}
	select {
	case s.succeeded <- trip:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &pushv1.SendPushResponse{MessageId: uuid.NewString()}, nil
}

func TestFinishAndOutboxRemainAvailableDuringPushOutage(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var listenerConfig net.ListenConfig
	listener, err := listenerConfig.Listen(ctx, "tcp", ephemeralHTTPAddr)
	require.NoError(t, err)
	pushServer := &outagePushServer{failed: make(chan string, 256), succeeded: make(chan string, 256)}
	grpcServer := grpc.NewServer()
	pushv1.RegisterPushServiceServer(grpcServer, pushServer)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	cfg.PushGRPCAddr = listener.Addr().String()
	cfg.HTTPAddr = ephemeralHTTPAddr
	cfg.GRPCAddr = loopbackAddress(t)
	cfg.PositionCheckInterval = 30 * time.Millisecond
	cfg.PositionStaleAfter = 10 * time.Millisecond
	cfg.PositionWorkers = 2
	cfg.PushRequestTimeout = time.Second
	cfg.Resilience.PushAttemptTimeout = 300 * time.Millisecond
	cfg.Resilience.Retry = resilience.Policy{MaxAttempts: 3, Initial: time.Millisecond, Max: 10 * time.Millisecond, Multiplier: 2}
	cfg.Resilience.RateRPS = 100
	cfg.Resilience.RateBurst = 10
	cfg.Resilience.Breaker = resilience.BreakerConfig{Failures: 1, Successes: 2, OpenTimeout: 100 * time.Millisecond}
	cfg.Resilience.OutboxPollInterval = 20 * time.Millisecond
	cfg.Kafka.RequestTimeout = 3 * time.Second
	cfg.Resilience.BrokerAttemptTimeout = time.Second
	reader := newResilienceServiceTopics(t, ctx, &cfg.Kafka)
	cnt := newTestService(t, ctx, cfg)
	first := createResilienceTrip(t, cnt.Server.Handler)
	serverErr := cnt.Start(t.Context())
	select {
	case id := <-pushServer.failed:
		require.Equal(t, first.Id.String(), id)
	case <-ctx.Done():
		t.Fatal("stale trip was not sent to Push Service")
	}

	response := positionRequest(cnt.Server.Handler, http.MethodPost, "/api/v1/trips/"+first.Id.String()+"/finish", nil)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var eventID uuid.UUID
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT id FROM outbox_events WHERE aggregate_id=$1", first.Id).Scan(&eventID))
	record := pollTopicRecords(t, ctx, reader, cfg.Kafka.EventsTopic, 1)[0]
	require.Equal(t, eventID.String(), kafkaHeaders(record)["event_id"])
	require.Equal(t, first.Id.String(), string(record.Key))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var state string
		var published *time.Time
		require.NoError(c, cnt.Pool.QueryRow(ctx, "SELECT t.status,o.published_at FROM trips t JOIN outbox_events o ON o.aggregate_id=t.id WHERE t.id=$1", first.Id).Scan(&state, &published))
		require.Equal(c, "completed", state)
		require.NotNil(c, published)
	}, 5*time.Second, 20*time.Millisecond)
	require.False(t, pushServer.healthy.Load())

	second := createResilienceTrip(t, cnt.Server.Handler)
	for seen := false; !seen; {
		select {
		case id := <-pushServer.failed:
			seen = id == second.Id.String()
		case <-ctx.Done():
			t.Fatal("breaker did not probe the still-unavailable Push Service")
		}
	}
	pushServer.healthy.Store(true)
	for range 3 {
		select {
		case id := <-pushServer.succeeded:
			require.Equal(t, second.Id.String(), id, "completed trip must not receive new Push requests")
		case <-ctx.Done():
			t.Fatal("Push Service did not recover")
		}
	}
	var state string
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT status FROM trips WHERE id=$1", second.Id).Scan(&state))
	require.Equal(t, "active", state)
	select {
	case err := <-serverErr:
		t.Fatalf("service stopped unexpectedly: %v", err)
	default:
	}
}

func TestConcurrentFinishAcrossReplicasPublishesOneEvent(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cfg.HTTPAddr = ephemeralHTTPAddr
	cfg.GRPCAddr = loopbackAddress(t)
	cfg.Resilience.OutboxPollInterval = 20 * time.Millisecond
	cfg.PositionCheckInterval = time.Hour
	reader := newResilienceServiceTopics(t, ctx, &cfg.Kafka)
	first := newTestService(t, ctx, cfg)
	second, err := container.New(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), cfg.ShutdownTimeout)
		defer cancel()
		require.NoError(t, second.Shutdown(cleanup))
	})
	trip := createResilienceTrip(t, first.Server.Handler)
	first.Start(t.Context())
	path := "/api/v1/trips/" + trip.Id.String() + "/finish"
	start := make(chan struct{})
	results := make(chan int, 2)
	var wg sync.WaitGroup
	for _, handler := range []http.Handler{first.Server.Handler, second.Server.Handler} {
		wg.Go(func() { <-start; results <- positionRequest(handler, http.MethodPost, path, nil).Code })
	}
	close(start)
	wg.Wait()
	close(results)
	var statuses []int
	for code := range results {
		statuses = append(statuses, code)
	}
	require.ElementsMatch(t, []int{http.StatusOK, http.StatusConflict}, statuses)
	var history, outboxCount int
	require.NoError(t, first.Pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1 AND to_status='completed'", trip.Id).Scan(&history))
	require.Equal(t, 1, history)
	require.NoError(t, first.Pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", trip.Id).Scan(&outboxCount))
	require.Equal(t, 1, outboxCount)
	var eventID uuid.UUID
	require.NoError(t, first.Pool.QueryRow(ctx, "SELECT id FROM outbox_events WHERE aggregate_id=$1", trip.Id).Scan(&eventID))
	record := pollTopicRecords(t, ctx, reader, cfg.Kafka.EventsTopic, 1)[0]
	require.Equal(t, eventID.String(), kafkaHeaders(record)["event_id"])
	require.Equal(t, trip.Id.String(), string(record.Key))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var published *time.Time
		require.NoError(c, first.Pool.QueryRow(ctx, "SELECT published_at FROM outbox_events WHERE id=$1", eventID).Scan(&published))
		require.NotNil(c, published)
	}, 5*time.Second, 20*time.Millisecond)
	for _, handler := range []http.Handler{first.Server.Handler, second.Server.Handler} {
		require.Equal(t, http.StatusConflict, positionRequest(handler, http.MethodPost, path, nil).Code)
	}
	ends, err := kadm.NewClient(reader).ListEndOffsets(ctx, cfg.Kafka.EventsTopic)
	require.NoError(t, err)
	end, ok := ends.Lookup(cfg.Kafka.EventsTopic, 0)
	require.True(t, ok)
	require.NoError(t, end.Err)
	require.EqualValues(t, 1, end.Offset)
}

func createResilienceTrip(t *testing.T, handler http.Handler) api.Trip {
	t.Helper()
	body, err := json.Marshal(api.CreateTripJSONRequestBody{UserId: uuid.New(), DriverId: uuid.New()})
	require.NoError(t, err)
	response := positionRequest(handler, http.MethodPost, "/api/v1/trips", body)
	require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
	var trip api.Trip
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &trip))
	return trip
}

func newResilienceServiceTopics(t *testing.T, ctx context.Context, cfg *config.KafkaConfig) *kgo.Client {
	t.Helper()
	suffix := ".resilience." + uuid.NewString()
	cfg.EventsTopic += suffix
	cfg.CommandsTopic += suffix
	cfg.DLQTopic += suffix
	cfg.ConsumerGroup += suffix
	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(cfg.EventsTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	t.Cleanup(reader.Close)
	admin := kadm.NewClient(reader)
	for _, topic := range []string{cfg.EventsTopic, cfg.CommandsTopic, cfg.DLQTopic} {
		createTestTopic(t, ctx, admin, topic, 1)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		groups, err := admin.DeleteGroups(cleanup, cfg.ConsumerGroup)
		require.NoError(t, err)
		for _, group := range groups {
			if group.Err != nil {
				require.ErrorIs(t, group.Err, kerr.GroupIDNotFound)
			}
		}
		topics, err := admin.DeleteTopics(cleanup, cfg.EventsTopic, cfg.CommandsTopic, cfg.DLQTopic)
		require.NoError(t, err)
		require.NoError(t, topics.Error())
	})
	return reader
}

//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/keyra88/tripgo/api"
	"github.com/keyra88/tripgo/internal/config"
	"github.com/keyra88/tripgo/internal/container"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/infra/kafka"
)

const (
	tripServiceName   = "tripgo.trip.v1.TripService"
	ephemeralHTTPAddr = "127.0.0.1:0"
	traceID           = "4bf92f3577b34da6a3ce929d0e0e4736"
)

func TestKafkaTripLifecycle(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.GRPCAddr = loopbackAddress(t)
	cfg.HTTPAddr = ephemeralHTTPAddr
	suffix := ".test." + uuid.NewString()
	cfg.Kafka.EventsTopic += suffix
	cfg.Kafka.CommandsTopic += suffix
	cfg.Kafka.DLQTopic += suffix
	cfg.Kafka.ConsumerGroup += suffix
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	producer, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...), kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))
	require.NoError(t, err)
	t.Cleanup(producer.Close)
	admin := kadm.NewClient(producer)
	createTestTopic(t, ctx, admin, cfg.Kafka.EventsTopic, 3)
	createTestTopic(t, ctx, admin, cfg.Kafka.CommandsTopic, 3)
	createTestTopic(t, ctx, admin, cfg.Kafka.DLQTopic, 1)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		groups, err := admin.DeleteGroups(cleanup, cfg.Kafka.ConsumerGroup)
		require.NoError(t, err)
		require.NoError(t, groups.Error())
		topics, err := admin.DeleteTopics(cleanup, cfg.Kafka.EventsTopic, cfg.Kafka.CommandsTopic, cfg.Kafka.DLQTopic)
		require.NoError(t, err)
		require.NoError(t, topics.Error())
	})

	reader, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.ConsumeTopics(cfg.Kafka.EventsTopic, cfg.Kafka.DLQTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	t.Cleanup(reader.Close)

	driver, user, commandID, busyID := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	publish := func(value []byte) *kgo.Record {
		record, err := producer.ProduceSync(ctx, &kgo.Record{
			Topic: cfg.Kafka.CommandsTopic, Key: []byte(driver.String()), Value: value,
			Headers: []kgo.RecordHeader{{Key: "content-type", Value: []byte("application/json")}},
		}).First()
		require.NoError(t, err)
		return record
	}
	broken := publish([]byte("{bad"))
	first := publish(commandJSON(user, driver, commandID))
	duplicate := publish(first.Value)
	busy := publish(commandJSON(user, driver, busyID))
	require.Equal(t, broken.Partition, first.Partition)
	require.Equal(t, first.Partition, duplicate.Partition)
	require.Equal(t, duplicate.Partition, busy.Partition)

	lag := newLagReader(t, admin, cfg.Kafka)
	assertLag(t, ctx, lag, 4)
	cnt := newTestService(t, ctx, cfg)
	serverErr := cnt.Start(t.Context())

	conn, err := grpc.NewClient(cfg.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	checkGRPCDiscovery(t, ctx, conn)

	groupCommitted(t, ctx, admin, cfg.Kafka.ConsumerGroup, busy)
	assertLag(t, ctx, lag, 0)
	tripID := inboxTripID(t, ctx, cnt, commandID)
	assertInboxMissing(t, ctx, cnt, busyID)
	var count int
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id = $1", driver).Scan(&count))
	require.Equal(t, 1, count)

	dlq := pollTopicRecords(t, ctx, reader, cfg.Kafka.DLQTopic, 2)
	require.Equal(t, broken.Value, dlq[0].Value)
	require.Equal(t, busy.Value, dlq[1].Value)
	assertDLQ(t, dlq[0], broken, "invalid_command")
	assertDLQ(t, dlq[1], busy, "driver_busy")
	ends, err := admin.ListEndOffsets(ctx, cfg.Kafka.DLQTopic)
	require.NoError(t, err)
	end, ok := ends.Lookup(cfg.Kafka.DLQTopic, 0)
	require.True(t, ok)
	require.NoError(t, end.Err)
	require.Equal(t, int64(2), end.Offset)

	client := tripv1.NewTripServiceClient(conn)
	finished := exerciseTripRPCs(t, ctx, client, cnt.Server.Handler, tripID)
	event := pollTopicRecords(t, ctx, reader, cfg.Kafka.EventsTopic, 1)[0]
	assertCompletion(t, event, finished, user, driver)

	replayed := publish(busy.Value)
	groupCommitted(t, ctx, admin, cfg.Kafka.ConsumerGroup, replayed)
	require.NotEqual(t, tripID, inboxTripID(t, ctx, cnt, busyID))
	select {
	case err := <-serverErr:
		t.Fatalf("service stopped unexpectedly: %v", err)
	default:
	}
}

func TestHTTPFinishWhenKafkaUnavailable(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	cfg.GRPCAddr = loopbackAddress(t)
	cfg.HTTPAddr = ephemeralHTTPAddr
	cfg.Kafka.EventsTopic += ".recovery." + uuid.NewString()
	cfg.Kafka.RequestTimeout = time.Second
	cfg.Resilience.OutboxPollInterval = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	client, err := kgo.NewClient(kgo.SeedBrokers(cfg.Kafka.Brokers...), kgo.ConsumeTopics(cfg.Kafka.EventsTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	admin := kadm.NewClient(client)
	createTestTopic(t, ctx, admin, cfg.Kafka.EventsTopic, 1)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, err := admin.DeleteTopics(cleanup, cfg.Kafka.EventsTopic)
		require.NoError(t, err)
	})

	brokenCfg := *cfg
	brokenCfg.Kafka.Brokers = []string{loopbackAddress(t)}
	broken, err := container.New(ctx, &brokenCfg)
	require.NoError(t, err)
	stopped := false
	t.Cleanup(func() {
		if !stopped {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
			defer cancel()
			require.NoError(t, broken.Shutdown(cleanup))
		}
	})
	cleanDB(t, broken.Pool)
	broken.Start(t.Context())
	body, err := json.Marshal(api.CreateTripJSONRequestBody{UserId: uuid.New(), DriverId: uuid.New()})
	require.NoError(t, err)
	create := positionRequest(broken.Server.Handler, http.MethodPost, "/api/v1/trips", body)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())
	path := create.Header().Get("Location")
	finish := positionRequest(broken.Server.Handler, http.MethodPost, path+"/finish", nil)
	require.Equal(t, http.StatusOK, finish.Code, finish.Body.String())
	get := positionRequest(broken.Server.Handler, http.MethodGet, path, nil)
	require.Equal(t, http.StatusOK, get.Code)
	var trip api.Trip
	require.NoError(t, json.Unmarshal(get.Body.Bytes(), &trip))
	require.Equal(t, api.Completed, trip.Status)
	var eventID uuid.UUID
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var attempts int
		var published *time.Time
		var last *string
		require.NoError(c, broken.Pool.QueryRow(ctx, "SELECT id,attempts,published_at,last_error FROM outbox_events WHERE aggregate_id=$1", trip.Id).Scan(&eventID, &attempts, &published, &last))
		require.Positive(c, attempts)
		require.Nil(c, published)
		require.NotNil(c, last)
	}, 8*time.Second, 50*time.Millisecond)
	cleanup, stop := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
	require.NoError(t, broken.Shutdown(cleanup))
	stop()
	stopped = true

	cfg.GRPCAddr = loopbackAddress(t)
	restored, err := container.New(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		require.NoError(t, restored.Shutdown(cleanup))
	})
	restored.Start(t.Context())
	record := pollTopicRecords(t, ctx, client, cfg.Kafka.EventsTopic, 1)[0]
	require.Equal(t, eventID.String(), kafkaHeaders(record)["event_id"])
	require.Equal(t, trip.Id.String(), string(record.Key))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var published *time.Time
		require.NoError(c, restored.Pool.QueryRow(ctx, "SELECT published_at FROM outbox_events WHERE id=$1", eventID).Scan(&published))
		require.NotNil(c, published)
	}, 5*time.Second, 50*time.Millisecond)
}

func exerciseTripRPCs(t *testing.T, ctx context.Context, client tripv1.TripServiceClient, handler http.Handler, id uuid.UUID) *tripv1.Trip {
	t.Helper()
	view, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
	require.NoError(t, err)
	response := positionRequest(handler, http.MethodGet, "/api/v1/trips/"+id.String(), nil)
	require.Equal(t, http.StatusOK, response.Code)
	var httpTrip api.Trip
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &httpTrip))
	require.Equal(t, httpTrip.Id.String(), view.GetId())
	require.Equal(t, httpTrip.DriverId.String(), view.GetDriverId())
	require.Equal(t, httpTrip.UserId.String(), view.GetUserId())
	require.Equal(t, httpTrip.Price, view.GetPrice())
	require.True(t, httpTrip.StartedAt.Equal(view.GetStartedAt().AsTime()))
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_ACTIVE, view.GetStatus())

	other, err := client.CreateTrip(ctx, &tripv1.CreateTripRequest{
		UserId: uuid.NewString(), DriverId: uuid.NewString(), Price: proto.Int64(1),
		StartPoint: &tripv1.Coordinates{Latitude: proto.Float64(0), Longitude: proto.Float64(0)},
		EndPoint:   &tripv1.Coordinates{Latitude: proto.Float64(1), Longitude: proto.Float64(0)},
	})
	require.NoError(t, err)
	require.NotEmpty(t, other.GetId())
	storedOther, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: other.GetId()})
	require.NoError(t, err)
	require.True(t, proto.Equal(other.GetStartedAt(), storedOther.GetStartedAt()))

	position, err := client.AddPosition(ctx, &tripv1.AddPositionRequest{
		TripId: id.String(), Coordinates: &tripv1.Coordinates{Latitude: proto.Float64(59.9), Longitude: proto.Float64(30.3)}, RecordedAt: timestamppb.Now(),
	})
	require.NoError(t, err)
	route, err := client.ListPositions(ctx, &tripv1.ListPositionsRequest{TripId: id.String(), From: position.GetRecordedAt(), Limit: 1})
	require.NoError(t, err)
	require.Len(t, route.GetPositions(), 1)
	require.True(t, proto.Equal(position, route.GetPositions()[0]))
	tracedCtx := metadata.AppendToOutgoingContext(ctx, "traceparent", "00-"+traceID+"-00f067aa0ba902b7-01")
	finished, err := client.FinishTrip(tracedCtx, &tripv1.FinishTripRequest{TripId: id.String()})
	require.NoError(t, err)
	require.Equal(t, tripv1.TripStatus_TRIP_STATUS_COMPLETED, finished.GetStatus())
	stored, err := client.GetTrip(ctx, &tripv1.GetTripRequest{TripId: id.String()})
	require.NoError(t, err)
	require.True(t, proto.Equal(finished.GetStartedAt(), stored.GetStartedAt()))
	require.True(t, proto.Equal(finished.GetFinishedAt(), stored.GetFinishedAt()))
	_, err = client.FinishTrip(ctx, &tripv1.FinishTripRequest{TripId: id.String()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
	return finished
}

func newTestService(t *testing.T, ctx context.Context, cfg *config.Config) *container.Container {
	t.Helper()
	cnt, err := container.New(ctx, cfg)
	require.NoError(t, err)
	cleanDB(t, cnt.Pool)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), cfg.ShutdownTimeout)
		defer cancel()
		require.NoError(t, cnt.Shutdown(cleanup))
	})
	return cnt
}

func checkGRPCDiscovery(t *testing.T, ctx context.Context, conn *grpc.ClientConn) {
	t.Helper()
	request := &healthv1.HealthCheckRequest{Service: tripServiceName}
	got, err := healthv1.NewHealthClient(conn).Check(ctx, request, grpc.WaitForReady(true))
	require.NoError(t, err)
	require.Equal(t, healthv1.HealthCheckResponse_SERVING, got.GetStatus())
	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Send(&reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{ListServices: "*"},
	}))
	reply, err := stream.Recv()
	require.NoError(t, err)
	services := reply.GetListServicesResponse().GetService()
	names := make([]string, 0, len(services))
	for _, service := range services {
		names = append(names, service.GetName())
	}
	require.Contains(t, names, tripServiceName)
	require.NoError(t, stream.CloseSend())
}

func loopbackAddress(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()
	return listener.Addr().String()
}

func createTestTopic(t *testing.T, ctx context.Context, admin *kadm.Client, topic string, partitions int32) {
	t.Helper()
	_, err := admin.CreateTopic(ctx, partitions, 1, nil, topic)
	require.NoError(t, err)
}

func commandJSON(user, driver, cmd uuid.UUID) []byte {
	return []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,
		"start_point":{"latitude":59.9398,"longitude":30.3146},
		"end_point":{"latitude":59.9290,"longitude":30.3626},
		"price":1450,"issued_at":"2026-08-24T12:00:00Z"}`, cmd, user, driver))
}

func groupCommitted(t *testing.T, ctx context.Context, admin *kadm.Client, group string, last *kgo.Record) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		offsets, err := admin.FetchOffsets(ctx, group)
		require.NoError(c, err)
		offset, ok := offsets.Lookup(last.Topic, last.Partition)
		require.True(c, ok)
		require.NoError(c, offset.Err)
		require.Equal(c, last.Offset+1, offset.At)
	}, 12*time.Second, 100*time.Millisecond)
}

func newLagReader(t *testing.T, admin *kadm.Client, cfg config.KafkaConfig) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(context.WithoutCancel(t.Context()))) })
	_, err := kafka.RegisterLag(mp.Meter("test"), admin, cfg.CommandsTopic, cfg.ConsumerGroup, cfg.RequestTimeout)
	require.NoError(t, err)
	return reader
}

func assertLag(t *testing.T, ctx context.Context, reader *sdkmetric.ManualReader, expected int64) {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &collected))
	require.Len(t, collected.ScopeMetrics, 1)
	require.Len(t, collected.ScopeMetrics[0].Metrics, 1)
	gauge, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Gauge[int64])
	require.True(t, ok)
	require.Len(t, gauge.DataPoints, 1)
	require.Equal(t, expected, gauge.DataPoints[0].Value)
}

func inboxTripID(t *testing.T, ctx context.Context, cnt *container.Container, cmd uuid.UUID) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT trip_id FROM processed_commands WHERE command_id = $1", cmd).Scan(&id))
	require.NotEqual(t, uuid.Nil, id)
	return id
}

func assertInboxMissing(t *testing.T, ctx context.Context, cnt *container.Container, cmd uuid.UUID) {
	t.Helper()
	var exists bool
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id = $1)", cmd).Scan(&exists))
	require.False(t, exists)
}

func pollTopicRecords(t *testing.T, ctx context.Context, reader *kgo.Client, topic string, count int) []*kgo.Record {
	t.Helper()
	records := make([]*kgo.Record, 0, count)
	for len(records) < count && ctx.Err() == nil {
		fetches := reader.PollRecords(ctx, count-len(records))
		require.NoError(t, fetches.Err())
		fetches.EachRecord(func(record *kgo.Record) {
			if record.Topic == topic {
				records = append(records, record)
			}
		})
	}
	require.Len(t, records, count)
	return records
}

func assertDLQ(t *testing.T, dead, original *kgo.Record, reason string) {
	t.Helper()
	headers := kafkaHeaders(dead)
	require.Equal(t, original.Key, dead.Key)
	require.Equal(t, "application/json", headers["content-type"])
	require.Equal(t, reason, headers["dlq.reason"])
	require.NotEmpty(t, headers["dlq.error"])
	require.Equal(t, original.Topic, headers["dlq.original_topic"])
	require.Equal(t, strconv.Itoa(int(original.Partition)), headers["dlq.original_partition"])
	require.Equal(t, strconv.FormatInt(original.Offset, 10), headers["dlq.original_offset"])
	_, err := time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
	require.NoError(t, err)
}

func assertCompletion(t *testing.T, event *kgo.Record, trip *tripv1.Trip, user, driver uuid.UUID) {
	t.Helper()
	headers := kafkaHeaders(event)
	require.Equal(t, trip.GetId(), string(event.Key))
	require.Equal(t, "trip.completed", headers["event_type"])
	require.Equal(t, "application/json", headers["content-type"])
	require.Contains(t, headers["traceparent"], traceID)
	var body struct {
		EventID    string    `json:"event_id"`
		TripID     string    `json:"trip_id"`
		UserID     string    `json:"user_id"`
		DriverID   string    `json:"driver_id"`
		Price      int64     `json:"price"`
		StartedAt  time.Time `json:"started_at"`
		FinishedAt time.Time `json:"finished_at"`
	}
	require.NoError(t, json.Unmarshal(event.Value, &body))
	require.Equal(t, body.EventID, headers["event_id"])
	require.Equal(t, trip.GetId(), body.TripID)
	require.Equal(t, user.String(), body.UserID)
	require.Equal(t, driver.String(), body.DriverID)
	require.Equal(t, int64(1450), body.Price)
	require.True(t, body.StartedAt.Equal(trip.GetStartedAt().AsTime()))
	require.True(t, body.FinishedAt.Equal(trip.GetFinishedAt().AsTime()))
}

func kafkaHeaders(record *kgo.Record) map[string]string {
	headers := make(map[string]string, len(record.Headers))
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	return headers
}

//go:build integration

package outbox

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"

	"github.com/keyra88/tripgo/internal/infra/kafka"
	"github.com/keyra88/tripgo/internal/infra/resilience"
	"github.com/keyra88/tripgo/internal/model"
)

func TestOutboxKafkaParallelPublishersPreserveAggregateOrder(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db, repo, tx := testRepository(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	fixture := newKafkaOutboxFixture(t, ctx)
	group := uuid.New()
	now := time.Now().UTC().Truncate(time.Microsecond)
	first := insertKafkaEvent(t, ctx, db, group, now.Add(-3*time.Minute))
	later := insertKafkaEvent(t, ctx, db, group, now.Add(-2*time.Minute))
	other := insertKafkaEvent(t, ctx, db, uuid.New(), now.Add(-time.Minute))

	firstEvents := fixture.newEvents(t)
	secondEvents := fixture.newEvents(t)
	acked, release := make(chan struct{}), make(chan struct{})
	firstDone := make(chan error, 1)
	firstPublisher := newKafkaPublisher(t, repo, tx, fixture.meter, func(ctx context.Context, event model.OutboxEvent) error {
		if err := firstEvents.Publish(ctx, event); err != nil {
			return err
		}
		close(acked)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	secondPublisher := newKafkaPublisher(t, repo, tx, fixture.meter, secondEvents.Publish)
	go func() { firstDone <- firstPublisher.RunOnce(ctx) }()
	select {
	case <-acked:
	case err := <-firstDone:
		t.Fatalf("first publisher completed before holding the lock: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	require.NoError(t, secondPublisher.RunOnce(ctx))
	require.NoError(t, secondPublisher.RunOnce(ctx))
	firstRecords := fixture.records(t, ctx, 2)
	assertKafkaOutboxEvent(t, firstRecords[0], first)
	assertKafkaOutboxEvent(t, firstRecords[1], other)
	fixture.assertEndOffset(t, ctx, 2)
	var pending int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL").Scan(&pending))
	require.Equal(t, 2, pending)

	close(release)
	select {
	case err := <-firstDone:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, secondPublisher.RunOnce(ctx))
	assertKafkaOutboxEvent(t, fixture.records(t, ctx, 1)[0], later)
	require.NoError(t, secondPublisher.RunOnce(ctx))
	fixture.assertEndOffset(t, ctx, 3)
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE published_at IS NULL").Scan(&pending))
	require.Zero(t, pending)
	fixture.assertMetrics(t, ctx, 3, 0)
}

func TestOutboxKafkaAcknowledgedEventRedeliveredAfterRollback(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db, repo, tx := testRepository(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	fixture := newKafkaOutboxFixture(t, ctx)
	event := insertKafkaEvent(t, ctx, db, uuid.New(), time.Now().UTC().Add(-time.Minute))
	publishCtx, interrupt := context.WithCancel(ctx)
	defer interrupt()
	firstEvents := fixture.newEvents(t)
	firstPublisher := newKafkaPublisher(t, repo, tx, fixture.meter, func(ctx context.Context, event model.OutboxEvent) error {
		if err := firstEvents.Publish(ctx, event); err != nil {
			return err
		}
		interrupt()
		return nil
	})
	require.ErrorIs(t, firstPublisher.RunOnce(publishCtx), context.Canceled)
	firstRecord := fixture.records(t, ctx, 1)[0]
	assertKafkaOutboxEvent(t, firstRecord, event)
	var published *time.Time
	var attempts int
	require.NoError(t, db.QueryRow(ctx, "SELECT published_at, attempts FROM outbox_events WHERE id=$1", event.ID).Scan(&published, &attempts))
	require.Nil(t, published)
	require.Zero(t, attempts)

	restoredPublisher := newKafkaPublisher(t, repo, tx, fixture.meter, fixture.newEvents(t).Publish)
	require.NoError(t, restoredPublisher.RunOnce(ctx))
	secondRecord := fixture.records(t, ctx, 1)[0]
	assertKafkaOutboxEvent(t, secondRecord, event)
	require.Equal(t, firstRecord.Key, secondRecord.Key)
	require.Equal(t, firstRecord.Value, secondRecord.Value)
	require.Equal(t, firstRecord.Offset+1, secondRecord.Offset)
	require.NoError(t, db.QueryRow(ctx, "SELECT published_at, attempts FROM outbox_events WHERE id=$1", event.ID).Scan(&published, &attempts))
	require.NotNil(t, published)
	require.Zero(t, attempts)
	require.NoError(t, restoredPublisher.RunOnce(ctx))
	fixture.assertEndOffset(t, ctx, 2)
	fixture.assertMetrics(t, ctx, 1, 0)
}

type kafkaOutboxFixture struct {
	brokers []string
	topic   string
	admin   *kadm.Client
	reader  *kgo.Client
	meter   metric.Meter
	metrics *sdkmetric.ManualReader
}

func newKafkaOutboxFixture(t *testing.T, ctx context.Context) *kafkaOutboxFixture {
	t.Helper()
	brokerEnv := os.Getenv("BROKER_BROKERS")
	require.NotEmpty(t, brokerEnv)
	brokers := strings.Split(brokerEnv, ",")
	topic := "trip.events.v1.outbox." + uuid.NewString()
	adminClient, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	require.NoError(t, err)
	t.Cleanup(adminClient.Close)
	admin := kadm.NewClient(adminClient)
	_, err = admin.CreateTopic(ctx, 1, 1, nil, topic)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		topics, err := admin.DeleteTopics(cleanup, topic)
		require.NoError(t, err)
		require.NoError(t, topics.Error())
	})
	reader, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	t.Cleanup(reader.Close)
	metrics := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(metrics))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })
	return &kafkaOutboxFixture{brokers: brokers, topic: topic, admin: admin, reader: reader, meter: provider.Meter("test"), metrics: metrics}
}

func (f *kafkaOutboxFixture) newEvents(t *testing.T) *kafka.Events {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(f.brokers...), kgo.RecordDeliveryTimeout(3*time.Second), kgo.ProduceRequestTimeout(time.Second))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	retry, err := resilience.NewRetry(resilience.Policy{MaxAttempts: 3, Initial: 10 * time.Millisecond, Max: 100 * time.Millisecond, Multiplier: 2}, f.meter, slog.Default())
	require.NoError(t, err)
	duration, err := f.meter.Float64Histogram("messaging.publish.duration")
	require.NoError(t, err)
	published, err := f.meter.Int64Counter("tripgo.events.published")
	require.NoError(t, err)
	writer := kafka.NewWriter(client, 3*time.Second, time.Second, retry, duration)
	return kafka.NewEvents(writer.Publish, f.topic, published)
}

func newKafkaPublisher(t *testing.T, repo repository, tx transactionManager, meter metric.Meter, publish func(context.Context, model.OutboxEvent) error) *Publisher {
	t.Helper()
	p, err := New(repo, tx, publish, Config{PollInterval: time.Hour, BatchTimeout: 15 * time.Second, BatchSize: 1, Backoff: resilience.Policy{MaxAttempts: 3, Initial: time.Second, Max: time.Minute, Multiplier: 2}}, meter, slog.Default())
	require.NoError(t, err)
	return p
}

func insertKafkaEvent(t *testing.T, ctx context.Context, db *pgxpool.Pool, group uuid.UUID, created time.Time) model.OutboxEvent {
	t.Helper()
	event, err := model.NewTripCompletedEvent(&model.Trip{ID: group, UserID: uuid.New(), DriverID: uuid.New(), Price: 100, StartedAt: created.Add(-time.Hour), FinishedAt: &created})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO outbox_events(id,aggregate_type,aggregate_id,event_type,payload,created_at,next_attempt_at) VALUES($1,$2,$3,$4,$5,$6,$6)`, event.ID, event.AggregateType, event.AggregateID, event.EventType, event.Payload, event.CreatedAt)
	require.NoError(t, err)
	return event
}

func (f *kafkaOutboxFixture) records(t *testing.T, ctx context.Context, count int) []*kgo.Record {
	t.Helper()
	records := make([]*kgo.Record, 0, count)
	for len(records) < count {
		fetches := f.reader.PollRecords(ctx, count-len(records))
		require.NoError(t, fetches.Err())
		fetches.EachRecord(func(record *kgo.Record) { records = append(records, record) })
	}
	return records
}

func (f *kafkaOutboxFixture) assertEndOffset(t *testing.T, ctx context.Context, expected int64) {
	t.Helper()
	ends, err := f.admin.ListEndOffsets(ctx, f.topic)
	require.NoError(t, err)
	end, ok := ends.Lookup(f.topic, 0)
	require.True(t, ok)
	require.NoError(t, end.Err)
	require.Equal(t, expected, end.Offset)
}

func assertKafkaOutboxEvent(t *testing.T, record *kgo.Record, event model.OutboxEvent) {
	t.Helper()
	require.Equal(t, event.AggregateID.String(), string(record.Key))
	require.JSONEq(t, string(event.Payload), string(record.Value))
	var body model.TripCompletedEvent
	require.NoError(t, json.Unmarshal(record.Value, &body))
	require.Equal(t, event.ID, body.EventID)
	for _, header := range record.Headers {
		if header.Key == "event_id" {
			require.Equal(t, event.ID.String(), string(header.Value))
			return
		}
	}
	t.Fatal("missing event_id header")
}

func (f *kafkaOutboxFixture) assertMetrics(t *testing.T, ctx context.Context, published, pending int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	require.NoError(t, f.metrics.Collect(ctx, &data))
	seen := map[string]bool{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch m.Name {
			case "tripgo.outbox.published":
				seen[m.Name] = true
				var total int64
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					result, ok := point.Attributes.Value(attribute.Key("result"))
					require.True(t, ok)
					require.Equal(t, "ok", result.AsString())
					total += point.Value
				}
				require.Equal(t, published, total)
			case "tripgo.outbox.pending":
				seen[m.Name] = true
				points := m.Data.(metricdata.Gauge[int64]).DataPoints
				require.Len(t, points, 1)
				require.Equal(t, pending, points[0].Value)
			case "tripgo.outbox.age":
				seen[m.Name] = true
				points := m.Data.(metricdata.Histogram[float64]).DataPoints
				require.Len(t, points, 1)
				require.Positive(t, points[0].Count)
			}
		}
	}
	require.Len(t, seen, 3)
}

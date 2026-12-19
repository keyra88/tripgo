package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/keyra88/tripgo/internal/infra/resilience"
)

func TestKafkaRetryClassification(t *testing.T) {
	for _, err := range []error{context.DeadlineExceeded, kgo.ErrRecordTimeout, kerr.BrokerNotAvailable, kerr.LeaderNotAvailable} {
		require.True(t, kafkaRetryable(fmt.Errorf("publish: %w", err)))
	}
	for _, err := range []error{context.Canceled, kerr.TopicAuthorizationFailed, kerr.InvalidTopicException, kgo.ErrClientClosed} {
		require.False(t, kafkaRetryable(err))
	}
}

func TestWriterRetriesWithStableRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		meter := noop.NewMeterProvider().Meter("test")
		duration, err := meter.Float64Histogram("messaging.publish.duration")
		require.NoError(t, err)
		retry, err := resilience.NewRetry(resilience.Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}, meter, slog.Default())
		require.NoError(t, err)
		var sent []*kgo.Record
		writer := &Writer{timeout: time.Second, attemptTimeout: 500 * time.Millisecond, retry: retry, tracer: sdktrace.NewTracerProvider().Tracer("test"), propagator: propagation.TraceContext{}, duration: duration, produce: func(_ context.Context, record *kgo.Record, done func(*kgo.Record, error)) {
			sent = append(sent, record)
			if len(sent) == 1 {
				done(record, kerr.BrokerNotAvailable)
				return
			}
			done(record, nil)
		}}
		original := &kgo.Record{Topic: "test", Key: []byte("trip"), Value: []byte("payload"), Headers: []kgo.RecordHeader{{Key: "event_id", Value: []byte("stable")}}}
		start := time.Now()
		require.NoError(t, writer.Publish(t.Context(), original))
		require.Equal(t, 100*time.Millisecond, time.Since(start))
		require.Len(t, sent, 2)
		require.NotSame(t, sent[0], sent[1])
		require.NotSame(t, original, sent[0])
		require.Equal(t, original.Key, sent[1].Key)
		require.Equal(t, original.Value, sent[1].Value)
		require.Equal(t, "stable", headerCarrier{&sent[1].Headers}.Get("event_id"))
		require.Len(t, original.Headers, 1)
	})
}

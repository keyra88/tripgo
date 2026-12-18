package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/keyra88/tripgo/internal/model"
)

func TestCompletionEvent(t *testing.T) {
	now := time.Now().In(time.FixedZone("MSK", 3*3600))
	trip := &model.Trip{
		ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 125,
		StartedAt: now.Add(-time.Hour), FinishedAt: &now,
	}

	var logged bytes.Buffer
	sink := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sink))
	metric, err := mp.Meter("test").Int64Counter("tripgo.events.published")
	require.NoError(t, err)

	publishErr := errors.New("broker unavailable")
	var got *kgo.Record
	producer := NewEvents(func(_ context.Context, record *kgo.Record) error {
		got = record
		return nil
	}, "trip.events.v1", metric, slog.New(slog.NewJSONHandler(&logged, nil)))

	ctx := t.Context()
	producer.PublishCompleted(ctx, trip)
	require.NotNil(t, got)
	require.Equal(t, "trip.events.v1", got.Topic)
	require.Equal(t, trip.ID.String(), string(got.Key))

	var event tripCompletedEvent
	require.NoError(t, json.Unmarshal(got.Value, &event))
	require.NotEqual(t, uuid.Nil, event.EventID)
	require.Equal(t, trip.ID, event.TripID)
	require.Equal(t, trip.UserID, event.UserID)
	require.Equal(t, trip.DriverID, event.DriverID)
	require.Equal(t, trip.Price, event.Price)
	require.Equal(t, tripCompleted, event.EventType)
	require.Equal(t, trip.StartedAt.UTC(), event.StartedAt)
	require.Equal(t, now.UTC(), event.FinishedAt)
	require.Equal(t, time.UTC, event.OccurredAt.Location())
	require.Equal(t, tripCompleted, headerCarrier{&got.Headers}.Get("event_type"))
	require.Equal(t, event.EventID.String(), headerCarrier{&got.Headers}.Get("event_id"))
	require.Equal(t, "application/json", headerCarrier{&got.Headers}.Get("content-type"))

	producer.publish = func(context.Context, *kgo.Record) error { return publishErr }
	producer.PublishCompleted(ctx, trip)
	require.Contains(t, logged.String(), `"level":"ERROR"`)
	require.Contains(t, logged.String(), publishErr.Error())
	var metrics metricdata.ResourceMetrics
	require.NoError(t, sink.Collect(ctx, &metrics))
	require.Len(t, metrics.ScopeMetrics, 1)
	sum := metrics.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	results := make(map[string]int64)
	for _, point := range sum.DataPoints {
		kind, _ := point.Attributes.Value(attribute.Key("event_type"))
		require.Equal(t, tripCompleted, kind.AsString())
		result, _ := point.Attributes.Value(attribute.Key("result"))
		results[result.AsString()] = point.Value
	}
	require.Equal(t, map[string]int64{"ok": 1, "error": 1}, results)
}

func TestTraceContextAcrossKafkaRecord(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	propagator := propagation.TraceContext{}
	oldProvider, oldPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagator)
	t.Cleanup(func() {
		otel.SetTracerProvider(oldProvider)
		otel.SetTextMapPropagator(oldPropagator)
		require.NoError(t, tp.Shutdown(context.WithoutCancel(t.Context())))
	})

	tracer := tp.Tracer("test")
	duration, err := noop.NewMeterProvider().Meter("test").Float64Histogram("messaging.publish.duration")
	require.NoError(t, err)
	writer := &Writer{
		produce: func(ctx context.Context, record *kgo.Record, promise func(*kgo.Record, error)) {
			_, ok := ctx.Deadline()
			require.True(t, ok)
			promise(record, nil)
		},
		tracer: tracer, propagator: propagator, duration: duration, timeout: time.Second,
	}
	record := &kgo.Record{Topic: "trip.commands.v1"}
	ctx, parent := tracer.Start(t.Context(), "send command")
	require.NoError(t, writer.Publish(ctx, record))
	parent.End()

	_, consumer := ConsumeSpan(t.Context(), record)
	consumer.End()
	spans := recorder.Ended()
	require.Len(t, spans, 3)
	require.Equal(t, "publish", spans[0].Name())
	require.Equal(t, trace.SpanKindProducer, spans[0].SpanKind())
	require.Equal(t, "consume", spans[2].Name())
	require.Equal(t, trace.SpanKindConsumer, spans[2].SpanKind())
	require.Equal(t, spans[0].SpanContext().TraceID(), spans[2].SpanContext().TraceID())
	require.Equal(t, spans[0].SpanContext().SpanID(), spans[2].Parent().SpanID())
	require.Contains(t, spans[0].Attributes(), attribute.String(destination, record.Topic))
	require.NotEmpty(t, headerCarrier{&record.Headers}.Get("traceparent"))
}

package tripcommands

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	"github.com/keyra88/tripgo/internal/usecase/trip/create"
)

func TestCommandOutcomes(t *testing.T) {
	const driver = "8860b315-ec86-42eb-a17c-7c163d721ff5"
	const body = `{
	  "command_id":"3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
	  "user_id":"5cb72c04-7650-45c9-a79b-bcdba0631e0c",
	  "driver_id":"` + driver + `",
	  "start_point":{"latitude":0,"longitude":30.3146},
	  "end_point":{"latitude":59.9290,"longitude":30.3626},
	  "price":0,"issued_at":"2026-08-24T12:00:00Z","future_field":true
	}`

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	counter, err := mp.Meter("test").Int64Counter("tripgo.commands.consumed")
	require.NoError(t, err)
	ctx := t.Context()
	invalid := &kgo.Record{
		Topic: "trip.commands.v1", Partition: 2, Offset: 14, Key: []byte(driver),
		Value: []byte("{broken"), Headers: []kgo.RecordHeader{{Key: "test-header", Value: []byte("test-value")}},
	}
	valid := &kgo.Record{Topic: invalid.Topic, Partition: invalid.Partition, Offset: 15, Key: []byte(driver), Value: []byte(body)}
	var calls int
	var published []*kgo.Record
	handler := New(
		func(_ context.Context, id uuid.UUID, in create.CreateTripInput) (bool, error) {
			require.Equal(t, "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73", id.String())
			require.Equal(t, driver, in.DriverID.String())
			require.Equal(t, int64(0), in.Price)
			require.Equal(t, domain.Point{Latitude: 0, Longitude: 30.3146}, in.StartPoint)
			calls++
			return calls == 2, nil
		},
		func(_ context.Context, record *kgo.Record) error {
			published = append(published, record)
			return nil
		}, "trip.commands.v1.dlq", counter, slog.New(slog.DiscardHandler))

	require.NoError(t, handler.Handle(ctx, invalid))
	require.NoError(t, handler.Handle(ctx, valid))
	require.NoError(t, handler.Handle(ctx, valid))
	require.Equal(t, 2, calls)
	require.Len(t, published, 1)
	dead := published[0]
	require.Equal(t, "trip.commands.v1.dlq", dead.Topic)
	require.Equal(t, invalid.Key, dead.Key)
	require.Equal(t, invalid.Value, dead.Value)
	headers := make(map[string]string)
	for _, header := range dead.Headers {
		headers[header.Key] = string(header.Value)
	}
	require.Equal(t, "test-value", headers["test-header"])
	require.Equal(t, invalidCommand, headers["dlq.reason"])
	require.NotEmpty(t, headers["dlq.error"])
	require.Equal(t, invalid.Topic, headers["dlq.original_topic"])
	require.Equal(t, "2", headers["dlq.original_partition"])
	require.Equal(t, "14", headers["dlq.original_offset"])
	_, err = time.Parse(time.RFC3339Nano, headers["dlq.occurred_at"])
	require.NoError(t, err)
	require.Len(t, invalid.Headers, 1)

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &metrics))
	require.Len(t, metrics.ScopeMetrics, 1)
	sum := metrics.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	results := make(map[string]int64)
	for _, point := range sum.DataPoints {
		result, _ := point.Attributes.Value(attribute.Key("result"))
		results[result.AsString()] = point.Value
	}
	require.Equal(t, map[string]int64{resultOK: 1, resultDuplicate: 1, resultDLQ: 1}, results)

	brokerErr := errors.New("failed to write to Kafka")
	handler.publish = func(context.Context, *kgo.Record) error { return brokerErr }
	require.ErrorIs(t, handler.Handle(ctx, invalid), brokerErr)
}

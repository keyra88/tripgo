package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/keyra88/tripgo/internal/model"
)

const tripCompleted = "trip.completed"

type Events struct {
	publish   func(context.Context, *kgo.Record) error
	topic     string
	published metric.Int64Counter
	logger    *slog.Logger
}

func NewEvents(publish func(context.Context, *kgo.Record) error, topic string, published metric.Int64Counter, logger *slog.Logger) *Events {
	return &Events{publish: publish, topic: topic, published: published, logger: logger}
}

type tripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func (p *Events) PublishCompleted(ctx context.Context, trip *model.Trip) {
	result := "ok"
	if err := p.publishCompleted(ctx, trip); err != nil {
		result = "error"
		p.logger.ErrorContext(ctx, "publish trip completion failed", slog.String("trip_id", trip.ID.String()), slog.Any("error", err))
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", tripCompleted), attribute.String("result", result)))
}

func (p *Events) publishCompleted(ctx context.Context, trip *model.Trip) error {
	event := tripCompletedEvent{
		EventID: uuid.New(), EventType: tripCompleted, TripID: trip.ID,
		UserID: trip.UserID, DriverID: trip.DriverID, Price: trip.Price,
		StartedAt: trip.StartedAt.UTC(), FinishedAt: trip.FinishedAt.UTC(), OccurredAt: time.Now().UTC(),
	}
	body, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode trip completion: %w", err)
	}
	return p.publish(ctx, &kgo.Record{
		Topic: p.topic, Key: []byte(trip.ID.String()), Value: body,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.EventID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
}

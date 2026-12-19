package kafka

import (
	"context"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"

	"github.com/keyra88/tripgo/internal/model"
)

type Events struct {
	publish   func(context.Context, *kgo.Record) error
	topic     string
	published metric.Int64Counter
}

func NewEvents(publish func(context.Context, *kgo.Record) error, topic string, published metric.Int64Counter) *Events {
	return &Events{publish: publish, topic: topic, published: published}
}

func (p *Events) Publish(ctx context.Context, event model.OutboxEvent) error {
	ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(event.TraceHeaders))
	err := p.publish(ctx, &kgo.Record{
		Topic: p.topic, Key: []byte(event.AggregateID.String()), Value: event.Payload,
		Headers: []kgo.RecordHeader{
			{Key: "event_type", Value: []byte(event.EventType)},
			{Key: "event_id", Value: []byte(event.ID.String())},
			{Key: "content-type", Value: []byte("application/json")},
		},
	})
	result := "ok"
	if err != nil {
		result = "error"
	}
	p.published.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", event.EventType), attribute.String("result", result)))
	return err
}

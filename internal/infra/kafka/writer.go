package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/keyra88/tripgo/internal/infra/resilience"
)

const destination = "messaging.destination.name"

type Writer struct {
	produce        func(context.Context, *kgo.Record, func(*kgo.Record, error))
	duration       metric.Float64Histogram
	timeout        time.Duration
	attemptTimeout time.Duration
	retry          *resilience.Retry
	tracer         trace.Tracer
	propagator     propagation.TextMapPropagator
}

func NewWriter(client *kgo.Client, timeout, attemptTimeout time.Duration, retry *resilience.Retry, duration metric.Float64Histogram) *Writer {
	return &Writer{
		produce:  client.Produce,
		duration: duration, timeout: timeout, attemptTimeout: attemptTimeout, retry: retry,
		tracer: otel.Tracer("tripgo"), propagator: otel.GetTextMapPropagator(),
	}
}

func (w *Writer) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	return w.retry.Do(ctx, "kafka.publish", func(ctx context.Context) (resilience.Decision, error) {
		copy := &kgo.Record{Topic: record.Topic, Key: record.Key, Value: record.Value, Headers: slices.Clone(record.Headers), Timestamp: record.Timestamp}
		err := w.publishAttempt(ctx, copy)
		return resilience.Decision{Retry: kafkaRetryable(err)}, err
	})
}

func kafkaRetryable(err error) bool {
	var network net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrRecordTimeout) || errors.Is(err, kgo.ErrRecordRetries) || kerr.IsRetriable(err) || (errors.As(err, &network) && network.Timeout())
}

func (w *Writer) publishAttempt(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, w.attemptTimeout)
	defer cancel()
	topic := attribute.String(destination, record.Topic)
	ctx, span := w.tracer.Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("messaging.system", "kafka"), topic))
	defer span.End()

	w.propagator.Inject(ctx, headerCarrier{&record.Headers})
	started := time.Now()
	result := make(chan error, 1)
	w.produce(ctx, record, func(_ *kgo.Record, err error) {
		result <- err
	})
	var err error
	select {
	case err = <-result:
	case <-ctx.Done():
		err = ctx.Err()
	}
	w.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(topic))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	return nil
}

func ConsumeSpan(ctx context.Context, record *kgo.Record) (context.Context, trace.Span) {
	ctx = otel.GetTextMapPropagator().Extract(ctx, headerCarrier{&record.Headers})
	return otel.Tracer("tripgo").Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(
		attribute.String("messaging.system", "kafka"), attribute.String(destination, record.Topic),
		attribute.Int("messaging.kafka.partition", int(record.Partition)),
		attribute.Int64("messaging.kafka.offset", record.Offset),
	))
}

type headerCarrier struct {
	headers *[]kgo.RecordHeader
}

func (c headerCarrier) Get(key string) string {
	for _, header := range *c.headers {
		if strings.EqualFold(header.Key, key) {
			return string(header.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, value string) {
	headers := *c.headers
	kept := headers[:0]
	for _, header := range headers {
		if !strings.EqualFold(header.Key, key) {
			kept = append(kept, header)
		}
	}
	kept = append(kept, kgo.RecordHeader{Key: key, Value: []byte(value)})
	*c.headers = kept
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(*c.headers))
	for _, header := range *c.headers {
		keys = append(keys, header.Key)
	}
	return keys
}

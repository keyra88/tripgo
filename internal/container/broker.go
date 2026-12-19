package container

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/metric"

	"github.com/keyra88/tripgo/internal/config"
	"github.com/keyra88/tripgo/internal/consumer/tripcommands"
	"github.com/keyra88/tripgo/internal/infra/kafka"
	"github.com/keyra88/tripgo/internal/infra/resilience"
	"github.com/keyra88/tripgo/internal/infra/telemetry"
	"github.com/keyra88/tripgo/internal/usecase/trip/create"
)

type broker struct {
	producer       *kgo.Client
	consumerClient *kgo.Client
	lag            metric.Registration
	consumer       *kafka.Consumer
	events         *kafka.Events
	stop           context.CancelFunc
	done           chan struct{}
}

func newBroker(
	cfg config.KafkaConfig, attemptTimeout time.Duration, retry *resilience.Retry, meter metric.Meter, metrics telemetry.TransportMetrics,
	commands *create.CommandUsecase, logger *slog.Logger,
) (_ *broker, err error) {
	b := &broker{}
	defer func() {
		if err != nil {
			b.close()
		}
	}()

	b.producer, err = kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequestTimeoutOverhead(cfg.RequestTimeout),
		kgo.RecordDeliveryTimeout(max(attemptTimeout, time.Second)),
		kgo.ProduceRequestTimeout(max(attemptTimeout, 100*time.Millisecond)),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	b.consumerClient, err = kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequestTimeoutOverhead(cfg.RequestTimeout), kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.CommandsTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	b.lag, err = kafka.RegisterLag(meter, kadm.NewClient(b.producer), cfg.CommandsTopic, cfg.ConsumerGroup, cfg.RequestTimeout)
	if err != nil {
		return nil, fmt.Errorf("register Kafka lag metric: %w", err)
	}

	writer := kafka.NewWriter(b.producer, cfg.RequestTimeout, attemptTimeout, retry, metrics.PublishDuration)
	handler := tripcommands.New(commands.Execute, writer.Publish, cfg.DLQTopic, metrics.CommandsConsumed, logger)
	b.consumer = kafka.NewConsumer(b.consumerClient, handler.Handle, cfg.Workers, cfg.RequestTimeout, logger)
	b.events = kafka.NewEvents(writer.Publish, cfg.EventsTopic, metrics.EventsPublished)
	return b, nil
}

func (b *broker) start(ctx context.Context) {
	ctx, b.stop = context.WithCancel(ctx)
	b.done = make(chan struct{})
	go func() {
		defer close(b.done)
		b.consumer.Run(ctx)
	}()
}

func (b *broker) wait(ctx context.Context) error {
	if b.done == nil {
		return nil
	}
	select {
	case <-b.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *broker) close() {
	if b.lag != nil {
		_ = b.lag.Unregister()
	}
	if b.consumerClient != nil {
		b.consumerClient.CloseAllowingRebalance()
	}
	if b.producer != nil {
		b.producer.Close()
	}
}

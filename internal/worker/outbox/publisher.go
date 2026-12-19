package outbox

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"

	"github.com/keyra88/tripgo/internal/infra/resilience"
	"github.com/keyra88/tripgo/internal/model"
)

type repository interface {
	Pending(context.Context, int) ([]model.OutboxEvent, error)
	MarkPublished(context.Context, uuid.UUID) error
	MarkFailed(context.Context, uuid.UUID, time.Time, error) error
	Stats(context.Context) (int64, float64, error)
}

type transactionManager interface {
	Do(context.Context, func(context.Context) error) error
}

type Config struct {
	PollInterval, BatchTimeout time.Duration
	BatchSize                  int
	Backoff                    resilience.Policy
}

type Publisher struct {
	repo      repository
	tx        transactionManager
	publish   func(context.Context, model.OutboxEvent) error
	cfg       Config
	logger    *slog.Logger
	pending   metric.Int64Gauge
	age       metric.Float64Histogram
	published metric.Int64Counter
	stop      context.CancelFunc
	done      chan struct{}
	now       func() time.Time
}

func New(repo repository, tx transactionManager, publish func(context.Context, model.OutboxEvent) error, cfg Config, meter metric.Meter, logger *slog.Logger) (*Publisher, error) {
	pending, err := meter.Int64Gauge("tripgo.outbox.pending")
	if err != nil {
		return nil, err
	}
	age, err := meter.Float64Histogram("tripgo.outbox.age", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	published, err := meter.Int64Counter("tripgo.outbox.published")
	if err != nil {
		return nil, err
	}
	return &Publisher{repo: repo, tx: tx, publish: publish, cfg: cfg, logger: logger, pending: pending, age: age, published: published, now: time.Now}, nil
}

func (p *Publisher) Start(ctx context.Context) {
	ctx, p.stop = context.WithCancel(ctx)
	p.done = make(chan struct{})
	go func() {
		defer close(p.done)
		defer p.logger.InfoContext(ctx, "outbox publisher stopped")
		p.logger.InfoContext(ctx, "outbox publisher started")
		ticker := time.NewTicker(p.cfg.PollInterval)
		defer ticker.Stop()
		for {
			if err := p.RunOnce(ctx); err != nil && ctx.Err() == nil {
				p.logger.ErrorContext(ctx, "outbox batch failed", slog.Any("error", err))
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (p *Publisher) Shutdown(ctx context.Context) error {
	if p.done == nil {
		return nil
	}
	p.stop()
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Publisher) RunOnce(ctx context.Context) error {
	batchCtx, cancel := context.WithTimeout(ctx, p.cfg.BatchTimeout)
	defer cancel()
	var succeeded, failed int64
	err := p.tx.Do(batchCtx, func(txCtx context.Context) error {
		events, err := p.repo.Pending(txCtx, p.cfg.BatchSize)
		if err != nil {
			return err
		}
		for _, event := range events {
			eventCtx := propagation.TraceContext{}.Extract(txCtx, propagation.MapCarrier(event.TraceHeaders))
			if err := p.publish(eventCtx, event); err != nil {
				next := p.now().Add(p.cfg.Backoff.Delay(event.Attempts))
				if err := p.repo.MarkFailed(txCtx, event.ID, next, err); err != nil {
					return err
				}
				failed++
				p.logger.WarnContext(eventCtx, "outbox publication deferred", slog.String("event_id", event.ID.String()), slog.Time("next_attempt_at", next), slog.Any("error", err))
				continue
			}
			if err := p.repo.MarkPublished(txCtx, event.ID); err != nil {
				return err
			}
			succeeded++
		}
		return nil
	})
	if err != nil {
		return err
	}
	if succeeded > 0 {
		p.published.Add(ctx, succeeded, metric.WithAttributes(attribute.String("result", "ok")))
	}
	if failed > 0 {
		p.published.Add(ctx, failed, metric.WithAttributes(attribute.String("result", "error")))
	}
	pending, age, err := p.repo.Stats(ctx)
	if err != nil {
		return err
	}
	p.pending.Record(ctx, pending)
	p.age.Record(ctx, age)
	return nil
}

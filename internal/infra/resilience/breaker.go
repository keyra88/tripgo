package resilience

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var ErrCircuitOpen = errors.New("push circuit breaker open")

type BreakerConfig struct {
	Failures, Successes int
	OpenTimeout         time.Duration
}

type Breaker struct {
	mu                  sync.Mutex
	cfg                 BreakerConfig
	state               string
	generation          uint64
	failures, successes int
	probe               bool
	opened              time.Time
	now                 func() time.Time
	transitions         metric.Int64Counter
}

type Permit struct {
	generation uint64
}

type Outcome int

const (
	Neutral Outcome = iota
	Healthy
	Failed
)

func NewBreaker(cfg BreakerConfig, meter metric.Meter) (*Breaker, error) {
	counter, err := meter.Int64Counter("tripgo.circuitbreaker.transitions")
	if err != nil {
		return nil, err
	}
	return &Breaker{cfg: cfg, state: "closed", now: time.Now, transitions: counter}, nil
}

func (b *Breaker) Allow(ctx context.Context) (Permit, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == "open" {
		if b.now().Sub(b.opened) < b.cfg.OpenTimeout {
			return Permit{}, ErrCircuitOpen
		}
		b.transition(ctx, "half-open")
	}
	if b.state == "half-open" {
		if b.probe {
			return Permit{}, ErrCircuitOpen
		}
		b.probe = true
	}
	return Permit{generation: b.generation}, nil
}

func (b *Breaker) Done(ctx context.Context, permit Permit, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if permit.generation != b.generation {
		return
	}
	if b.state == "half-open" {
		b.probe = false
		if outcome == Failed {
			b.transition(ctx, "open")
		}
		if outcome == Healthy {
			b.successes++
			if b.successes >= b.cfg.Successes {
				b.transition(ctx, "closed")
			}
		}
		return
	}
	if outcome == Healthy {
		b.failures = 0
	}
	if outcome == Failed {
		b.failures++
		if b.failures >= b.cfg.Failures {
			b.transition(ctx, "open")
		}
	}
}

func (b *Breaker) transition(ctx context.Context, next string) {
	b.transitions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", "push.send"), attribute.String("from", b.state), attribute.String("to", next)))
	b.state = next
	b.generation++
	b.failures, b.successes, b.probe = 0, 0, false
	if next == "open" {
		b.opened = b.now()
	}
}

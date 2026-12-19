package resilience

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var ErrThrottled = errors.New("push rate limit exceeded")

type Limiter struct {
	mu                  sync.Mutex
	rate, burst, tokens float64
	last                time.Time
	now                 func() time.Time
	decisions           metric.Int64Counter
	logger              *slog.Logger
}

func NewLimiter(rps float64, burst int, meter metric.Meter, logger *slog.Logger) (*Limiter, error) {
	counter, err := meter.Int64Counter("tripgo.ratelimit.decisions")
	if err != nil {
		return nil, err
	}
	return &Limiter{rate: rps, burst: float64(burst), tokens: float64(burst), last: time.Now(), now: time.Now, decisions: counter, logger: logger}, nil
}

func (l *Limiter) Allow(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	now := l.now()
	if now.After(l.last) {
		l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
		l.last = now
	}
	allowed := l.tokens >= 1
	if allowed {
		l.tokens--
	}
	l.mu.Unlock()
	result := "allowed"
	if !allowed {
		result = "throttled"
	}
	l.decisions.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", "push.send"), attribute.String("result", result)))
	if !allowed {
		l.logger.WarnContext(ctx, "push rate limited")
		return ErrThrottled
	}
	return nil
}

package resilience

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Policy struct {
	MaxAttempts        int
	Initial, Max       time.Duration
	Multiplier, Jitter float64
}

func (p Policy) Validate() error {
	if p.MaxAttempts < 1 || p.Initial <= 0 || p.Max < p.Initial || p.Multiplier < 1 || math.IsNaN(p.Multiplier) || math.IsInf(p.Multiplier, 0) || p.Jitter < 0 || p.Jitter > 1 || math.IsNaN(p.Jitter) {
		return fmt.Errorf("invalid retry policy: attempts and delays must be positive, max >= initial, multiplier >= 1, jitter in [0,1]")
	}
	return nil
}

func (p Policy) Delay(attempt int) time.Duration {
	var random [8]byte
	_, _ = rand.Read(random[:])
	sample := float64(binary.LittleEndian.Uint64(random[:])>>11) / (1 << 53)
	return p.delay(attempt, sample)
}

func (p Policy) delay(attempt int, sample float64) time.Duration {
	base := min(float64(p.Max), float64(p.Initial)*math.Pow(p.Multiplier, float64(attempt)))
	delay := base * (1 + p.Jitter*(2*sample-1))
	if delay >= float64(p.Max) {
		return p.Max
	}
	return time.Duration(delay)
}

type Retry struct {
	Policy   Policy
	attempts metric.Int64Counter
	logger   *slog.Logger
}

func NewRetry(policy Policy, meter metric.Meter, logger *slog.Logger) (*Retry, error) {
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	counter, err := meter.Int64Counter("tripgo.retry.attempts")
	if err != nil {
		return nil, err
	}
	return &Retry{Policy: policy, attempts: counter, logger: logger}, nil
}

type Decision struct {
	Retry bool
	After *time.Duration
}

func (r *Retry) Do(ctx context.Context, operation string, call func(context.Context) (Decision, error)) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		decision, err := call(ctx)
		if err == nil {
			r.record(ctx, operation, "success")
			return nil
		}
		if !decision.Retry {
			return err
		}
		if ctx.Err() != nil || attempt+1 >= r.Policy.MaxAttempts {
			r.record(ctx, operation, "exhausted")
			return err
		}
		delay := r.Policy.Delay(attempt)
		if decision.After != nil {
			delay = *decision.After
		}
		r.record(ctx, operation, "retry")
		r.logger.WarnContext(ctx, "retry outgoing call", slog.String("operation", operation), slog.Int("attempt", attempt+2), slog.Duration("delay", delay), slog.Any("error", err))
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			r.record(ctx, operation, "exhausted")
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *Retry) record(ctx context.Context, operation, outcome string) {
	r.attempts.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", operation), attribute.String("outcome", outcome)))
}

func RetryAfter(value string, now time.Time) *time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil && seconds >= 0 && seconds <= math.MaxInt64/int64(time.Second) {
		delay := time.Duration(seconds) * time.Second
		return &delay
	}
	if date, err := http.ParseTime(value); err == nil {
		delay := max(time.Duration(0), date.Sub(now))
		return &delay
	}
	return nil
}

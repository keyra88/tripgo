package resilience

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func TestBackoff(t *testing.T) {
	policy := Policy{MaxAttempts: 5, Initial: 100 * time.Millisecond, Max: 500 * time.Millisecond, Multiplier: 2, Jitter: 0.2}
	for i, want := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 500 * time.Millisecond, 500 * time.Millisecond} {
		require.Equal(t, want, policy.delay(i, 0.5))
		for _, sample := range []float64{0, 0.25, 0.75, 1} {
			delay := policy.delay(i, sample)
			require.GreaterOrEqual(t, delay, time.Duration(float64(want)*0.8))
			require.LessOrEqual(t, delay, min(policy.Max, time.Duration(float64(want)*1.2)))
		}
	}
}

func TestBackoffDurationOverflow(t *testing.T) {
	policy := Policy{MaxAttempts: 3, Initial: time.Hour, Max: time.Duration(math.MaxInt64), Multiplier: 2, Jitter: 1}
	require.Equal(t, policy.Max, policy.delay(100, 1))
}

func TestRetryDeterministic(t *testing.T) {
	for _, tc := range []struct {
		name        string
		decision    Decision
		successAt   int
		wantCalls   int
		wantElapsed time.Duration
	}{
		{name: "success on third", decision: Decision{Retry: true}, successAt: 3, wantCalls: 3, wantElapsed: 300 * time.Millisecond},
		{name: "exhausted", decision: Decision{Retry: true}, wantCalls: 3, wantElapsed: 300 * time.Millisecond},
		{name: "permanent", wantCalls: 1},
		{name: "retry-after", decision: Decision{Retry: true, After: ptr(2 * time.Second)}, successAt: 2, wantCalls: 2, wantElapsed: 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				retry := testRetry(t)
				start := time.Now()
				calls := 0
				failure := errors.New("failed")
				err := retry.Do(t.Context(), "test", func(context.Context) (Decision, error) {
					calls++
					if calls == tc.successAt {
						return Decision{}, nil
					}
					return tc.decision, failure
				})
				if tc.successAt > 0 {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, failure)
				}
				require.Equal(t, tc.wantCalls, calls)
				require.Equal(t, tc.wantElapsed, time.Since(start))
			})
		})
	}
}

func TestRetryCancellationAndBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		retry := testRetry(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- retry.Do(ctx, "test", func(context.Context) (Decision, error) {
				close(started)
				return Decision{Retry: true}, errors.New("temporary")
			})
		}()
		<-started
		synctest.Wait()
		cancel()
		require.ErrorIs(t, <-result, context.Canceled)
		ctx, cancel = context.WithTimeout(t.Context(), 150*time.Millisecond)
		defer cancel()
		start := time.Now()
		calls := 0
		err := retry.Do(ctx, "test", func(context.Context) (Decision, error) {
			calls++
			return Decision{Retry: true}, errors.New("temporary")
		})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 2, calls)
		require.Equal(t, 150*time.Millisecond, time.Since(start))
	})
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	require.Equal(t, 3*time.Second, *RetryAfter("3", now))
	require.Equal(t, 5*time.Second, *RetryAfter("Thu, 01 Jan 2026 00:00:05 GMT", now))
	require.Nil(t, RetryAfter("oops", now))
	require.Nil(t, RetryAfter("-1", now))
}

func TestLimiterRefillAndBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, err := NewLimiter(10, 3, noop.NewMeterProvider().Meter("test"), slog.Default())
		require.NoError(t, err)
		for range 3 {
			require.NoError(t, l.Allow(t.Context()))
		}
		require.ErrorIs(t, l.Allow(t.Context()), ErrThrottled)
		base := time.Now()
		for tick := 1; tick <= 10; tick++ {
			now := base.Add(time.Duration(tick) * 100 * time.Millisecond)
			l.now = func() time.Time { return now }
			require.NoError(t, l.Allow(t.Context()))
			require.ErrorIs(t, l.Allow(t.Context()), ErrThrottled)
		}
		l.now = func() time.Time { return base.Add(10 * time.Second) }
		for range 3 {
			require.NoError(t, l.Allow(t.Context()))
		}
		require.ErrorIs(t, l.Allow(t.Context()), ErrThrottled)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, l.Allow(ctx), context.Canceled)
	})
}

func TestLimiterConcurrent(t *testing.T) {
	l, err := NewLimiter(10, 7, noop.NewMeterProvider().Meter("test"), slog.Default())
	require.NoError(t, err)
	now := l.last
	l.now = func() time.Time { return now }
	var wg sync.WaitGroup
	var allowed atomic.Int64
	for range 100 {
		wg.Go(func() {
			if l.Allow(t.Context()) == nil {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 7, allowed.Load())
}

func TestBreakerCycleAndFailedProbe(t *testing.T) {
	b, err := NewBreaker(BreakerConfig{Failures: 2, Successes: 2, OpenTimeout: time.Second}, noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	now := time.Now()
	b.now = func() time.Time { return now }
	ctx := t.Context()
	old, err := b.Allow(ctx)
	require.NoError(t, err)
	for range 2 {
		p, err := b.Allow(ctx)
		require.NoError(t, err)
		b.Done(ctx, p, Failed)
	}
	require.Equal(t, "open", b.state)
	b.Done(ctx, old, Healthy)
	_, err = b.Allow(ctx)
	require.ErrorIs(t, err, ErrCircuitOpen)
	now = now.Add(time.Second)
	p, err := b.Allow(ctx)
	require.NoError(t, err)
	require.Equal(t, "half-open", b.state)
	_, err = b.Allow(ctx)
	require.ErrorIs(t, err, ErrCircuitOpen)
	b.Done(ctx, p, Failed)
	require.Equal(t, "open", b.state)
	now = now.Add(time.Second)
	for range 2 {
		p, err := b.Allow(ctx)
		require.NoError(t, err)
		b.Done(ctx, p, Healthy)
	}
	require.Equal(t, "closed", b.state)
}

func TestBreakerConcurrentHalfOpen(t *testing.T) {
	b, err := NewBreaker(BreakerConfig{Failures: 1, Successes: 1, OpenTimeout: time.Second}, noop.NewMeterProvider().Meter("test"))
	require.NoError(t, err)
	now := time.Now()
	b.now = func() time.Time { return now }
	p, err := b.Allow(t.Context())
	require.NoError(t, err)
	b.Done(t.Context(), p, Failed)
	now = now.Add(time.Second)
	var wg sync.WaitGroup
	var allowed atomic.Int64
	for range 100 {
		wg.Go(func() {
			if _, err := b.Allow(t.Context()); err == nil {
				allowed.Add(1)
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, allowed.Load())
}

func testRetry(t *testing.T) *Retry {
	t.Helper()
	r, err := NewRetry(Policy{MaxAttempts: 3, Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}, noop.NewMeterProvider().Meter("test"), slog.Default())
	require.NoError(t, err)
	return r
}

func ptr(d time.Duration) *time.Duration { return &d }

func TestResilienceMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })
	meter := provider.Meter("test")
	ctx := t.Context()
	limiter, err := NewLimiter(1, 1, meter, slog.Default())
	require.NoError(t, err)
	now := limiter.last
	limiter.now = func() time.Time { return now }
	require.NoError(t, limiter.Allow(ctx))
	require.ErrorIs(t, limiter.Allow(ctx), ErrThrottled)
	breaker, err := NewBreaker(BreakerConfig{Failures: 1, Successes: 1, OpenTimeout: time.Second}, meter)
	require.NoError(t, err)
	breaker.now = func() time.Time { return now }
	permit, err := breaker.Allow(ctx)
	require.NoError(t, err)
	breaker.Done(ctx, permit, Failed)
	now = now.Add(time.Second)
	permit, err = breaker.Allow(ctx)
	require.NoError(t, err)
	breaker.Done(ctx, permit, Healthy)
	retry, err := NewRetry(Policy{MaxAttempts: 1, Initial: time.Millisecond, Max: time.Second, Multiplier: 2}, meter, slog.Default())
	require.NoError(t, err)
	require.NoError(t, retry.Do(ctx, "test", func(context.Context) (Decision, error) { return Decision{}, nil }))
	require.Error(t, retry.Do(ctx, "test", func(context.Context) (Decision, error) { return Decision{Retry: true}, errors.New("failure") }))
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &data))
	counts := map[string]map[string]int64{}
	for _, metric := range data.ScopeMetrics[0].Metrics {
		summed := metric.Data.(metricdata.Sum[int64])
		counts[metric.Name] = map[string]int64{}
		for _, p := range summed.DataPoints {
			for _, k := range []string{"result", "outcome", "to"} {
				if v, ok := p.Attributes.Value(attribute.Key(k)); ok {
					counts[metric.Name][v.AsString()] = p.Value
				}
			}
		}
	}
	require.Equal(t, map[string]int64{"allowed": 1, "throttled": 1}, counts["tripgo.ratelimit.decisions"])
	require.Equal(t, map[string]int64{"open": 1, "half-open": 1, "closed": 1}, counts["tripgo.circuitbreaker.transitions"])
	require.Equal(t, map[string]int64{"success": 1, "exhausted": 1}, counts["tripgo.retry.attempts"])
}

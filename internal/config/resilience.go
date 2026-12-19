package config

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/keyra88/tripgo/internal/infra/resilience"
)

type ResilienceConfig struct {
	Retry                resilience.Policy
	PushAttemptTimeout   time.Duration
	RateRPS              float64
	RateBurst            int
	Breaker              resilience.BreakerConfig
	BrokerAttemptTimeout time.Duration
	OutboxPollInterval   time.Duration
	OutboxBatchSize      int
	OutboxBatchTimeout   time.Duration
}

func loadResilience() (cfg ResilienceConfig, err error) {
	if cfg.Retry.MaxAttempts, err = parsePositiveInt("PUSH_RETRY_MAX_ATTEMPTS", 3); err != nil {
		return cfg, err
	}
	if cfg.Retry.Initial, err = parseEnvDuration("PUSH_BACKOFF_INITIAL", "100ms"); err != nil {
		return cfg, err
	}
	if cfg.Retry.Max, err = parseEnvDuration("PUSH_BACKOFF_MAX", "2s"); err != nil {
		return cfg, err
	}
	if cfg.Retry.Multiplier, err = parseFloat("PUSH_BACKOFF_MULTIPLIER", "2.0"); err != nil {
		return cfg, err
	}
	if cfg.Retry.Jitter, err = parseFloat("PUSH_BACKOFF_JITTER", "0.2"); err != nil {
		return cfg, err
	}
	if err = cfg.Retry.Validate(); err != nil {
		return cfg, err
	}
	if cfg.PushAttemptTimeout, err = parseEnvDuration("PUSH_ATTEMPT_TIMEOUT", "300ms"); err != nil {
		return cfg, err
	}
	if cfg.RateRPS, err = parseFloat("PUSH_RATE_LIMIT_RPS", "10"); err != nil {
		return cfg, err
	}
	if cfg.RateRPS <= 0 {
		return cfg, fmt.Errorf("PUSH_RATE_LIMIT_RPS must be positive")
	}
	if cfg.RateBurst, err = parsePositiveInt("PUSH_RATE_LIMIT_BURST", 4); err != nil {
		return cfg, err
	}
	if cfg.Breaker.Failures, err = parsePositiveInt("PUSH_BREAKER_FAILURE_THRESHOLD", 5); err != nil {
		return cfg, err
	}
	if cfg.Breaker.Successes, err = parsePositiveInt("PUSH_BREAKER_SUCCESS_THRESHOLD", 2); err != nil {
		return cfg, err
	}
	if cfg.Breaker.OpenTimeout, err = parseEnvDuration("PUSH_BREAKER_OPEN_TIMEOUT", "5s"); err != nil {
		return cfg, err
	}
	if cfg.BrokerAttemptTimeout, err = parseEnvDuration("BROKER_ATTEMPT_TIMEOUT", "500ms"); err != nil {
		return cfg, err
	}
	if cfg.OutboxPollInterval, err = parseEnvDuration("OUTBOX_POLL_INTERVAL", "1s"); err != nil {
		return cfg, err
	}
	if cfg.OutboxBatchSize, err = parsePositiveInt("OUTBOX_BATCH_SIZE", 10); err != nil {
		return cfg, err
	}
	if cfg.OutboxBatchTimeout, err = parseEnvDuration("OUTBOX_BATCH_TIMEOUT", "30s"); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func parseFloat(key, def string) (float64, error) {
	value, err := strconv.ParseFloat(getEnv(key, def), 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, fmt.Errorf("%s must be a finite number", key)
	}
	return value, nil
}

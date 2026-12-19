package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestResilienceConfigValidation(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"PUSH_RETRY_MAX_ATTEMPTS", "0"}, {"PUSH_BACKOFF_INITIAL", "-1s"}, {"PUSH_BACKOFF_MAX", "1ns"}, {"PUSH_BACKOFF_MULTIPLIER", "0.5"}, {"PUSH_BACKOFF_JITTER", "1.1"}, {"PUSH_RATE_LIMIT_RPS", "NaN"}, {"PUSH_RATE_LIMIT_RPS", "0"}, {"PUSH_RATE_LIMIT_BURST", "-1"}, {"PUSH_BREAKER_FAILURE_THRESHOLD", "0"}, {"PUSH_BREAKER_SUCCESS_THRESHOLD", "0"}, {"PUSH_BREAKER_OPEN_TIMEOUT", "0s"}, {"BROKER_ATTEMPT_TIMEOUT", "0s"}, {"OUTBOX_POLL_INTERVAL", "0s"}, {"OUTBOX_BATCH_SIZE", "0"}, {"OUTBOX_BATCH_TIMEOUT", "0s"},
	} {
		t.Run(tc.key, func(t *testing.T) { t.Setenv(tc.key, tc.value); _, err := loadResilience(); require.Error(t, err) })
	}
	t.Setenv("PUSH_RATE_LIMIT_RPS", "12.5")
	t.Setenv("PUSH_RATE_LIMIT_BURST", "9")
	t.Setenv("PUSH_ATTEMPT_TIMEOUT", "350ms")
	cfg, err := loadResilience()
	require.NoError(t, err)
	require.Equal(t, 12.5, cfg.RateRPS)
	require.Equal(t, 9, cfg.RateBurst)
	require.Equal(t, 350*time.Millisecond, cfg.PushAttemptTimeout)
}

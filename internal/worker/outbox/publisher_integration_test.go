//go:build integration

package outbox

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/goleak"

	"github.com/keyra88/tripgo/internal/infra/postgres/transaction"
	"github.com/keyra88/tripgo/internal/infra/resilience"
	"github.com/keyra88/tripgo/internal/model"
	repooutbox "github.com/keyra88/tripgo/internal/repository/outbox"
)

func TestOutboxRecoveryAndOrdering(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db, repo, tx := testRepository(t)
	group := uuid.New()
	first, second := insertEvent(t, db, group, time.Now().Add(-time.Hour)), insertEvent(t, db, group, time.Now().Add(-time.Minute))
	failure := errors.New("broker unavailable")
	var sent []uuid.UUID
	publisher := testPublisher(t, repo, tx, func(_ context.Context, e model.OutboxEvent) error { sent = append(sent, e.ID); return failure })
	require.NoError(t, publisher.RunOnce(t.Context()))
	require.Equal(t, []uuid.UUID{first}, sent)
	var attempts int
	var next time.Time
	var published *time.Time
	var last *string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT attempts,next_attempt_at,published_at,last_error FROM outbox_events WHERE id=$1`, first).Scan(&attempts, &next, &published, &last))
	require.Equal(t, 1, attempts)
	require.Nil(t, published)
	require.Equal(t, failure.Error(), *last)
	require.True(t, next.After(time.Now()))
	require.NoError(t, publisher.RunOnce(t.Context()))
	require.Equal(t, []uuid.UUID{first}, sent)
	_, err := db.Exec(t.Context(), `UPDATE outbox_events SET next_attempt_at=now() WHERE id=$1`, first)
	require.NoError(t, err)
	failure = nil
	require.NoError(t, publisher.RunOnce(t.Context()))
	require.Equal(t, []uuid.UUID{first, first}, sent)
	require.NoError(t, publisher.RunOnce(t.Context()))
	require.Equal(t, []uuid.UUID{first, first, second}, sent)
	var count int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM outbox_events WHERE aggregate_id=$1 AND published_at IS NOT NULL AND last_error IS NULL`, group).Scan(&count))
	require.Equal(t, 2, count)
}

func TestOutboxConcurrentPublishersSkipLocked(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db, repo, tx := testRepository(t)
	first := insertEvent(t, db, uuid.New(), time.Now().Add(-time.Hour))
	second := insertEvent(t, db, uuid.New(), time.Now().Add(-time.Minute))
	started := make(chan uuid.UUID, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	p1 := testPublisher(t, repo, tx, func(ctx context.Context, e model.OutboxEvent) error {
		started <- e.ID
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	p1.cfg.BatchSize = 1
	var once sync.Once
	defer once.Do(func() { close(release) })
	go func() { done <- p1.RunOnce(t.Context()) }()
	select {
	case id := <-started:
		require.Equal(t, first, id)
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not lock row")
	}
	var sent []uuid.UUID
	p2 := testPublisher(t, repo, tx, func(_ context.Context, e model.OutboxEvent) error { sent = append(sent, e.ID); return nil })
	require.NoError(t, p2.RunOnce(t.Context()))
	require.Equal(t, []uuid.UUID{second}, sent)
	once.Do(func() { close(release) })
	require.NoError(t, <-done)
	require.NoError(t, p2.RunOnce(t.Context()))
	require.Equal(t, []uuid.UUID{second}, sent)
}

func TestPublisherShutdownCancelsInFlight(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db, repo, tx := testRepository(t)
	id := insertEvent(t, db, uuid.New(), time.Now().Add(-time.Minute))
	started := make(chan struct{})
	p := testPublisher(t, repo, tx, func(ctx context.Context, _ model.OutboxEvent) error { close(started); <-ctx.Done(); return ctx.Err() })
	p.Start(t.Context())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, p.Shutdown(ctx))
	})
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not start")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, p.Shutdown(ctx))
	var published *time.Time
	require.NoError(t, db.QueryRow(ctx, "SELECT published_at FROM outbox_events WHERE id=$1", id).Scan(&published))
	require.Nil(t, published)
	restored := testPublisher(t, repo, tx, func(context.Context, model.OutboxEvent) error { return nil })
	require.NoError(t, restored.RunOnce(ctx))
	require.NoError(t, db.QueryRow(ctx, "SELECT published_at FROM outbox_events WHERE id=$1", id).Scan(&published))
	require.NotNil(t, published)
}

func testRepository(t *testing.T) (*pgxpool.Pool, *repooutbox.Repository, transaction.TxManager) {
	t.Helper()
	_ = godotenv.Load("../../../.env")
	url := os.Getenv("DATABASE_URL")
	require.NotEmpty(t, url)
	db, err := pgxpool.New(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	_, err = db.Exec(t.Context(), "TRUNCATE outbox_events")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 3*time.Second)
		defer cancel()
		_, err := db.Exec(ctx, "TRUNCATE outbox_events")
		require.NoError(t, err)
	})
	return db, repooutbox.New(db, 3*time.Second), transaction.New(db, 3*time.Second)
}

func insertEvent(t *testing.T, db *pgxpool.Pool, group uuid.UUID, created time.Time) uuid.UUID {
	t.Helper()
	id := uuid.New()
	_, err := db.Exec(t.Context(), `INSERT INTO outbox_events(id,aggregate_type,aggregate_id,event_type,payload,created_at,next_attempt_at) VALUES($1,'trip',$2,'trip.completed','{}',$3,$3)`, id, group, created)
	require.NoError(t, err)
	return id
}

func testPublisher(t *testing.T, repo repository, tx transactionManager, publish func(context.Context, model.OutboxEvent) error) *Publisher {
	t.Helper()
	p, err := New(repo, tx, publish, Config{PollInterval: time.Hour, BatchTimeout: 10 * time.Second, BatchSize: 10, Backoff: resilience.Policy{MaxAttempts: 3, Initial: time.Hour, Max: time.Hour, Multiplier: 2}}, noop.NewMeterProvider().Meter("test"), slog.Default())
	require.NoError(t, err)
	return p
}

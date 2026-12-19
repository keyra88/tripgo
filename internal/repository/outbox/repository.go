package outbox

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/propagation"

	"github.com/keyra88/tripgo/internal/infra/postgres"
	"github.com/keyra88/tripgo/internal/infra/postgres/transaction"
	"github.com/keyra88/tripgo/internal/model"
)

type Repository struct {
	pool    *pgxpool.Pool
	timeout time.Duration
}

func New(pool *pgxpool.Pool, timeout time.Duration) *Repository {
	return &Repository{pool: pool, timeout: timeout}
}

func (r *Repository) queryContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(postgres.WithCollection(ctx, "outbox_events"), r.timeout)
}

func inTransaction(ctx context.Context) (pgx.Tx, error) {
	tx := transaction.ExtractTx(ctx)
	if tx == nil {
		return nil, fmt.Errorf("outbox operation requires transaction")
	}
	return tx, nil
}

func (r *Repository) AddCompleted(ctx context.Context, trip *model.Trip) error {
	event, err := model.NewTripCompletedEvent(trip)
	if err != nil {
		return fmt.Errorf("encode completion event: %w", err)
	}
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	ctx, cancel := r.queryContext(ctx)
	defer cancel()
	tx, err := inTransaction(ctx)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, trace_headers, created_at, next_attempt_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$7)`, event.ID, event.AggregateType, event.AggregateID, event.EventType, event.Payload, map[string]string(carrier), event.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}
	return nil
}

func (r *Repository) Pending(ctx context.Context, limit int) ([]model.OutboxEvent, error) {
	ctx, cancel := r.queryContext(ctx)
	defer cancel()
	tx, err := inTransaction(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT o.id, o.aggregate_type, o.aggregate_id, o.event_type, o.payload, o.trace_headers, o.created_at, o.attempts
		FROM outbox_events o
		WHERE o.published_at IS NULL AND o.next_attempt_at <= now()
		AND NOT EXISTS (SELECT 1 FROM outbox_events earlier
			WHERE earlier.aggregate_type = o.aggregate_type AND earlier.aggregate_id = o.aggregate_id
			AND earlier.published_at IS NULL AND (earlier.created_at, earlier.id) < (o.created_at, o.id))
		ORDER BY o.next_attempt_at, o.created_at, o.id LIMIT $1 FOR UPDATE OF o SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("select pending outbox events: %w", err)
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.OutboxEvent, error) {
		var event model.OutboxEvent
		err := row.Scan(&event.ID, &event.AggregateType, &event.AggregateID, &event.EventType, &event.Payload, &event.TraceHeaders, &event.CreatedAt, &event.Attempts)
		return event, err
	})
	if err != nil {
		return nil, fmt.Errorf("read pending outbox events: %w", err)
	}
	return events, nil
}

func (r *Repository) MarkPublished(ctx context.Context, id uuid.UUID) error {
	ctx, cancel := r.queryContext(ctx)
	defer cancel()
	tx, err := inTransaction(ctx)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE outbox_events SET published_at = clock_timestamp(), last_error = NULL WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	return nil
}

func (r *Repository) MarkFailed(ctx context.Context, id uuid.UUID, next time.Time, cause error) error {
	ctx, cancel := r.queryContext(ctx)
	defer cancel()
	tx, err := inTransaction(ctx)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE outbox_events SET attempts = attempts + 1, next_attempt_at = $2, last_error = $3 WHERE id = $1`, id, next, cause.Error())
	if err != nil {
		return fmt.Errorf("record outbox failure: %w", err)
	}
	return nil
}

func (r *Repository) Stats(ctx context.Context) (int64, float64, error) {
	ctx, cancel := r.queryContext(ctx)
	defer cancel()
	var pending int64
	var age float64
	err := r.pool.QueryRow(ctx, `SELECT count(*), COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - min(created_at))), 0)::float8 FROM outbox_events WHERE published_at IS NULL`).Scan(&pending, &age)
	if err != nil {
		return 0, 0, fmt.Errorf("read outbox stats: %w", err)
	}
	return pending, max(0, age), nil
}

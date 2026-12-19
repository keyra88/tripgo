//go:build integration

package positions

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	finishhttp "github.com/keyra88/tripgo/internal/http/trip/finish"
	"github.com/keyra88/tripgo/internal/infra/postgres/transaction"
	"github.com/keyra88/tripgo/internal/model"
	repooutbox "github.com/keyra88/tripgo/internal/repository/outbox"
	repotrip "github.com/keyra88/tripgo/internal/repository/trip"
	finishuc "github.com/keyra88/tripgo/internal/usecase/trip/finish"
)

func TestHTTPFinishCancelsQueuedPositionRequest(t *testing.T) {
	f := newPoolFixture(t, 1, 1)
	first, queued := staleTrip(), staleTrip()
	repo, outboxRepo, tx := newFinishTestRepository(t, queued)

	started := make(chan struct{})
	release := make(chan struct{})
	f.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute).Return([]model.StaleTrip{first}, nil)
	f.push.EXPECT().RequestPosition(gomock.Any(), first.TripID, first.DriverID).
		DoAndReturn(func(ctx context.Context, _, _ uuid.UUID) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

	f.pool.Start(t.Context())
	f.tick(t)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start the first push")
	}

	f.repo.EXPECT().ListStaleTrips(gomock.Any(), time.Minute).Return([]model.StaleTrip{queued}, nil)
	f.pool.check(t.Context())
	require.Len(t, f.pool.jobs, 1)

	handler := finishhttp.New(finishuc.New(repo, repo, outboxRepo, tx, f.pool, nil, nil), nil)
	resp := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/trips/"+queued.TripID.String()+"/finish", nil)
	handler.Handle(resp, req, queued.TripID)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	saved, err := repo.GetTripByID(t.Context(), queued.TripID)
	require.NoError(t, err)
	require.Equal(t, model.StatusCompleted, saved.Status)

	close(release)
	shutdown, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, f.pool.Shutdown(shutdown))
	counts := resultCounts(f.collect(t)["tripgo.position_requests"])
	require.EqualValues(t, 1, counts["cancelled"])
}

func newFinishTestRepository(t *testing.T, queued model.StaleTrip) (*repotrip.Repository, *repooutbox.Repository, transaction.TxManager) {
	t.Helper()
	_ = godotenv.Load("../../../.env")
	dbURL := os.Getenv("DATABASE_URL")
	require.NotEmpty(t, dbURL, "DATABASE_URL is required for the integration test")

	const queryTimeout = 3 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)
	defer cancel()
	db, err := pgxpool.New(ctx, dbURL)
	require.NoError(t, err)
	t.Cleanup(db.Close)

	repo := repotrip.New(db, queryTimeout)
	require.NoError(t, repo.CreateTrip(ctx, &model.Trip{
		ID: queued.TripID, DriverID: queued.DriverID, UserID: uuid.New(),
		Status: model.StatusActive, StartedAt: time.Now().UTC().Add(-time.Hour),
	}))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), queryTimeout)
		defer cancel()
		_, err := db.Exec(ctx, "DELETE FROM outbox_events WHERE aggregate_id = $1", queued.TripID)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "DELETE FROM trips WHERE id = $1", queued.TripID)
		require.NoError(t, err)
	})
	return repo, repooutbox.New(db, queryTimeout), transaction.New(db, queryTimeout)
}

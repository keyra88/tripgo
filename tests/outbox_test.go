//go:build integration

package tests

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/keyra88/tripgo/api"
	"github.com/keyra88/tripgo/internal/config"
)

func TestFinishOutboxAtomicCommitAndRollback(t *testing.T) {
	cfg, err := config.Load()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cnt := newTestService(t, ctx, cfg)
	createTrip := func() string {
		body, err := json.Marshal(api.CreateTripJSONRequestBody{UserId: uuid.New(), DriverId: uuid.New()})
		require.NoError(t, err)
		response := positionRequest(cnt.Server.Handler, http.MethodPost, "/api/v1/trips", body)
		require.Equal(t, http.StatusCreated, response.Code, response.Body.String())
		return response.Header().Get("Location")
	}
	path := createTrip()
	id := path[len("/api/v1/trips/"):]
	response := positionRequest(cnt.Server.Handler, http.MethodPost, path+"/finish", nil)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var status, eventID, payloadID string
	var published *time.Time
	require.NoError(t, cnt.Pool.QueryRow(ctx, `SELECT t.status,o.id::text,o.payload->>'event_id',o.published_at FROM trips t JOIN outbox_events o ON o.aggregate_id=t.id WHERE t.id=$1`, id).Scan(&status, &eventID, &payloadID, &published))
	require.Equal(t, "completed", status)
	require.Equal(t, eventID, payloadID)
	require.Nil(t, published)
	response = positionRequest(cnt.Server.Handler, http.MethodPost, path+"/finish", nil)
	require.Equal(t, http.StatusConflict, response.Code)
	var count int
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", id).Scan(&count))
	require.Equal(t, 1, count)

	path = createTrip()
	id = path[len("/api/v1/trips/"):]
	_, err = cnt.Pool.Exec(ctx, `ALTER TABLE outbox_events ADD CONSTRAINT lab5_test_reject_event CHECK (aggregate_type <> 'trip') NOT VALID`)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, err := cnt.Pool.Exec(cleanup, "ALTER TABLE outbox_events DROP CONSTRAINT IF EXISTS lab5_test_reject_event")
		require.NoError(t, err)
	})
	response = positionRequest(cnt.Server.Handler, http.MethodPost, path+"/finish", nil)
	require.Equal(t, http.StatusInternalServerError, response.Code, response.Body.String())
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT status FROM trips WHERE id=$1", id).Scan(&status))
	require.Equal(t, "active", status)
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT count(*) FROM outbox_events WHERE aggregate_id=$1", id).Scan(&count))
	require.Zero(t, count)
	require.NoError(t, cnt.Pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1 AND to_status='completed'", id).Scan(&count))
	require.Zero(t, count)
}

package positionstream_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/keyra88/tripgo/internal/model"
	"github.com/keyra88/tripgo/internal/usecase/trip/positionstream"
)

func TestWatchNotificationsFollowSuccessfulWrites(t *testing.T) {
	hub := positionstream.New(2)
	id := uuid.New()
	sub, err := hub.Subscribe(t.Context(), id)
	require.NoError(t, err)
	t.Cleanup(sub.Close)

	failed := errors.New("commit failed")
	save := hub.WithSavedPositions(func(context.Context, model.Position) (*model.Position, error) {
		return nil, failed
	})
	finish := hub.WithFinishedTrips(func(context.Context, uuid.UUID) (*model.Trip, error) {
		return nil, failed
	})
	input := model.Position{TripID: id}
	_, err = save(t.Context(), input)
	require.ErrorIs(t, err, failed)
	_, err = finish(t.Context(), id)
	require.ErrorIs(t, err, failed)
	require.Empty(t, sub.Positions())
	select {
	case <-sub.Finished():
		t.Fatal("failed finish closed the subscription")
	default:
	}

	save = hub.WithSavedPositions(func(_ context.Context, position model.Position) (*model.Position, error) {
		position.ID = 42
		return &position, nil
	})
	finish = hub.WithFinishedTrips(func(context.Context, uuid.UUID) (*model.Trip, error) {
		return &model.Trip{ID: id, Status: model.StatusCompleted}, nil
	})
	saved, err := save(t.Context(), input)
	require.NoError(t, err)
	_, err = finish(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, *saved, <-sub.Positions())
	_, open := <-sub.Positions()
	require.False(t, open)
}

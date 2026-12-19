package positionstream

import (
	"context"

	"github.com/google/uuid"

	"github.com/keyra88/tripgo/internal/model"
)

type SavePosition func(context.Context, model.Position) (*model.Position, error)

func (save SavePosition) Execute(ctx context.Context, position model.Position) (*model.Position, error) {
	return save(ctx, position)
}

func (h *Hub) WithSavedPositions(save SavePosition) SavePosition {
	return func(ctx context.Context, input model.Position) (*model.Position, error) {
		unlock, err := h.lockWrites(ctx, input.TripID)
		if err != nil {
			return nil, err
		}
		defer unlock()

		position, err := save(ctx, input)
		if err != nil {
			return nil, err
		}
		h.publish(*position)
		return position, nil
	}
}

type FinishTrip func(context.Context, uuid.UUID) (*model.Trip, error)

func (finish FinishTrip) Execute(ctx context.Context, id uuid.UUID) (*model.Trip, error) {
	return finish(ctx, id)
}

func (h *Hub) WithFinishedTrips(finish FinishTrip) FinishTrip {
	return func(ctx context.Context, id uuid.UUID) (*model.Trip, error) {
		unlock, err := h.lockWrites(ctx, id)
		if err != nil {
			return nil, err
		}
		defer unlock()

		trip, err := finish(ctx, id)
		if err != nil {
			return nil, err
		}
		h.finish(id)
		return trip, nil
	}
}

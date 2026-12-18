package finish

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/convert"
)

type Execute func(context.Context, uuid.UUID) (*domain.Trip, error)

func Handle(ctx context.Context, req *tripv1.FinishTripRequest, execute Execute) (*tripv1.Trip, error) {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	trip, err := execute(ctx, id)
	return convert.Trip(trip), err
}

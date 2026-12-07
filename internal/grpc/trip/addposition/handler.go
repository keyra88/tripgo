package addposition

import (
	"context"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/convert"
)

type Execute func(context.Context, domain.Position) (*domain.Position, error)

func Handle(ctx context.Context, req *tripv1.AddPositionRequest, execute Execute) (*tripv1.Position, error) {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	point, err := convert.Point(req.GetCoordinates(), "coordinates")
	if err != nil {
		return nil, err
	}
	if req.GetRecordedAt() == nil {
		return nil, domain.NewValidationError("recorded_at", "is required")
	}
	at, err := convert.Time(req.GetRecordedAt(), "recorded_at")
	if err != nil {
		return nil, err
	}
	saved, err := execute(ctx, domain.Position{TripID: id, Coordinates: point, RecordedAt: at})
	return convert.Position(saved), err
}

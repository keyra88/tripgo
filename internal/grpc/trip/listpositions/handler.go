package listpositions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/convert"
)

type Execute func(context.Context, uuid.UUID) ([]domain.Position, error)

func Handle(ctx context.Context, req *tripv1.ListPositionsRequest, execute Execute) (*tripv1.ListPositionsResponse, error) {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return nil, err
	}
	from, err := convert.Time(req.GetFrom(), "from")
	if err != nil {
		return nil, err
	}
	to, err := convert.Time(req.GetTo(), "to")
	if err != nil {
		return nil, err
	}
	if req.GetFrom() != nil && req.GetTo() != nil && from.After(to) {
		return nil, domain.NewValidationError("from", "must be at or before to")
	}
	limit := int(req.GetLimit())
	if limit < 0 {
		return nil, domain.NewValidationError("limit", "must be non-negative")
	}

	points, err := execute(ctx, id)
	if err != nil {
		return nil, err
	}
	result := &tripv1.ListPositionsResponse{}
	for _, point := range points {
		if req.GetFrom() != nil && point.RecordedAt.Before(from) || req.GetTo() != nil && point.RecordedAt.After(to) {
			continue
		}
		result.Positions = append(result.Positions, convert.Position(&point))
		if len(result.Positions) == limit {
			break
		}
	}
	return result, nil
}

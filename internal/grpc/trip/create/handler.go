package create

import (
	"context"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/convert"
	"github.com/keyra88/tripgo/internal/usecase/trip/create"
)

type Execute func(context.Context, create.CreateTripInput) (*domain.Trip, bool, error)

func Handle(ctx context.Context, req *tripv1.CreateTripRequest, execute Execute) (*tripv1.Trip, error) {
	in, err := input(req)
	if err != nil {
		return nil, err
	}
	trip, _, err := execute(ctx, in)
	return convert.Trip(trip), err
}

func input(req *tripv1.CreateTripRequest) (create.CreateTripInput, error) {
	var in create.CreateTripInput
	if req == nil || req.Price == nil {
		return in, domain.NewValidationError("price", "is required")
	}
	userID, err := convert.UUID(req.GetUserId(), "user_id")
	if err != nil {
		return in, err
	}
	driverID, err := convert.UUID(req.GetDriverId(), "driver_id")
	if err != nil {
		return in, err
	}
	startPoint, err := convert.Point(req.GetStartPoint(), "start_point")
	if err != nil {
		return in, err
	}
	endPoint, err := convert.Point(req.GetEndPoint(), "end_point")
	if err != nil {
		return in, err
	}
	in = create.CreateTripInput{
		UserID: userID, DriverID: driverID, StartPoint: startPoint, EndPoint: endPoint, Price: req.GetPrice(),
	}
	if req.IdempotencyKey != nil {
		key, err := convert.UUID(req.GetIdempotencyKey(), "idempotency_key")
		if err != nil {
			return in, err
		}
		in.IdempotencyKey = &key
	}
	return in, nil
}

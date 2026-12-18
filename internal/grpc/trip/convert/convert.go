package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
)

func UUID(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, domain.NewValidationError(field, "must be a non-empty UUID")
	}
	return id, nil
}

func Point(value *tripv1.Coordinates, field string) (domain.Point, error) {
	if value == nil {
		return domain.Point{}, domain.NewValidationError(field, "is required")
	}
	if value.Latitude == nil {
		return domain.Point{}, domain.NewValidationError(field+".latitude", "is required")
	}
	if value.Longitude == nil {
		return domain.Point{}, domain.NewValidationError(field+".longitude", "is required")
	}
	return domain.Point{Latitude: value.GetLatitude(), Longitude: value.GetLongitude()}, nil
}

func Time(value *timestamppb.Timestamp, field string) (time.Time, error) {
	if value == nil {
		return time.Time{}, nil
	}
	if err := value.CheckValid(); err != nil {
		return time.Time{}, domain.NewValidationError(field, "must be a valid timestamp")
	}
	return value.AsTime(), nil
}

func Trip(value *domain.Trip) *tripv1.Trip {
	if value == nil {
		return nil
	}
	status := tripv1.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch value.Status {
	case domain.StatusActive:
		status = tripv1.TripStatus_TRIP_STATUS_ACTIVE
	case domain.StatusCompleted:
		status = tripv1.TripStatus_TRIP_STATUS_COMPLETED
	}
	result := &tripv1.Trip{
		Id: value.ID.String(), UserId: value.UserID.String(), DriverId: value.DriverID.String(),
		StartPoint: point(value.StartPoint), EndPoint: point(value.EndPoint),
		Price: value.Price, Status: status, StartedAt: timestamp(value.StartedAt),
	}
	if value.FinishedAt != nil {
		result.FinishedAt = timestamp(*value.FinishedAt)
	}
	if value.LastPositionAt != nil {
		result.LastPositionAt = timestamp(*value.LastPositionAt)
	}
	return result
}

func Position(value *domain.Position) *tripv1.Position {
	if value == nil {
		return nil
	}
	return &tripv1.Position{
		Id: value.ID, TripId: value.TripID.String(), Coordinates: point(value.Coordinates),
		RecordedAt: timestamp(value.RecordedAt),
	}
}

func point(value domain.Point) *tripv1.Coordinates {
	return &tripv1.Coordinates{Latitude: proto.Float64(value.Latitude), Longitude: proto.Float64(value.Longitude)}
}

func timestamp(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value)
}

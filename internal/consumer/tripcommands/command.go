package tripcommands

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	"github.com/keyra88/tripgo/internal/usecase/trip/create"
)

type commandPoint struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

type command struct {
	CommandID uuid.UUID     `json:"command_id"`
	UserID    uuid.UUID     `json:"user_id"`
	DriverID  uuid.UUID     `json:"driver_id"`
	Start     *commandPoint `json:"start_point"`
	End       *commandPoint `json:"end_point"`
	Price     *int64        `json:"price"`
	IssuedAt  time.Time     `json:"issued_at"`
}

func parse(record *kgo.Record) (uuid.UUID, create.CreateTripInput, error) {
	var cmd command
	var input create.CreateTripInput
	if err := json.Unmarshal(record.Value, &cmd); err != nil {
		return uuid.Nil, input, fmt.Errorf("decode create trip command: %w", err)
	}
	if cmd.CommandID == uuid.Nil || cmd.IssuedAt.IsZero() {
		return uuid.Nil, input, domain.NewValidationError("command_id or issued_at", "must be present and non-zero")
	}
	if cmd.DriverID == uuid.Nil || string(record.Key) != cmd.DriverID.String() {
		return uuid.Nil, input, domain.NewValidationError("driver_id", "must match the Kafka key")
	}
	if cmd.Price == nil {
		return uuid.Nil, input, domain.NewValidationError("price", "is required")
	}
	start, err := cmd.Start.point("start_point")
	if err != nil {
		return uuid.Nil, input, err
	}
	end, err := cmd.End.point("end_point")
	if err != nil {
		return uuid.Nil, input, err
	}
	return cmd.CommandID, create.CreateTripInput{
		UserID: cmd.UserID, DriverID: cmd.DriverID, StartPoint: start, EndPoint: end, Price: *cmd.Price,
	}, nil
}

func (p *commandPoint) point(field string) (domain.Point, error) {
	if p == nil || p.Latitude == nil || p.Longitude == nil {
		return domain.Point{}, domain.NewValidationError(field, "latitude and longitude are required")
	}
	return domain.Point{Latitude: *p.Latitude, Longitude: *p.Longitude}, nil
}

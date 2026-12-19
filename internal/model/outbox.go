package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

const TripCompletedEventType = "trip.completed"

type OutboxEvent struct {
	ID, AggregateID          uuid.UUID
	AggregateType, EventType string
	Payload                  json.RawMessage
	TraceHeaders             map[string]string
	CreatedAt                time.Time
	Attempts                 int
}

type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

func NewTripCompletedEvent(trip *Trip) (OutboxEvent, error) {
	id := uuid.New()
	now := trip.FinishedAt.UTC()
	body, err := json.Marshal(TripCompletedEvent{
		EventID: id, EventType: TripCompletedEventType, TripID: trip.ID,
		UserID: trip.UserID, DriverID: trip.DriverID, Price: trip.Price,
		StartedAt: trip.StartedAt.UTC(), FinishedAt: now, OccurredAt: now,
	})
	return OutboxEvent{ID: id, AggregateID: trip.ID, AggregateType: "trip", EventType: TripCompletedEventType, Payload: body, CreatedAt: now}, err
}

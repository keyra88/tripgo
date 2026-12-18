package watchpositions

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	tripv1 "github.com/keyra88/tripgo/internal/generated/trip/v1"
	"github.com/keyra88/tripgo/internal/grpc/trip/convert"
	"github.com/keyra88/tripgo/internal/usecase/trip/positionstream"
)

type GetTrip func(context.Context, uuid.UUID) (*domain.Trip, error)

type Handler struct {
	hub          *positionstream.Hub
	get          GetTrip
	drainTimeout time.Duration
}

func New(hub *positionstream.Hub, get GetTrip, drainTimeout time.Duration) *Handler {
	return &Handler{hub: hub, get: get, drainTimeout: drainTimeout}
}

func (h *Handler) Handle(req *tripv1.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	id, err := convert.UUID(req.GetTripId(), "trip_id")
	if err != nil {
		return err
	}

	sub, err := h.hub.Subscribe(stream.Context(), id)
	if err != nil {
		return watchStatus(err)
	}
	defer sub.Close()
	ctx := sub.Context()
	trip, err := h.get(ctx, id)
	if ctx.Err() != nil {
		return watchStatus(context.Cause(ctx))
	}
	if err != nil {
		return err
	}
	if trip.Status != domain.StatusActive {
		return domain.ErrTripCompleted
	}
	if err := stream.SendHeader(nil); err != nil {
		return err
	}

	sendResult := make(chan error, 1)
	go func() { sendResult <- sendPositions(sub, stream) }()

	select {
	case <-h.hub.Done():
		return watchStatus(positionstream.ErrClosed)
	case <-ctx.Done():
		return watchStatus(context.Cause(ctx))
	case err := <-sendResult:
		return err
	case <-sub.Finished():
		return h.drain(ctx, sendResult)
	}
}

func (h *Handler) drain(ctx context.Context, sendResult <-chan error) error {
	timer := time.NewTimer(h.drainTimeout)
	defer timer.Stop()
	select {
	case err := <-sendResult:
		return err
	case <-h.hub.Done():
		return watchStatus(positionstream.ErrClosed)
	case <-ctx.Done():
		return watchStatus(context.Cause(ctx))
	case <-timer.C:
		return watchStatus(positionstream.ErrSlowSubscriber)
	}
}

func sendPositions(sub *positionstream.Subscription, stream grpc.ServerStreamingServer[tripv1.Position]) error {
	ctx := sub.Context()
	for {
		select {
		case <-ctx.Done():
			return watchStatus(context.Cause(ctx))
		case position, ok := <-sub.Positions():
			if !ok {
				return nil
			}
			if ctx.Err() != nil {
				return watchStatus(context.Cause(ctx))
			}
			if err := stream.Send(convert.Position(&position)); err != nil {
				return err
			}
		}
	}
}

func watchStatus(err error) error {
	switch {
	case errors.Is(err, positionstream.ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, positionstream.ErrSlowSubscriber):
		return status.Error(codes.ResourceExhausted, err.Error())
	default:
		return status.FromContextError(err).Err()
	}
}

package finish_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.uber.org/mock/gomock"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	"github.com/keyra88/tripgo/internal/model"
	"github.com/keyra88/tripgo/internal/usecase/trip/finish"
)

func TestFinishUsecase_Execute(t *testing.T) {
	tripID := uuid.New()
	now := time.Now().UTC()

	activeTrip := &model.Trip{
		ID:        tripID,
		UserID:    uuid.New(),
		DriverID:  uuid.New(),
		Price:     1200,
		Status:    model.StatusActive,
		StartedAt: now.Add(-15 * time.Minute),
	}

	completedTrip := &model.Trip{
		ID:         tripID,
		UserID:     uuid.New(),
		DriverID:   uuid.New(),
		Price:      1200,
		Status:     model.StatusCompleted,
		StartedAt:  now.Add(-30 * time.Minute),
		FinishedAt: &now,
	}

	t.Run("successful finish", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tripRepo := NewMocktripRepository(ctrl)
		histRepo := NewMockhistoryRepository(ctrl)
		outboxRepo := NewMockoutboxRepository(ctrl)
		txMgr := NewMocktxManager(ctrl)
		checks := NewMockpositionChecks(ctrl)
		metrics := NewMockmetricsRecorder(ctrl)

		tripCopy := *activeTrip
		tripRepo.EXPECT().GetTripByID(gomock.Any(), tripID).Return(&tripCopy, nil)

		committed := false
		txMgr.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, fn func(context.Context) error) error {
				err := fn(ctx)
				committed = err == nil
				return err
			},
		)
		checks.EXPECT().Cancel(tripID).Do(func(uuid.UUID) {
			if !committed {
				t.Error("position request cancelled before commit")
			}
		})

		tripRepo.EXPECT().UpdateTrip(gomock.Any(), gomock.Any()).Return(nil)
		histRepo.EXPECT().AddStatusHistory(gomock.Any(), tripID, gomock.Any(), string(model.StatusCompleted), nil, gomock.Any()).Return(nil)
		outboxRepo.EXPECT().AddCompleted(gomock.Any(), gomock.Any()).Return(nil)
		metrics.EXPECT().IncTripsCompleted(gomock.Any())

		uc := finish.New(tripRepo, histRepo, outboxRepo, txMgr, checks, metrics, nil)
		res, err := uc.Execute(context.Background(), tripID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Status != model.StatusCompleted {
			t.Errorf("expected status %s, got %s", model.StatusCompleted, res.Status)
		}
		if res.FinishedAt == nil {
			t.Fatal("expected finished_at to be set")
		}
		if !res.FinishedAt.Equal(res.FinishedAt.Truncate(time.Microsecond)) {
			t.Errorf("finished_at exceeds PostgreSQL timestamp precision: %s", res.FinishedAt)
		}
	})

	t.Run("finish already completed trip returns ErrTripCompleted", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tripRepo := NewMocktripRepository(ctrl)
		histRepo := NewMockhistoryRepository(ctrl)
		outboxRepo := NewMockoutboxRepository(ctrl)
		txMgr := NewMocktxManager(ctrl)
		checks := NewMockpositionChecks(ctrl)

		tripCopy := *completedTrip
		tripRepo.EXPECT().GetTripByID(gomock.Any(), tripID).Return(&tripCopy, nil)

		uc := finish.New(tripRepo, histRepo, outboxRepo, txMgr, checks, nil, nil)
		_, err := uc.Execute(context.Background(), tripID)

		if !errors.Is(err, domain.ErrTripCompleted) {
			t.Fatalf("expected ErrTripCompleted, got: %v", err)
		}
	})

	t.Run("trip not found returns ErrTripNotFound", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tripRepo := NewMocktripRepository(ctrl)
		histRepo := NewMockhistoryRepository(ctrl)
		outboxRepo := NewMockoutboxRepository(ctrl)
		txMgr := NewMocktxManager(ctrl)
		checks := NewMockpositionChecks(ctrl)

		tripRepo.EXPECT().GetTripByID(gomock.Any(), tripID).Return(nil, domain.ErrTripNotFound)

		uc := finish.New(tripRepo, histRepo, outboxRepo, txMgr, checks, nil, nil)
		_, err := uc.Execute(context.Background(), tripID)

		if !errors.Is(err, domain.ErrTripNotFound) {
			t.Fatalf("expected ErrTripNotFound, got: %v", err)
		}
	})

	t.Run("nil uuid returns ErrInvalidRequest", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tripRepo := NewMocktripRepository(ctrl)
		histRepo := NewMockhistoryRepository(ctrl)
		outboxRepo := NewMockoutboxRepository(ctrl)
		txMgr := NewMocktxManager(ctrl)
		checks := NewMockpositionChecks(ctrl)

		uc := finish.New(tripRepo, histRepo, outboxRepo, txMgr, checks, nil, nil)
		_, err := uc.Execute(context.Background(), uuid.Nil)

		if !errors.Is(err, domain.ErrInvalidRequest) {
			t.Fatalf("expected ErrInvalidRequest, got: %v", err)
		}
	})

	t.Run("failed commit preserves pending request", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		tripRepo := NewMocktripRepository(ctrl)
		histRepo := NewMockhistoryRepository(ctrl)
		outboxRepo := NewMockoutboxRepository(ctrl)
		txMgr := NewMocktxManager(ctrl)
		checks := NewMockpositionChecks(ctrl)

		tripCopy := *activeTrip
		tripRepo.EXPECT().GetTripByID(gomock.Any(), tripID).Return(&tripCopy, nil)

		txErr := errors.New("commit failed")
		tripRepo.EXPECT().UpdateTrip(gomock.Any(), gomock.Any()).Return(nil)
		histRepo.EXPECT().AddStatusHistory(gomock.Any(), tripID, gomock.Any(), string(model.StatusCompleted), nil, gomock.Any()).Return(nil)
		outboxRepo.EXPECT().AddCompleted(gomock.Any(), gomock.Any()).Return(nil)
		txMgr.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, fn func(context.Context) error) error {
				if err := fn(ctx); err != nil {
					return err
				}
				return txErr
			},
		)

		uc := finish.New(tripRepo, histRepo, outboxRepo, txMgr, checks, nil, nil)
		_, err := uc.Execute(context.Background(), tripID)

		if !errors.Is(err, txErr) {
			t.Fatalf("expected txErr, got: %v", err)
		}
	})
}

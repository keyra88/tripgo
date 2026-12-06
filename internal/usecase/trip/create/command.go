package create

import (
	"context"

	"github.com/google/uuid"
)

type inboxRepository interface {
	InsertProcessedCommand(ctx context.Context, commandID, tripID uuid.UUID) (bool, error)
}

type CommandUsecase struct {
	create *Usecase
	inbox  inboxRepository
}

func NewCommand(create *Usecase, inbox inboxRepository) *CommandUsecase {
	return &CommandUsecase{create: create, inbox: inbox}
}

func (uc *CommandUsecase) Execute(ctx context.Context, commandID uuid.UUID, in CreateTripInput) (bool, error) {
	trip, err := newTrip(in)
	if err != nil {
		return false, err
	}

	var inserted bool
	err = uc.create.txManager.Do(ctx, func(txCtx context.Context) error {
		var err error
		inserted, err = uc.inbox.InsertProcessedCommand(txCtx, commandID, trip.ID)
		if err != nil || !inserted {
			return err
		}
		return uc.create.saveTrip(txCtx, trip)
	})
	if err != nil {
		return false, err
	}
	if inserted {
		uc.create.recordCreation(ctx, trip)
	}
	return !inserted, nil
}

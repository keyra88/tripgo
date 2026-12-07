package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/keyra88/tripgo/internal/model"
)

type completedPublisher interface {
	PublishCompleted(ctx context.Context, trip *model.Trip)
}

type PublishingUsecase struct {
	finish    func(context.Context, uuid.UUID) (*model.Trip, error)
	publisher completedPublisher
}

func WithPublisher(
	finish func(context.Context, uuid.UUID) (*model.Trip, error),
	publisher completedPublisher,
) *PublishingUsecase {
	return &PublishingUsecase{finish: finish, publisher: publisher}
}

func (uc *PublishingUsecase) Execute(ctx context.Context, id uuid.UUID) (*model.Trip, error) {
	trip, err := uc.finish(ctx, id)
	if err != nil {
		return nil, err
	}
	uc.publisher.PublishCompleted(context.WithoutCancel(ctx), trip)
	return trip, nil
}

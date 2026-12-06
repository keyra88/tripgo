package tripcommands

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"

	domain "github.com/keyra88/tripgo/internal/domain/trip"
	"github.com/keyra88/tripgo/internal/infra/kafka"
	"github.com/keyra88/tripgo/internal/usecase/trip/create"
)

const (
	resultOK        = "ok"
	resultDuplicate = "duplicate"
	resultDLQ       = "dlq"
	invalidCommand  = "invalid_command"
)

type Handler struct {
	execute  func(context.Context, uuid.UUID, create.CreateTripInput) (bool, error)
	publish  func(context.Context, *kgo.Record) error
	dlqTopic string
	consumed metric.Int64Counter
	logger   *slog.Logger
}

func New(
	execute func(context.Context, uuid.UUID, create.CreateTripInput) (bool, error),
	publish func(context.Context, *kgo.Record) error,
	dlqTopic string,
	consumed metric.Int64Counter,
	logger *slog.Logger,
) *Handler {
	return &Handler{execute: execute, publish: publish, dlqTopic: dlqTopic, consumed: consumed, logger: logger}
}

func (h *Handler) Handle(ctx context.Context, record *kgo.Record) error {
	ctx, span := kafka.ConsumeSpan(ctx, record)
	defer span.End()

	result, reason, err := h.process(ctx, record)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, reason)
		if err := h.deadLetter(ctx, record, reason, err); err != nil {
			span.RecordError(err)
			return err
		}
		result = resultDLQ
	}
	h.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	span.SetAttributes(attribute.String("result", result))
	return nil
}

func (h *Handler) process(ctx context.Context, record *kgo.Record) (result, reason string, err error) {
	commandID, input, err := parse(record)
	if err != nil {
		return "", invalidCommand, err
	}
	duplicate, err := h.execute(ctx, commandID, input)
	if err != nil {
		var validation *domain.ValidationError
		switch {
		case errors.As(err, &validation):
			return "", invalidCommand, err
		case errors.Is(err, domain.ErrDriverBusy):
			return "", "driver_busy", err
		default:
			return "", "processing_error", err
		}
	}
	if duplicate {
		return resultDuplicate, "", nil
	}
	return resultOK, "", nil
}

func (h *Handler) deadLetter(ctx context.Context, record *kgo.Record, reason string, cause error) error {
	headers := append(slices.Clone(record.Headers),
		kgo.RecordHeader{Key: "dlq.reason", Value: []byte(reason)},
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.original_topic", Value: []byte(record.Topic)},
		kgo.RecordHeader{Key: "dlq.original_partition", Value: []byte(strconv.Itoa(int(record.Partition)))},
		kgo.RecordHeader{Key: "dlq.original_offset", Value: []byte(strconv.FormatInt(record.Offset, 10))},
		kgo.RecordHeader{Key: "dlq.occurred_at", Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
	)
	err := h.publish(ctx, &kgo.Record{Topic: h.dlqTopic, Key: record.Key, Value: record.Value, Headers: headers})
	log := h.logger.With(slog.String("topic", record.Topic), slog.String("dlq_topic", h.dlqTopic),
		slog.Int("partition", int(record.Partition)), slog.Int64("offset", record.Offset), slog.String("reason", reason))
	if err != nil {
		log.ErrorContext(ctx, "publish trip command to DLQ failed", slog.Any("error", err))
		return fmt.Errorf("publish trip command to DLQ: %w", err)
	}
	log.ErrorContext(ctx, "trip command sent to DLQ")
	return nil
}

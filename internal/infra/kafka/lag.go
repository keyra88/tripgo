package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"go.opentelemetry.io/otel/metric"
)

func RegisterLag(meter metric.Meter, admin *kadm.Client, topic, group string, timeout time.Duration) (metric.Registration, error) {
	return registerLag(meter, func(ctx context.Context) (int64, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return groupLag(ctx, admin, topic, group)
	})
}

func registerLag(meter metric.Meter, measure func(context.Context) (int64, error)) (metric.Registration, error) {
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		return nil, err
	}
	return meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		lag, err := measure(ctx)
		if err == nil {
			observer.ObserveInt64(gauge, lag)
		}
		return nil
	}, gauge)
}

func groupLag(ctx context.Context, admin *kadm.Client, topic, group string) (int64, error) {
	commits, err := admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return 0, fmt.Errorf("fetch group offsets: %w", err)
	}
	starts, err := admin.ListStartOffsets(ctx, topic)
	if err != nil {
		return 0, fmt.Errorf("list earliest offsets: %w", err)
	}
	ends, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		return 0, fmt.Errorf("list latest offsets: %w", err)
	}
	var lag int64
	for partition, end := range ends[topic] {
		start, ok := starts.Lookup(topic, partition)
		if !ok {
			return 0, fmt.Errorf("missing earliest offset for partition %d", partition)
		}
		if err := errors.Join(start.Err, end.Err); err != nil {
			return 0, err
		}
		at := start.Offset
		if commit, ok := commits.Lookup(topic, partition); ok {
			if commit.Err != nil {
				return 0, commit.Err
			}
			at = max(at, commit.At)
		}
		lag += max(0, end.Offset-at)
	}
	return lag, nil
}

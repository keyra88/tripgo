package kafka

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Consumer struct {
	client  *kgo.Client
	handle  func(context.Context, *kgo.Record) error
	logger  *slog.Logger
	workers int
	timeout time.Duration
}

func NewConsumer(client *kgo.Client, handle func(context.Context, *kgo.Record) error, workers int, timeout time.Duration, logger *slog.Logger) *Consumer {
	return &Consumer{client: client, handle: handle, workers: workers, timeout: timeout, logger: logger}
}

func (c *Consumer) Run(ctx context.Context) {
	c.logger.InfoContext(ctx, "trip command consumer started")
	defer c.logger.InfoContext(ctx, "trip command consumer stopped")

	var retries sync.WaitGroup
	defer retries.Wait()
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, c.workers)
		fetches.EachError(func(topic string, partition int32, err error) {
			if ctx.Err() == nil {
				c.logger.WarnContext(ctx, "fetch trip commands failed",
					slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
			}
		})
		failed := c.processFetches(ctx, fetches)
		c.client.AllowRebalance()

		if len(failed) > 0 {
			retries.Go(func() {
				select {
				case <-ctx.Done():
				case <-time.After(c.timeout):
				}
				c.client.ResumeFetchPartitions(failed)
			})
		}
	}
}

func (c *Consumer) processFetches(ctx context.Context, fetches kgo.Fetches) map[string][]int32 {
	partitions := make(map[int32][]*kgo.Record)
	fetches.EachRecord(func(record *kgo.Record) {
		partitions[record.Partition] = append(partitions[record.Partition], record)
	})

	var workers sync.WaitGroup
	rewinds := make(chan *kgo.Record, len(partitions))
	for _, records := range partitions {
		workers.Go(func() {
			if rewind := c.processPartition(ctx, records); rewind != nil {
				rewinds <- rewind
			}
		})
	}
	workers.Wait()
	close(rewinds)

	offsets := make(map[string]map[int32]kgo.EpochOffset)
	failed := make(map[string][]int32)
	for record := range rewinds {
		if offsets[record.Topic] == nil {
			offsets[record.Topic] = make(map[int32]kgo.EpochOffset)
		}
		offsets[record.Topic][record.Partition] = kgo.EpochOffset{Epoch: record.LeaderEpoch, Offset: record.Offset}
		failed[record.Topic] = append(failed[record.Topic], record.Partition)
	}
	if len(failed) > 0 {
		c.client.PauseFetchPartitions(failed)
		c.client.SetOffsets(offsets)
	}
	return failed
}

func (c *Consumer) processPartition(ctx context.Context, records []*kgo.Record) *kgo.Record {
	workCtx := context.WithoutCancel(ctx)
	processed := 0
	for _, record := range records {
		if ctx.Err() != nil || c.handle(workCtx, record) != nil {
			break
		}
		processed++
	}
	if processed > 0 {
		commitCtx, cancel := context.WithTimeout(workCtx, c.timeout)
		err := c.client.CommitRecords(commitCtx, records[processed-1])
		cancel()
		if err != nil {
			last := records[processed-1]
			c.logger.ErrorContext(workCtx, "commit trip command offset failed", slog.String("topic", last.Topic),
				slog.Int("partition", int(last.Partition)), slog.Int64("offset", last.Offset), slog.Any("error", err))
			return records[0]
		}
	}
	if processed < len(records) {
		return records[processed]
	}
	return nil
}

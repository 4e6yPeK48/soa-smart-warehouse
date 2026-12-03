package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/events"
)

type Handler func(context.Context, *kgo.Record) error

func NewSource(brokers []string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(events.Group),
		kgo.ConsumeTopics(events.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(12*time.Second),
		kgo.RebalanceTimeout(45*time.Second),
	)
}

// RunSession stops at the first uncertain result. Its caller closes the group
// client so a new session starts from the committed position.
func RunSession(ctx context.Context, source *kgo.Client, process Handler) error {
	for ctx.Err() == nil {
		fetches := source.PollRecords(ctx, 1)
		if ctx.Err() != nil {
			break
		}
		if errors := fetches.Errors(); len(errors) > 0 {
			return fmt.Errorf("fetch: %w", errors[0].Err)
		}
		records := fetches.Records()
		if len(records) == 0 {
			continue
		}
		record := records[0]
		attempt, cancel := context.WithTimeout(ctx, 15*time.Second)
		err := process(attempt, record)
		if err == nil {
			err = source.CommitRecords(attempt, record)
		}
		cancel()
		if err != nil {
			return fmt.Errorf("partition %d offset %d: %w", record.Partition, record.Offset, err)
		}
		source.AllowRebalance()
	}
	return ctx.Err()
}

func Run(ctx context.Context, brokers []string, process Handler) error {
	wait := 250 * time.Millisecond
	for ctx.Err() == nil {
		source, err := NewSource(brokers)
		if err != nil {
			return err
		}
		err = RunSession(ctx, source, func(ctx context.Context, record *kgo.Record) error {
			err := process(ctx, record)
			if err == nil {
				wait = 250 * time.Millisecond
			}
			return err
		})
		source.CloseAllowingRebalance()
		if ctx.Err() != nil {
			break
		}
		slog.Warn("consumer session will retry", "error", err, "backoff", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
			wait = min(2*time.Second, 2*wait)
		}
	}
	return ctx.Err()
}

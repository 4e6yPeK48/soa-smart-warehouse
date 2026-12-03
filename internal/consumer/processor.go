package consumer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/cqlstore"
	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/inventory"
)

type Store interface {
	inventory.Reader
	Journal(context.Context, string, string) (cqlstore.Journal, error)
	Prepare(context.Context, inventory.Plan) error
	Apply(context.Context, inventory.Plan) error
	Confirm(context.Context, string, string) error
	RecordResult(context.Context, events.Event, int32, int64, string) error
}

type Processor struct {
	store        Store
	decode       func(context.Context, []byte) (events.Event, map[string]any, error)
	publishDLQ   func(context.Context, *kgo.Record) error
	onWriteError func()
	Observe      func(string, string, time.Duration)
}

func New(store Store, schemas *events.Schemas, publishDLQ func(context.Context, *kgo.Record) error, onWriteError func()) *Processor {
	return &Processor{store: store, decode: schemas.Decode, publishDLQ: publishDLQ, onWriteError: onWriteError}
}

// Producer and validation use the same keyed partitioner.
var Partitioner = kgo.StickyKeyPartitioner(nil)

func PartitionForWarehouse(warehouseID string) int32 {
	record := &kgo.Record{Key: []byte(warehouseID)}
	return int32(Partitioner.ForTopic(events.Topic).Partition(record, events.Partitions))
}

func (p *Processor) Process(ctx context.Context, record *kgo.Record) (outcome string, err error) {
	started := time.Now()
	event, original, err := p.decode(ctx, record.Value)
	defer func() {
		if p.Observe != nil {
			p.Observe(event.Type, outcome, time.Since(started))
		}
		if err == nil {
			slog.Info("processed warehouse event", "warehouse_id", event.WarehouseID, "event_id", event.ID, "event_type", event.Type, "partition", record.Partition, "offset", record.Offset, "outcome", outcome)
		}
	}()
	if err != nil {
		var rejected *events.DecodeError
		if errors.As(err, &rejected) {
			return p.deadLetter(ctx, record, original, rejected.Code, err.Error())
		}
		return "", fmt.Errorf("decode event: %w", err)
	}
	if string(record.Key) != event.WarehouseID || record.Partition != PartitionForWarehouse(event.WarehouseID) {
		return p.deadLetter(ctx, record, original, "VALIDATION_ERROR", "record key and partition must match warehouse_id")
	}

	journal, err := p.store.Journal(ctx, event.WarehouseID, event.ID)
	if err != nil {
		return "", fmt.Errorf("read journal: %w", err)
	}
	if journal.Confirmed {
		return "duplicate", nil
	}

	plan := journal.Plan
	if plan == nil {
		next, err := inventory.PlanEvent(ctx, p.store, event, record.Partition, record.Offset)
		var rejected *inventory.Reject
		switch {
		case errors.Is(err, inventory.ErrStale):
			if err := p.store.RecordResult(ctx, event, record.Partition, record.Offset, "stale"); err != nil {
				return "", p.writeError("write stale result", err)
			}
			return "stale", nil
		case errors.As(err, &rejected):
			outcome, err := p.deadLetter(ctx, record, original, rejected.Code, err.Error())
			if err != nil {
				return "", err
			}
			if err := p.store.RecordResult(ctx, event, record.Partition, record.Offset, "rejected"); err != nil {
				return "", p.writeError("write rejected result", err)
			}
			return outcome, nil
		case err != nil:
			return "", fmt.Errorf("plan event: %w", err)
		}
		plan = &next
	}

	if err := p.store.Prepare(ctx, *plan); err != nil {
		return "", p.writeError("prepare mutation", err)
	}
	if err := p.store.Apply(ctx, *plan); err != nil {
		return "", p.writeError("apply batch", err)
	}
	if err := p.store.Confirm(ctx, event.WarehouseID, event.ID); err != nil {
		return "", p.writeError("confirm batch", err)
	}
	return "applied", nil
}

func (p *Processor) writeError(operation string, err error) error {
	if p.onWriteError != nil {
		p.onWriteError()
	}
	return fmt.Errorf("%s: %w", operation, err)
}

type recordMetadata struct {
	Topic     string    `json:"topic"`
	Partition int32     `json:"partition"`
	Offset    int64     `json:"offset"`
	Timestamp time.Time `json:"timestamp"`
}

type recordHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value_base64"`
}

type deadLetter struct {
	Original map[string]any `json:"original_event,omitempty"`
	Key      []byte         `json:"key_base64"`
	Value    []byte         `json:"value_base64"`
	Headers  []recordHeader `json:"headers"`
	Code     string         `json:"error_code"`
	Reason   string         `json:"error_reason"`
	FailedAt time.Time      `json:"failed_at"`
	Metadata recordMetadata `json:"kafka_metadata"`
}

const (
	deadLetterMaxBytes = 900 << 10
	// Each part leaves room for Base64 expansion and chunk metadata.
	deadLetterChunkBytes = 512 << 10
)

type deadLetterChunk struct {
	Format string `json:"format"`
	Index  int    `json:"chunk_index"`
	Count  int    `json:"chunk_count"`
	Digest string `json:"sha256"`
	Data   []byte `json:"chunk_base64"`
}

func (p *Processor) deadLetter(ctx context.Context, record *kgo.Record, original map[string]any, code, reason string) (string, error) {
	headers := make([]recordHeader, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, recordHeader{Key: header.Key, Value: header.Value})
	}
	letter := deadLetter{
		Original: original, Key: record.Key, Value: record.Value, Headers: headers,
		Code: code, Reason: reason, FailedAt: time.Now().UTC(),
		Metadata: recordMetadata{Topic: record.Topic, Partition: record.Partition, Offset: record.Offset, Timestamp: record.Timestamp},
	}
	value, err := json.Marshal(letter)
	// The decoded copy can grow substantially for compact Avro arrays.
	// Keep the full raw frame when the copy would exhaust the producer batch.
	if err == nil && len(value) > deadLetterMaxBytes && letter.Original != nil {
		letter.Original = nil
		value, err = json.Marshal(letter)
	}
	if err != nil {
		return "", fmt.Errorf("encode dead letter: %w", err)
	}
	key := fmt.Appendf(nil, "%s:%d:%d", record.Topic, record.Partition, record.Offset)
	if err := p.publishDeadLetter(ctx, key, value); err != nil {
		return "", fmt.Errorf("publish dead letter: %w", err)
	}
	return "dlq", nil
}

func (p *Processor) publishDeadLetter(ctx context.Context, key, value []byte) error {
	if len(value) <= deadLetterMaxBytes {
		return p.publishDLQ(ctx, &kgo.Record{Topic: events.DLQTopic, Key: key, Value: value})
	}

	part := deadLetterChunk{
		Format: "chunked-json",
		Count:  (len(value)-1)/deadLetterChunkBytes + 1,
		Digest: fmt.Sprintf("%x", sha256.Sum256(value)),
	}
	for data := range slices.Chunk(value, deadLetterChunkBytes) {
		part.Data = data
		payload, err := json.Marshal(part)
		if err != nil {
			return err
		}
		if err := p.publishDLQ(ctx, &kgo.Record{Topic: events.DLQTopic, Key: key, Value: payload}); err != nil {
			return fmt.Errorf("chunk %d of %d: %w", part.Index+1, part.Count, err)
		}
		part.Index++
	}
	return nil
}

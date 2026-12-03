package consumer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/cqlstore"
	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/inventory"
)

type retryStore struct {
	inventory.Reader
	journal cqlstore.Journal
	calls   []string
	fail    bool
}

func (s *retryStore) Journal(context.Context, string, string) (cqlstore.Journal, error) {
	return s.journal, nil
}

func (s *retryStore) Prepare(_ context.Context, plan inventory.Plan) error {
	s.calls = append(s.calls, "prepare")
	if !reflect.DeepEqual(&plan, s.journal.Plan) {
		return errors.New("prepared mutation changed")
	}
	return nil
}

func (s *retryStore) Apply(_ context.Context, plan inventory.Plan) error {
	s.calls = append(s.calls, "apply")
	if !reflect.DeepEqual(&plan, s.journal.Plan) {
		return errors.New("applied mutation changed")
	}
	if s.fail {
		s.fail = false
		return context.DeadlineExceeded
	}
	return nil
}

func (s *retryStore) Confirm(context.Context, string, string) error {
	s.calls = append(s.calls, "confirm")
	s.journal.Confirmed = true
	return nil
}

func (s *retryStore) RecordResult(context.Context, events.Event, int32, int64, string) error {
	return errors.New("unexpected terminal result")
}

func TestPendingPlanIsRetriedBeforeConfirmation(t *testing.T) {
	event := events.Event{ID: "01180232-9229-47ea-be22-c5e8a70f3619", WarehouseID: "WH-A", Type: events.ProductReceived, OccurredAt: time.Unix(12345, 0), Quantity: 50}
	record := &kgo.Record{Topic: events.Topic, Key: []byte(event.WarehouseID), Partition: PartitionForWarehouse(event.WarehouseID), Offset: 9}
	plan := inventory.Plan{Event: event, Partition: record.Partition, Offset: record.Offset,
		Stocks: []inventory.StockChange{{Key: inventory.Key{ProductID: "SKU", ZoneID: "A"}, Stock: inventory.Stock{Available: 50}}}}
	store := &retryStore{journal: cqlstore.Journal{Plan: &plan, Result: "applied"}, fail: true}
	errorsSeen := 0
	processor := &Processor{store: store, decode: func(context.Context, []byte) (events.Event, map[string]any, error) {
		return event, nil, nil
	}, onWriteError: func() { errorsSeen++ }}
	if _, err := processor.Process(t.Context(), record); !errors.Is(err, context.DeadlineExceeded) || store.journal.Confirmed {
		t.Fatalf("ambiguous batch: err=%v confirmed=%v", err, store.journal.Confirmed)
	}
	for _, want := range []string{"applied", "duplicate"} {
		if got, err := processor.Process(t.Context(), record); err != nil || got != want {
			t.Fatalf("processing: got %q, err=%v, want %q", got, err, want)
		}
	}
	wantCalls := []string{"prepare", "apply", "prepare", "apply", "confirm"}
	if errorsSeen != 1 || !reflect.DeepEqual(store.calls, wantCalls) {
		t.Fatalf("calls=%v errors=%d", store.calls, errorsSeen)
	}
}

func TestDLQPreservesOriginalBytesAndWaitsForPublish(t *testing.T) {
	input := &kgo.Record{Topic: events.Topic, Partition: 2, Offset: 10, Key: []byte("WH-A"), Value: []byte{0, 1, 23}}
	publishErr := errors.New("DLQ broker unavailable")
	processor := &Processor{decode: func(context.Context, []byte) (events.Event, map[string]any, error) {
		return events.Event{}, nil, &events.DecodeError{Code: "DECODE_ERROR", Err: errors.New("incomplete frame")}
	}}
	processor.publishDLQ = func(_ context.Context, record *kgo.Record) error {
		var letter deadLetter
		if err := json.Unmarshal(record.Value, &letter); err != nil {
			t.Fatal(err)
		}
		if record.Topic != events.DLQTopic || string(record.Key) != "warehouse-events:2:10" ||
			!reflect.DeepEqual(letter.Value, input.Value) || letter.Code != "DECODE_ERROR" || letter.Metadata.Offset != 10 {
			t.Fatalf("unexpected DLQ %s %s", record.Key, record.Value)
		}
		return publishErr
	}
	if _, err := processor.Process(t.Context(), input); !errors.Is(err, publishErr) {
		t.Fatalf("error = %v, want %v", err, publishErr)
	}
}

func TestDLQRetainsRawFrameWhenDecodedCopyExceedsBrokerLimit(t *testing.T) {
	positions := make([]any, 30_000)
	for i := range positions {
		positions[i] = map[string]any{"product_id": "", "zone_id": "", "quantity": 0}
	}
	record := &kgo.Record{Topic: events.Topic, Value: make([]byte, 90_000)}
	processor := &Processor{publishDLQ: func(_ context.Context, dlq *kgo.Record) error {
		if len(dlq.Value) > 900<<10 {
			return errors.New("DLQ record too large")
		}
		var payload deadLetter
		if err := json.Unmarshal(dlq.Value, &payload); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(record.Value, payload.Value) {
			t.Fatal("DLQ lost original bytes")
		}
		return nil
	}}
	if outcome, err := processor.deadLetter(t.Context(), record, map[string]any{"positions": positions}, "INVALID_ENVELOPE", "invalid position"); err != nil || outcome != "dlq" {
		t.Fatalf("outcome=%q, error=%v", outcome, err)
	}
}

type rejectionStore struct {
	retryStore
	available int64
	recordErr error
}

func (s *rejectionStore) Stock(context.Context, string, inventory.Key) (inventory.Stock, error) {
	return inventory.Stock{Available: s.available}, nil
}

func (s *rejectionStore) Totals(context.Context, string, string) (inventory.Totals, error) {
	return inventory.Totals{Available: s.available}, nil
}

func (s *rejectionStore) RecordResult(_ context.Context, _ events.Event, _ int32, _ int64, result string) error {
	s.calls = append(s.calls, "journal "+result)
	if s.recordErr != nil {
		return s.recordErr
	}
	s.journal = cqlstore.Journal{Confirmed: true, Result: result}
	return nil
}

func TestRejectedEventRequiresDLQAckAndJournalBeforeReplayCanSkip(t *testing.T) {
	event := events.Event{ID: "01180232-9229-47ea-be22-c5e8a70f3619", WarehouseID: "WH-A", Type: events.ProductShipped,
		OccurredAt: time.Unix(12345, 0), ProductID: "SKU", ZoneID: "A", Quantity: 5}
	record := &kgo.Record{Topic: events.Topic, Key: []byte(event.WarehouseID), Partition: PartitionForWarehouse(event.WarehouseID), Offset: 9}
	store := new(rejectionStore)
	dlqErr := errors.New("DLQ broker unavailable")
	journalErr := errors.New("Cassandra unavailable")
	publishErr := dlqErr
	processor := &Processor{
		store: store,
		decode: func(context.Context, []byte) (events.Event, map[string]any, error) {
			return event, nil, nil
		},
		publishDLQ: func(context.Context, *kgo.Record) error {
			store.calls = append(store.calls, "publish")
			return publishErr
		},
	}
	if _, err := processor.Process(t.Context(), record); !errors.Is(err, dlqErr) || store.journal.Confirmed {
		t.Fatalf("DLQ failure: err=%v journal=%+v", err, store.journal)
	}
	if !reflect.DeepEqual(store.calls, []string{"publish"}) {
		t.Fatalf("before DLQ ACK: calls=%v", store.calls)
	}

	publishErr = nil
	store.recordErr = journalErr
	if _, err := processor.Process(t.Context(), record); !errors.Is(err, journalErr) || store.journal.Confirmed {
		t.Fatalf("journal failure: err=%v journal=%+v", err, store.journal)
	}
	store.recordErr = nil
	if outcome, err := processor.Process(t.Context(), record); outcome != "dlq" || err != nil {
		t.Fatalf("rejection: outcome=%q err=%v", outcome, err)
	}
	if !store.journal.Confirmed || store.journal.Result != "rejected" || store.journal.Plan != nil {
		t.Fatalf("unexpected journal: %+v", store.journal)
	}

	store.available = 10
	record.Offset++
	if outcome, err := processor.Process(t.Context(), record); outcome != "duplicate" || err != nil {
		t.Fatalf("replay now has sufficient stock: outcome=%q err=%v", outcome, err)
	}
	want := []string{"publish", "publish", "journal rejected", "publish", "journal rejected"}
	if !reflect.DeepEqual(store.calls, want) {
		t.Fatalf("calls=%v, want %v", store.calls, want)
	}
}

func TestDLQSendsBoundedChunksAndKeepsFullEnvelope(t *testing.T) {
	record := &kgo.Record{Topic: events.Topic, Partition: 2, Offset: 10, Key: []byte("WH-A"),
		Value: bytes.Repeat([]byte{0xff, 0x10, 0x00}, 350_000)}
	record.Headers = []kgo.RecordHeader{{Key: "binary", Value: []byte{0x00, 0xfe, 0x01}}}
	var chunks [][]byte
	var digest string
	var total int
	processor := &Processor{publishDLQ: func(_ context.Context, dlq *kgo.Record) error {
		if len(dlq.Value) > 900<<10 {
			return errors.New("DLQ record too large")
		}
		if dlq.Topic != events.DLQTopic || string(dlq.Key) != "warehouse-events:2:10" {
			t.Fatalf("unexpected routing %s %s", dlq.Topic, dlq.Key)
		}
		var part struct {
			Format string `json:"format"`
			Index  int    `json:"chunk_index"`
			Count  int    `json:"chunk_count"`
			Digest string `json:"sha256"`
			Data   []byte `json:"chunk_base64"`
		}
		if err := json.Unmarshal(dlq.Value, &part); err != nil {
			t.Fatal(err)
		}
		if part.Format != "chunked-json" || part.Index != len(chunks) || part.Count <= 1 {
			t.Fatalf("unexpected chunk format=%q index=%d count=%d", part.Format, part.Index, part.Count)
		}
		if len(chunks) == 0 {
			digest, total = part.Digest, part.Count
		}
		if part.Digest != digest || part.Count != total {
			t.Fatal("chunks diverged in envelope metadata")
		}
		chunks = append(chunks, part.Data)
		return nil
	}}
	if outcome, err := processor.deadLetter(t.Context(), record, nil, "INVALID_AVRO", "wrong magic byte"); outcome != "dlq" || err != nil {
		t.Fatalf("large dead letter: outcome=%q err=%v", outcome, err)
	}

	envelope := bytes.Join(chunks, nil)
	if len(chunks) != total || fmt.Sprintf("%x", sha256.Sum256(envelope)) != digest {
		t.Fatalf("received %d of %d chunks, checksum %q", len(chunks), total, digest)
	}
	var letter deadLetter
	if err := json.Unmarshal(envelope, &letter); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(letter.Value, record.Value) || !bytes.Equal(letter.Key, record.Key) ||
		len(letter.Headers) != 1 || letter.Headers[0].Key != "binary" ||
		!bytes.Equal(letter.Headers[0].Value, record.Headers[0].Value) ||
		letter.Code != "INVALID_AVRO" || letter.Reason != "wrong magic byte" || letter.Metadata.Offset != record.Offset {
		t.Fatal("chunked DLQ changed the original Kafka record or error information")
	}

	failedChunk := errors.New("second chunk was not acknowledged")
	attempts := 0
	processor.publishDLQ = func(context.Context, *kgo.Record) error {
		attempts++
		if attempts == 2 {
			return failedChunk
		}
		return nil
	}
	if outcome, err := processor.deadLetter(t.Context(), record, nil, "INVALID_AVRO", "wrong magic byte"); !errors.Is(err, failedChunk) || outcome != "" || attempts != 2 {
		t.Fatalf("failed chunk: outcome=%q err=%v attempts=%d", outcome, err, attempts)
	}
}

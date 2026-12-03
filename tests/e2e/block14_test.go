//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/events"
)

func TestBlock14(t *testing.T) {
	runCase(t, "B01-B03", "Приёмка товара проходит через WMS, Kafka и Consumer в Cassandra", func(s *scenario) {
		ack := s.send(events.ProductReceived, map[string]any{
			"schema_version": 1, "product_id": product, "zone_id": zoneA, "quantity": 100,
		})
		check(s.t, "schema version", ack.SchemaVersion, 1)
		s.expectApplied(ack)
		s.expectStock(zoneA, balance{Available: 100}, 0)
		s.expectTotals(balance{Available: 100})
	})

	runCase(t, "B03-01", "Приёмка, резерв, перемещение, отгрузка, заказ, снятие резерва и пересчёт", func(s *scenario) {
		s.expectApplied(s.receive(100))
		s.expectStock(zoneA, balance{Available: 100}, 0)
		s.expectTotals(balance{Available: 100})

		s.expectApplied(s.adjust(events.ProductReserved, 30))
		s.expectStock(zoneA, balance{Available: 70, Reserved: 30}, 0)
		s.expectTotals(balance{Available: 70, Reserved: 30})

		s.expectApplied(s.send(events.ProductMoved, map[string]any{
			"product_id": product, "from_zone_id": zoneA, "to_zone_id": zoneB, "quantity": 20,
		}))
		s.expectStock(zoneA, balance{Available: 50, Reserved: 30}, 0)
		s.expectStock(zoneB, balance{Available: 20}, 0)
		s.expectTotals(balance{Available: 70, Reserved: 30})

		s.expectApplied(s.adjust(events.ProductShipped, 10))
		s.expectStock(zoneA, balance{Available: 40, Reserved: 30}, 0)
		s.expectStock(zoneB, balance{Available: 20}, 0)
		s.expectTotals(balance{Available: 60, Reserved: 30})

		s.expectApplied(s.createOrder(15))
		s.expectStock(zoneA, balance{Available: 25, Reserved: 45}, 15)
		s.expectOrder("CREATED")
		s.expectTotals(balance{Available: 45, Reserved: 45})

		s.expectApplied(s.completeOrder())
		s.expectStock(zoneA, balance{Available: 25, Reserved: 30}, 0)
		s.expectOrder("COMPLETED")
		s.expectTotals(balance{Available: 45, Reserved: 30})

		s.expectApplied(s.adjust(events.ProductReleased, 5))
		s.expectStock(zoneA, balance{Available: 30, Reserved: 25}, 0)
		s.expectTotals(balance{Available: 50, Reserved: 25})

		s.expectApplied(s.send(events.InventoryCounted, map[string]any{
			"product_id": product, "zone_id": zoneA, "counted_quantity": 42,
		}))
		s.expectStock(zoneA, balance{Available: 42, Reserved: 25}, 0)
		s.expectStock(zoneB, balance{Available: 20}, 0)
		s.expectTotals(balance{Available: 62, Reserved: 25})
	})

	runCase(t, "B03-02", "Повторное создание заказа с новым event_id сохраняет один резерв", func(s *scenario) {
		s.expectApplied(s.receive(100))
		first := s.createOrder(15)
		s.expectApplied(first)
		s.expectStock(zoneA, balance{Available: 85, Reserved: 15}, 15)

		readDLQ := s.startDLQReader()
		duplicate := s.createOrder(15)
		if duplicate.ID == first.ID || duplicate.Partition != first.Partition || duplicate.Offset <= first.Offset {
			s.t.Fatalf("duplicate order did not arrive as a distinct Kafka record: first=%+v duplicate=%+v", first, duplicate)
		}
		s.waitCommitted(duplicate)
		s.expectDLQ(readDLQ, duplicate, "ORDER_ALREADY_EXISTS")
		s.expectStock(zoneA, balance{Available: 85, Reserved: 15}, 15)
		s.expectOrder("CREATED")

		s.expectApplied(s.completeOrder())
		s.expectStock(zoneA, balance{Available: 85}, 0)
		s.expectTotals(balance{Available: 85})
		s.expectOrder("COMPLETED")
	})
}

func (s *scenario) receive(quantity int64) receipt {
	s.t.Helper()
	return s.adjust(events.ProductReceived, quantity)
}

func (s *scenario) adjust(eventType string, quantity int64) receipt {
	s.t.Helper()
	return s.send(eventType, map[string]any{"product_id": product, "zone_id": zoneA, "quantity": quantity})
}

func (s *scenario) createOrder(quantity int64) receipt {
	s.t.Helper()
	return s.send(events.OrderCreated, map[string]any{
		"order_id": order, "positions": []events.Position{{ProductID: product, ZoneID: zoneA, Quantity: quantity}},
	})
}

func (s *scenario) completeOrder() receipt {
	s.t.Helper()
	return s.send(events.OrderCompleted, map[string]any{"order_id": order})
}

func (s *scenario) startDLQReader() *kgo.Client {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	end, err := s.kafka.ListEndOffsets(ctx, events.DLQTopic)
	s.must(err)
	starts := make(map[int32]kgo.Offset)
	for partition, offset := range end[events.DLQTopic] {
		s.must(offset.Err)
		starts[partition] = kgo.NewOffset().At(offset.Offset)
	}
	if len(starts) == 0 {
		s.t.Fatalf("no partitions for %s", events.DLQTopic)
	}
	return s.kafkaClient(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{events.DLQTopic: starts}))
}

type dlqHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value_base64"`
}

type dlqMessage struct {
	OriginalEvent map[string]any `json:"original_event"`
	Key           []byte         `json:"key_base64"`
	Value         []byte         `json:"value_base64"`
	Headers       []dlqHeader    `json:"headers"`
	FailedAt      time.Time      `json:"failed_at"`
	Code          string         `json:"error_code"`
	Reason        string         `json:"error_reason"`
	Kafka         struct {
		Topic     string    `json:"topic"`
		Partition int32     `json:"partition"`
		Offset    int64     `json:"offset"`
		Timestamp time.Time `json:"timestamp"`
	} `json:"kafka_metadata"`
}

func (s *scenario) expectDLQ(reader *kgo.Client, ack receipt, code string) dlqMessage {
	s.t.Helper()
	key := fmt.Sprintf("%s:%d:%d", events.Topic, ack.Partition, ack.Offset)
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		s.must(fetches.Err())
		records := fetches.RecordIter()
		for !records.Done() {
			record := records.Next()
			if string(record.Key) != key {
				continue
			}
			var got dlqMessage
			s.must(json.Unmarshal(record.Value, &got))
			s.attach("Kafka DLQ "+code, json.RawMessage(record.Value))
			check(s.t, "DLQ error code", got.Code, code)
			check(s.t, "DLQ source topic", got.Kafka.Topic, events.Topic)
			check(s.t, "DLQ source partition", got.Kafka.Partition, ack.Partition)
			check(s.t, "DLQ source offset", got.Kafka.Offset, ack.Offset)
			if ack.ID != "" {
				originalID, _ := got.OriginalEvent["event_id"].(string)
				check(s.t, "DLQ original event ID", originalID, ack.ID)
			}
			if got.Reason == "" {
				s.t.Fatal("DLQ error reason is empty")
			}
			return got
		}
	}
	s.t.Fatalf("DLQ record %q not found (%v)", key, ctx.Err())
	return dlqMessage{}
}

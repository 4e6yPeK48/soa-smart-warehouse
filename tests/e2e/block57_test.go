//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2"
	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/consumer"
	"soa-smart-warehouse/internal/cqlstore"
	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/inventory"
)

const secondProduct = "P-2"

func TestBlock57(t *testing.T) {
	runCase(t, "B05-01", "Три проекции согласованы после приёмки, перемещения и заказа из двух SKU", testConfirmedProjections)
	runCase(t, "B05-02", "Ошибка по второй позиции заказа сохраняет остатки обоих SKU", testInvalidOrderAtomicity)
	runCase(t, "B05-03", "Повтор после частичной записи восстанавливает проекции и сохраняет более новую запись", testPartialBatchRecovery)
	runCase(t, "B06-01", "События с одинаковым временем применяются по Kafka offset", testEqualTimestamp)
	runCase(t, "B06-02", "Поздняя доставка старого события не возвращает отгруженный остаток", testOlderReceipt)
	runCase(t, "B06-03", "Один SKU в одной зоне учитывается независимо по складам", testWarehouseIsolation)
	runCase(t, "B06-04", "Устаревшая позиция блокирует заказ целиком", testStaleOrder)
	runCase(t, "B07-01", "Битый Avro и отрицательное количество попадают в DLQ, следующие события обрабатываются", testDeadLetters)
	runCase(t, "B07-02", "Сбой публикации DLQ оставляет offset до успешного повтора", testDLQWriteFailure)
	runCase(t, "B07-03", "Повтор отклонённой отгрузки сохраняет остаток после поздней приёмки", testRejectedReplay)
	runCase(t, "B07-04", "Большое сообщение сохраняется частями в DLQ, следующая запись применяется", testLargeDeadLetter)
}

func testConfirmedProjections(s *scenario) {
	s.expectApplied(s.receive(100))
	s.expectStock(zoneA, balance{Available: 100}, 0)
	s.expectTotals(balance{Available: 100})

	s.expectApplied(s.receiveSKU(secondProduct, zoneA, 70))
	s.expectStockFor(s.warehouse, secondProduct, zoneA, balance{Available: 70}, 0)
	s.expectTotalsFor(s.warehouse, secondProduct, balance{Available: 70})

	s.expectApplied(s.send(events.ProductMoved, map[string]any{
		"product_id": product, "from_zone_id": zoneA, "to_zone_id": zoneB, "quantity": 25,
	}))
	s.expectStock(zoneA, balance{Available: 75}, 0)
	s.expectStock(zoneB, balance{Available: 25}, 0)
	s.expectTotals(balance{Available: 100})

	s.expectApplied(s.createOrderPositions(
		events.Position{ProductID: product, ZoneID: zoneB, Quantity: 10},
		events.Position{ProductID: secondProduct, ZoneID: zoneA, Quantity: 20},
	))
	s.expectStock(zoneA, balance{Available: 75}, 0)
	s.expectStock(zoneB, balance{Available: 15, Reserved: 10}, 10)
	s.expectStockFor(s.warehouse, secondProduct, zoneA, balance{Available: 50, Reserved: 20}, 20)
	s.expectTotals(balance{Available: 90, Reserved: 10})
	s.expectTotalsFor(s.warehouse, secondProduct, balance{Available: 50, Reserved: 20})
	s.expectOrder("CREATED")

	s.expectStockListing("Cassandra zones of SKU P-1",
		s.query(`SELECT zone_id, available_quantity, reserved_quantity FROM inventory_by_product WHERE warehouse_id = ? AND product_id = ?`, s.warehouse, product),
		map[string]balance{zoneA: {Available: 75}, zoneB: {Available: 15, Reserved: 10}})
	s.expectStockListing("Cassandra products in zone A",
		s.query(`SELECT product_id, available_quantity, reserved_quantity FROM inventory_by_zone WHERE warehouse_id = ? AND zone_id = ?`, s.warehouse, zoneA),
		map[string]balance{product: {Available: 75}, secondProduct: {Available: 50, Reserved: 20}})
}

func (s *scenario) expectStockListing(name string, query *gocql.Query, want map[string]balance) {
	s.t.Helper()
	got := make(map[string]balance)
	iter := query.IterContext(s.ctx)
	var key string
	var stock balance
	for iter.Scan(&key, &stock.Available, &stock.Reserved) {
		got[key] = stock
	}
	s.must(iter.Close())
	s.attach(name, got)
	if !maps.Equal(got, want) {
		s.t.Fatalf("%s: got %+v, want %+v", name, got, want)
	}
}

func testInvalidOrderAtomicity(s *scenario) {
	s.expectApplied(s.receive(100))
	s.expectApplied(s.receiveSKU(secondProduct, zoneA, 5))
	reader := s.startDLQReader()
	ack := s.createOrderPositions(
		events.Position{ProductID: product, ZoneID: zoneA, Quantity: 10},
		events.Position{ProductID: secondProduct, ZoneID: zoneA, Quantity: 6},
	)
	s.waitCommitted(ack)
	s.expectDLQ(reader, ack, "INSUFFICIENT_AVAILABLE")
	s.expectRejected(ack)
	s.expectNoOrder()
	s.expectStock(zoneA, balance{Available: 100}, 0)
	s.expectStockFor(s.warehouse, secondProduct, zoneA, balance{Available: 5}, 0)
	s.expectTotals(balance{Available: 100})
	s.expectTotalsFor(s.warehouse, secondProduct, balance{Available: 5})
}

var errPartialBatch = errors.New("test interruption after writing inventory_by_product_zone")

type partialBatchStore struct {
	*cqlstore.Store
	injected bool
}

func (s *partialBatchStore) Apply(ctx context.Context, plan inventory.Plan) error {
	if s.injected {
		return s.Store.Apply(ctx, plan)
	}
	if len(plan.Stocks) != 1 {
		return fmt.Errorf("partial write fixture requires one stock change, got %d", len(plan.Stocks))
	}
	change := plan.Stocks[0]
	// Use the original write timestamp so the repair races with no artificial overwrite.
	if err := s.Session.Query(`UPDATE inventory_by_product_zone USING TIMESTAMP ?
		SET available_quantity = ?, reserved_quantity = ?, reserved_for_orders = ?
		WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`,
		cqlstore.Timestamp(plan.Offset), change.Stock.Available, change.Stock.Reserved, change.Stock.ReservedForOrders,
		plan.Event.WarehouseID, change.Key.ProductID, change.Key.ZoneID).
		Consistency(gocql.Quorum).ExecContext(ctx); err != nil {
		return err
	}
	s.injected = true
	return errPartialBatch
}

func testPartialBatchRecovery(s *scenario) {
	ack := s.stopConsumerAndPublish()
	store := &partialBatchStore{Store: s.store}
	processor := s.processor(store)
	failure := s.runUntilError(ack, func(ctx context.Context, record *kgo.Record) error {
		_, err := processor.Process(ctx, record)
		return err
	})
	if !errors.Is(failure, errPartialBatch) {
		s.t.Fatalf("expected injected partial batch, got %v", failure)
	}
	before := s.observeRecovery(s.ctx, ack)
	s.attach("Only canonical Cassandra projection was written", before)
	s.expectUncommitted(ack, before, false)
	s.expectWriteTime(ack)

	var available int64
	err := s.query(`SELECT available_quantity FROM inventory_by_product WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`, s.warehouse, product, zoneA).
		ScanContext(s.ctx, &available)
	s.expectMissing("inventory_by_product before repair", err)
	err = s.query(`SELECT available_quantity FROM inventory_by_zone WHERE warehouse_id = ? AND zone_id = ? AND product_id = ?`, s.warehouse, zoneA, product).
		ScanContext(s.ctx, &available)
	s.expectMissing("inventory_by_zone before repair", err)

	after := s.replay(ack, processor)
	check(s.t, "original immutable plan survived repair", after.Event.Plan, before.Event.Plan)
	s.expectStock(zoneA, balance{Available: 50}, 0)
	s.expectTotals(balance{Available: 50})

	var oldPlan inventory.Plan
	s.must(json.Unmarshal([]byte(before.Event.Plan), &oldPlan))
	check(s.t, "stored plan offset", oldPlan.Offset, ack.Offset)
	s.must(s.compose("start", "consumer"))
	newer := s.adjust(events.ProductShipped, 20)
	s.expectApplied(newer)
	check(s.t, "newer write partition", newer.Partition, ack.Partition)
	check(s.t, "newer write offset", newer.Offset, ack.Offset+1)
	s.must(s.store.Apply(s.ctx, oldPlan))
	s.attach("Original batch resubmitted after newer write", map[string]any{"old_offset": ack.Offset, "newer_offset": newer.Offset})
	s.expectWriteTime(newer)
	s.expectStock(zoneA, balance{Available: 30}, 0)
	s.expectTotals(balance{Available: 30})
	s.expectWatermark(s.warehouse, product, s.clock, newer.Offset)
}

func (s *scenario) expectWriteTime(ack receipt) {
	s.t.Helper()
	var got int64
	s.must(s.query(`SELECT writetime(available_quantity) FROM inventory_by_product_zone WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`, s.warehouse, product, zoneA).
		ScanContext(s.ctx, &got))
	s.attach("Cassandra write timestamp", map[string]any{"offset": ack.Offset, "writetime": got})
	check(s.t, "explicit write timestamp", got, cqlstore.Timestamp(ack.Offset))
}

func testEqualTimestamp(s *scenario) {
	at := s.clock.Add(time.Minute)
	first := s.send(events.ProductReceived, map[string]any{
		"occurred_at": at, "product_id": product, "zone_id": zoneA, "quantity": 50,
	})
	s.expectApplied(first)
	s.expectStock(zoneA, balance{Available: 50}, 0)
	second := s.send(events.ProductReceived, map[string]any{
		"occurred_at": at, "product_id": product, "zone_id": zoneA, "quantity": 20,
	})
	check(s.t, "equal-time partition", second.Partition, first.Partition)
	check(s.t, "equal-time offset", second.Offset, first.Offset+1)
	s.expectApplied(second)
	s.expectStock(zoneA, balance{Available: 70}, 0)
	s.expectTotals(balance{Available: 70})
	s.expectWatermark(s.warehouse, product, at, second.Offset)
}

func testOlderReceipt(s *scenario) {
	s.expectApplied(s.receive(100))
	receivedAt := s.clock
	shipped := s.adjust(events.ProductShipped, 20)
	s.expectApplied(shipped)
	shippedAt := s.clock
	older := s.send(events.ProductReceived, map[string]any{
		"occurred_at": receivedAt.Add(time.Millisecond), "product_id": product, "zone_id": zoneA, "quantity": 10,
	})
	check(s.t, "older timestamp arrived later in Kafka", older.Offset, shipped.Offset+1)
	s.expectStale(older)
	s.expectStock(zoneA, balance{Available: 80}, 0)
	s.expectTotals(balance{Available: 80})
	s.expectWatermark(s.warehouse, product, shippedAt, shipped.Offset)
}

func testWarehouseIsolation(s *scenario) {
	first := s.receive(57)
	s.expectApplied(first)
	firstAt := s.clock

	// Keep the SKU and zone identical, with an earlier event clock at the second warehouse.
	other := *s
	other.warehouse += "-B"
	other.clock = s.clock.Add(-time.Hour)
	second := other.receive(19)
	other.expectApplied(second)

	s.expectStock(zoneA, balance{Available: 57}, 0)
	s.expectTotals(balance{Available: 57})
	s.expectWatermark(s.warehouse, product, firstAt, first.Offset)
	other.expectStock(zoneA, balance{Available: 19}, 0)
	other.expectTotals(balance{Available: 19})
	other.expectWatermark(other.warehouse, product, other.clock, second.Offset)
}

func testStaleOrder(s *scenario) {
	first := s.receive(100)
	s.expectApplied(first)
	firstAt := s.clock
	second := s.receiveSKU(secondProduct, zoneA, 40)
	s.expectApplied(second)
	secondAt := s.clock
	ack := s.send(events.OrderCreated, map[string]any{
		"order_id": order, "occurred_at": firstAt.Add(time.Millisecond),
		"positions": []events.Position{
			{ProductID: product, ZoneID: zoneA, Quantity: 10},
			{ProductID: secondProduct, ZoneID: zoneA, Quantity: 20},
		},
	})
	s.expectStale(ack)
	s.expectNoOrder()
	s.expectStock(zoneA, balance{Available: 100}, 0)
	s.expectStockFor(s.warehouse, secondProduct, zoneA, balance{Available: 40}, 0)
	s.expectTotals(balance{Available: 100})
	s.expectTotalsFor(s.warehouse, secondProduct, balance{Available: 40})
	s.expectWatermark(s.warehouse, product, firstAt, first.Offset)
	s.expectWatermark(s.warehouse, secondProduct, secondAt, second.Offset)
}

func (s *scenario) receiveSKU(sku, zone string, quantity int64) receipt {
	s.t.Helper()
	return s.send(events.ProductReceived, map[string]any{"product_id": sku, "zone_id": zone, "quantity": quantity})
}

func (s *scenario) createOrderPositions(positions ...events.Position) receipt {
	s.t.Helper()
	return s.send(events.OrderCreated, map[string]any{"order_id": order, "positions": positions})
}

func (s *scenario) expectStale(ack receipt) {
	s.t.Helper()
	s.waitCommitted(ack)
	entry, err := s.readJournal(s.ctx, ack.ID)
	s.must(err)
	s.attach("Cassandra stale journal "+ack.ID, entry)
	check(s.t, "stale event confirmed", entry.Confirmed, true)
	check(s.t, "stale event result", entry.Result, "stale")
	check(s.t, "stale event plan", entry.Plan, "")
}

func (s *scenario) expectWatermark(warehouse, sku string, at time.Time, offset int64) {
	s.t.Helper()
	var gotAt time.Time
	var gotOffset int64
	s.must(s.query(`SELECT last_event_at, last_event_offset FROM inventory_by_product WHERE warehouse_id = ? AND product_id = ? LIMIT 1`, warehouse, sku).
		ScanContext(s.ctx, &gotAt, &gotOffset))
	s.attach("Cassandra product watermark "+sku, map[string]any{"warehouse_id": warehouse, "occurred_at": gotAt, "offset": gotOffset})
	check(s.t, "product watermark timestamp", gotAt.UnixMilli(), at.UnixMilli())
	check(s.t, "product watermark offset", gotOffset, offset)
}

func (s *scenario) expectNoOrder() {
	s.t.Helper()
	var status string
	err := s.query(`SELECT status FROM orders_by_id WHERE warehouse_id = ? AND order_id = ?`, s.warehouse, order).ScanContext(s.ctx, &status)
	s.expectMissing("orders_by_id "+order, err)
}

func (s *scenario) expectNoJournal(ack receipt) {
	s.t.Helper()
	_, err := s.readJournal(s.ctx, ack.ID)
	s.expectMissing("events_by_id "+ack.ID, err)
}

func (s *scenario) expectRejected(ack receipt) journal {
	s.t.Helper()
	entry, err := s.readJournal(s.ctx, ack.ID)
	s.must(err)
	s.attach("Cassandra rejected event "+ack.ID, entry)
	check(s.t, "rejected event confirmed", entry.Confirmed, true)
	check(s.t, "rejected event result", entry.Result, "rejected")
	check(s.t, "rejected event has no mutation plan", entry.Plan, "")
	check(s.t, "rejected event schema version", entry.SchemaVersion, ack.SchemaVersion)
	return entry
}

func (s *scenario) expectMissing(name string, err error) {
	s.t.Helper()
	missing := errors.Is(err, gocql.ErrNotFound)
	s.attach("Cassandra missing row", map[string]any{"row": name, "absent": missing, "result": fmt.Sprint(err)})
	check(s.t, name+" absent", missing, true)
}

func testDeadLetters(s *scenario) {
	reader := s.startDLQReader()
	producer := s.kafkaClient(kgo.RecordPartitioner(consumer.Partitioner))
	var invalid receipt
	for _, frame := range []struct {
		name  string
		code  string
		value []byte
	}{
		{"short header", "INVALID_AVRO", []byte{0, 1, 2}},
		{"schema ID outside Registry range", "INVALID_AVRO", []byte{0, 0x80, 0, 0, 0}},
		{"unknown schema ID", "UNSUPPORTED_SCHEMA", []byte{0, 0x7f, 0xff, 0xff, 0xff}},
	} {
		ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
		raw, err := producer.ProduceSync(ctx, &kgo.Record{
			Topic: events.Topic, Key: []byte(s.warehouse), Value: frame.value,
			Headers: []kgo.RecordHeader{{Key: "e2e-trace", Value: []byte(frame.name)}},
		}).First()
		cancel()
		s.must(err)
		invalid = receipt{Partition: raw.Partition, Offset: raw.Offset}
		s.waitCommitted(invalid)
		got := s.expectDLQ(reader, invalid, frame.code)
		check(s.t, frame.name+" has no decoded payload", got.OriginalEvent == nil, true)
		s.expectRawDeadLetter(got, s.sourceRecord(invalid))
	}

	first := s.receive(10)
	check(s.t, "valid event partition after invalid Avro", first.Partition, invalid.Partition)
	check(s.t, "valid event offset after invalid Avro", first.Offset, invalid.Offset+1)
	s.expectApplied(first)
	s.expectStock(zoneA, balance{Available: 10}, 0)

	reader = s.startDLQReader()
	negative := s.adjust(events.ProductShipped, -5)
	s.waitCommitted(negative)
	s.expectNegativeDeadLetter(reader, negative, -5)
	s.expectRejected(negative)
	s.expectStock(zoneA, balance{Available: 10}, 0)

	next := s.receive(15)
	check(s.t, "valid event partition after rejection", next.Partition, negative.Partition)
	check(s.t, "valid event offset after rejection", next.Offset, negative.Offset+1)
	s.expectApplied(next)
	s.expectStock(zoneA, balance{Available: 25}, 0)
	s.expectTotals(balance{Available: 25})
}

var errDLQPublisher = errors.New("test interruption of DLQ publisher")

func testDLQWriteFailure(s *scenario) {
	seed := s.receive(50)
	s.expectApplied(seed)
	s.stopConsumer()
	reader := s.startDLQReader()
	negative := s.adjust(events.ProductShipped, -5)
	check(s.t, "failed DLQ source partition", negative.Partition, seed.Partition)
	check(s.t, "failed DLQ source offset", negative.Offset, seed.Offset+1)

	schemas, err := events.Load(s.ctx, required(s.t, "E2E_REGISTRY"))
	s.must(err)
	published := 0
	var attempt *kgo.Record
	processor := consumer.New(s.store, schemas, func(_ context.Context, record *kgo.Record) error {
		published++
		attempt = record
		return errDLQPublisher
	}, func() {})
	failure := s.runUntilError(negative, func(ctx context.Context, record *kgo.Record) error {
		_, err := processor.Process(ctx, record)
		return err
	})
	if !errors.Is(failure, errDLQPublisher) {
		s.t.Fatalf("expected injected publisher error, got %v", failure)
	}
	check(s.t, "failed publisher calls", published, 1)
	check(s.t, "attempted DLQ topic", attempt.Topic, events.DLQTopic)
	var letter dlqMessage
	s.must(json.Unmarshal(attempt.Value, &letter))
	check(s.t, "attempted DLQ offset", letter.Kafka.Offset, negative.Offset)
	before, err := s.committed(s.ctx, negative.Partition)
	s.must(err)
	s.attach("Offset after failed DLQ publication", map[string]any{"error": failure.Error(), "committed_offset": before, "attempted_letter": letter})
	check(s.t, "group offset after failed DLQ", before, negative.Offset)
	s.expectNoJournal(negative)
	s.expectStock(zoneA, balance{Available: 50}, 0)

	s.must(s.compose("start", "consumer"))
	s.waitCommitted(negative)
	s.expectNegativeDeadLetter(reader, negative, -5)
	s.expectRejected(negative)
	s.expectStock(zoneA, balance{Available: 50}, 0)

	s.expectApplied(s.receive(8))
	s.expectStock(zoneA, balance{Available: 58}, 0)
	s.expectTotals(balance{Available: 58})
}

func testRejectedReplay(s *scenario) {
	shippedAt := s.clock.Add(time.Minute)
	shipment := map[string]any{"occurred_at": shippedAt, "product_id": product, "zone_id": zoneA, "quantity": 5}
	reader := s.startDLQReader()
	rejected := s.send(events.ProductShipped, shipment)
	s.waitCommitted(rejected)
	s.expectDLQ(reader, rejected, "INSUFFICIENT_AVAILABLE")
	firstResult := s.expectRejected(rejected)

	receivedAt := shippedAt.Add(-time.Millisecond)
	received := s.send(events.ProductReceived, map[string]any{
		"occurred_at": receivedAt, "product_id": product, "zone_id": zoneA, "quantity": 10,
	})
	s.expectApplied(received)
	s.expectStock(zoneA, balance{Available: 10}, 0)

	replay := s.sendWithID(rejected.ID, events.ProductShipped, shipment)
	s.waitCommitted(replay)
	check(s.t, "rejected replay journal", s.expectRejected(replay), firstResult)
	s.expectStock(zoneA, balance{Available: 10}, 0)
	s.expectTotals(balance{Available: 10})
	s.expectWatermark(s.warehouse, product, receivedAt, received.Offset)
}

func testLargeDeadLetter(s *scenario) {
	reader := s.startDLQReader()
	producer := s.kafkaClient(kgo.RecordPartitioner(consumer.Partitioner), kgo.ProducerBatchMaxBytes(2<<20),
		kgo.ProducerBatchCompression(kgo.GzipCompression()))
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	// Compression allows the source broker to accept the record under the input topic limit.
	frame := bytes.Repeat([]byte{0xff, 0x10, 0x00}, 350_000)
	raw, err := producer.ProduceSync(ctx, &kgo.Record{Topic: events.Topic, Key: []byte(s.warehouse), Value: frame,
		Headers: []kgo.RecordHeader{{Key: "e2e-trace", Value: []byte("compressed-large-frame")}}}).First()
	s.must(err)
	invalid := receipt{Partition: raw.Partition, Offset: raw.Offset}
	s.waitCommitted(invalid)

	letter := s.readChunkedDLQ(reader, invalid)
	check(s.t, "large DLQ error code", letter.Code, "INVALID_AVRO")
	check(s.t, "large DLQ source topic", letter.Kafka.Topic, events.Topic)
	check(s.t, "large DLQ source partition", letter.Kafka.Partition, invalid.Partition)
	check(s.t, "large DLQ source offset", letter.Kafka.Offset, invalid.Offset)
	s.expectRawDeadLetter(letter, s.sourceRecord(invalid))

	next := s.receive(6)
	check(s.t, "valid event partition after large Avro", next.Partition, invalid.Partition)
	check(s.t, "valid event offset after large Avro", next.Offset, invalid.Offset+1)
	s.expectApplied(next)
	s.expectStock(zoneA, balance{Available: 6}, 0)
}

func (s *scenario) readChunkedDLQ(reader *kgo.Client, ack receipt) dlqMessage {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	key := fmt.Sprintf("%s:%d:%d", events.Topic, ack.Partition, ack.Offset)

	var chunks [][]byte
	var sizes []int
	var digest string
	var total int
	for total == 0 || len(chunks) < total {
		fetches := reader.PollRecords(ctx, 1)
		s.must(fetches.Err())
		for _, record := range fetches.Records() {
			if string(record.Key) != key {
				continue
			}
			if len(record.Value) > 900<<10 {
				s.t.Fatalf("DLQ part exceeds 900 KiB: %d bytes", len(record.Value))
			}
			var part struct {
				Format string `json:"format"`
				Index  int    `json:"chunk_index"`
				Count  int    `json:"chunk_count"`
				Digest string `json:"sha256"`
				Data   []byte `json:"chunk_base64"`
			}
			s.must(json.Unmarshal(record.Value, &part))
			check(s.t, "DLQ chunk format", part.Format, "chunked-json")
			check(s.t, "DLQ chunk index", part.Index, len(chunks))
			if len(chunks) == 0 {
				digest, total = part.Digest, part.Count
			}
			check(s.t, "DLQ chunk digest", part.Digest, digest)
			check(s.t, "DLQ chunk count", part.Count, total)
			chunks = append(chunks, part.Data)
			sizes = append(sizes, len(record.Value))
		}
	}
	check(s.t, "multiple DLQ parts", total > 1, true)
	full := bytes.Join(chunks, nil)
	check(s.t, "reassembled DLQ digest", fmt.Sprintf("%x", sha256.Sum256(full)), digest)
	var letter dlqMessage
	s.must(json.Unmarshal(full, &letter))
	s.attach("Chunked Kafka DLQ", map[string]any{"source_key": key, "sha256": digest, "part_sizes": sizes,
		"source_bytes": len(letter.Value), "error_code": letter.Code, "metadata": letter.Kafka})
	return letter
}

func (s *scenario) expectNegativeDeadLetter(reader *kgo.Client, ack receipt, quantity int64) {
	s.t.Helper()
	got := s.expectDLQ(reader, ack, "VALIDATION_ERROR")
	check(s.t, "DLQ original warehouse", fmt.Sprint(got.OriginalEvent["warehouse_id"]), s.warehouse)
	check(s.t, "DLQ original type", fmt.Sprint(got.OriginalEvent["event_type"]), events.ProductShipped)
	check(s.t, "DLQ original product", fmt.Sprint(got.OriginalEvent["product_id"]), product)
	check(s.t, "DLQ original zone", fmt.Sprint(got.OriginalEvent["zone_id"]), zoneA)
	gotQuantity, _ := got.OriginalEvent["quantity"].(float64)
	check(s.t, "DLQ original negative quantity", gotQuantity, float64(quantity))
	gotVersion, _ := got.OriginalEvent["schema_version"].(float64)
	check(s.t, "DLQ original schema version", gotVersion, float64(ack.SchemaVersion))
	s.expectRawDeadLetter(got, s.sourceRecord(ack))
}

func (s *scenario) sourceRecord(ack receipt) *kgo.Record {
	s.t.Helper()
	reader := s.kafkaClient(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		events.Topic: {ack.Partition: kgo.NewOffset().At(ack.Offset)},
	}))
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	fetches := reader.PollRecords(ctx, 1)
	s.must(fetches.Err())
	records := fetches.Records()
	check(s.t, "number of source records read", len(records), 1)
	s.must(expectRecord(ack, records[0]))
	return records[0]
}

func (s *scenario) expectRawDeadLetter(letter dlqMessage, source *kgo.Record) {
	s.t.Helper()
	check(s.t, "DLQ source key preserved", string(letter.Key), string(source.Key))
	check(s.t, "DLQ source value preserved", bytes.Equal(letter.Value, source.Value), true)
	check(s.t, "DLQ source header count", len(letter.Headers), len(source.Headers))
	for i, header := range source.Headers {
		check(s.t, "DLQ source header key", letter.Headers[i].Key, header.Key)
		check(s.t, "DLQ source header value", bytes.Equal(letter.Headers[i].Value, header.Value), true)
	}
	check(s.t, "DLQ Kafka metadata timestamp", letter.Kafka.Timestamp.UnixMilli(), source.Timestamp.UnixMilli())
	if letter.FailedAt.IsZero() {
		s.t.Fatal("DLQ failed_at is missing")
	}
}

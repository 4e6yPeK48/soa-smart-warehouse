//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	allure "github.com/allure-framework/allure-go/commons/gotest"
	"github.com/apache/cassandra-gocql-driver/v2"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/cqlstore"
	"soa-smart-warehouse/internal/events"
)

const (
	product = "P-1"
	zoneA   = "A"
	zoneB   = "B"
	order   = "ORDER-1"
)

type scenario struct {
	t         *testing.T
	a         *allure.Context
	ctx       context.Context
	wmsURL    string
	http      *http.Client
	brokers   []string
	kafka     *kadm.Client
	store     *cqlstore.Store
	warehouse string
	clock     time.Time
}

func runCase(t *testing.T, id, description string, run func(*scenario)) {
	t.Helper()
	allure.Test(t, id+". "+description, func(a *allure.Context) {
		t := a.T()
		s := &scenario{
			t:         t,
			a:         a,
			ctx:       t.Context(),
			wmsURL:    strings.TrimRight(required(t, "E2E_WMS"), "/"),
			http:      &http.Client{Timeout: 10 * time.Second},
			brokers:   strings.Split(required(t, "E2E_KAFKA"), ","),
			warehouse: "E2E-" + uuid.NewString(),
			clock:     time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC),
		}
		s.kafka = kadm.NewClient(s.kafkaClient())
		var err error
		s.store, err = cqlstore.Dial(s.ctx, strings.Split(required(t, "E2E_CASSANDRA"), ","), true)
		s.must(err)
		t.Cleanup(s.store.Session.Close)
		a.Parameter("warehouse_id", s.warehouse)
		run(s)
	}, allure.WithSuite("Smart Warehouse E2E"), allure.WithTestCaseID(id))
}

func required(t *testing.T, key string) string {
	t.Helper()
	value := os.Getenv(key)
	if value == "" {
		t.Fatalf("required E2E environment variable %s is missing", key)
	}
	return value
}

func (s *scenario) must(err error) {
	s.t.Helper()
	if err != nil {
		s.t.Fatal(err)
	}
}

func check[T comparable](t *testing.T, description string, got, want T) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %+v, want %+v", description, got, want)
	}
}

func (s *scenario) attach(name string, value any) {
	s.t.Helper()
	data, err := json.MarshalIndent(value, "", "  ")
	s.must(err)
	s.a.Attachment(name, data, "application/json")
}

func (s *scenario) kafkaClient(opts ...kgo.Opt) *kgo.Client {
	s.t.Helper()
	client, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(s.brokers...)}, opts...)...)
	s.must(err)
	s.t.Cleanup(client.Close)
	return client
}

type receipt struct {
	ID            string `json:"event_id"`
	Partition     int32  `json:"partition"`
	Offset        int64  `json:"offset"`
	SchemaVersion int    `json:"schema_version"`
}

func (s *scenario) send(eventType string, fields map[string]any) receipt {
	s.t.Helper()
	return s.sendWithID(uuid.NewString(), eventType, fields)
}

func (s *scenario) sendWithID(id, eventType string, fields map[string]any) receipt {
	s.t.Helper()
	s.clock = s.clock.Add(time.Second)
	body := map[string]any{
		"event_id": id, "event_type": eventType, "warehouse_id": s.warehouse, "occurred_at": s.clock,
	}
	for key, value := range fields {
		body[key] = value
	}
	data, err := json.Marshal(body)
	s.must(err)
	status, response, err := s.request(http.MethodPost, s.wmsURL+"/v1/events", data)
	s.must(err)
	s.attach("WMS "+eventType, map[string]any{"request": body, "http_status": status, "response": string(response)})
	check(s.t, "HTTP status", status, http.StatusCreated)
	var ack receipt
	s.must(json.Unmarshal(response, &ack))
	check(s.t, "ack event_id", ack.ID, id)
	if ack.Partition < 0 || ack.Offset < 0 || ack.SchemaVersion < 1 {
		s.t.Fatalf("invalid Kafka receipt: %+v", ack)
	}
	return ack
}

func (s *scenario) request(method, url string, data []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(s.ctx, method, url, bytes.NewReader(data))
	if err != nil {
		return 0, nil, err
	}
	if data != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

func (s *scenario) committed(ctx context.Context, partition int32) (int64, error) {
	offsets, err := s.kafka.FetchOffsets(ctx, events.Group)
	if err != nil {
		return -1, err
	}
	offset, ok := offsets.Lookup(events.Topic, partition)
	if !ok {
		return -1, nil
	}
	return offset.At, offset.Err
}

func (s *scenario) waitCommitted(ack receipt) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, 25*time.Second)
	defer cancel()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	want := ack.Offset + 1
	for {
		requestCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		got, err := s.committed(requestCtx, ack.Partition)
		stop()
		if err == nil && got >= want {
			s.attach("Kafka committed offset", map[string]any{"group": events.Group, "event_id": ack.ID, "partition": ack.Partition, "source_offset": ack.Offset, "committed_offset": got})
			check(s.t, "group committed offset", got, want)
			return
		}
		select {
		case <-ctx.Done():
			s.t.Fatalf("partition %d: committed offset=%d, want %d (%v)", ack.Partition, got, want, err)
		case <-tick.C:
		}
	}
}

func (s *scenario) query(statement string, args ...any) *gocql.Query {
	return s.store.Session.Query(statement, args...).Consistency(gocql.Quorum)
}

type journal struct {
	Plan          string `json:"mutation_plan"`
	Confirmed     bool   `json:"confirmed"`
	HasConfirmed  bool   `json:"confirmed_column_set"`
	Result        string `json:"result"`
	SchemaVersion int    `json:"schema_version"`
}

func (s *scenario) readJournal(ctx context.Context, id string) (journal, error) {
	var entry journal
	var confirmed *bool
	err := s.query(`SELECT mutation_plan, confirmed, result, schema_version FROM events_by_id WHERE warehouse_id = ? AND event_id = ?`, s.warehouse, id).
		ScanContext(ctx, &entry.Plan, &confirmed, &entry.Result, &entry.SchemaVersion)
	entry.HasConfirmed = confirmed != nil
	entry.Confirmed = entry.HasConfirmed && *confirmed
	return entry, err
}

func (s *scenario) expectApplied(ack receipt) journal {
	s.t.Helper()
	s.waitCommitted(ack)
	entry, err := s.readJournal(s.ctx, ack.ID)
	s.must(err)
	s.attach("Cassandra events_by_id "+ack.ID, entry)
	check(s.t, "journal confirmed", entry.Confirmed, true)
	check(s.t, "journal result", entry.Result, "applied")
	check(s.t, "journal schema version", entry.SchemaVersion, ack.SchemaVersion)
	if !json.Valid([]byte(entry.Plan)) {
		s.t.Fatalf("journal mutation plan is missing or invalid JSON: %q", entry.Plan)
	}
	return entry
}

type balance struct {
	Available int64 `json:"available"`
	Reserved  int64 `json:"reserved"`
}

func (s *scenario) readBalance(ctx context.Context, zone string) (balance, error) {
	var value balance
	err := s.query(`SELECT available_quantity, reserved_quantity FROM inventory_by_product_zone WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`, s.warehouse, product, zone).
		ScanContext(ctx, &value.Available, &value.Reserved)
	return value, err
}

func (s *scenario) expectStock(zone string, want balance, forOrders int64) {
	s.t.Helper()
	s.expectStockFor(s.warehouse, product, zone, want, forOrders)
}

func (s *scenario) expectStockFor(warehouse, sku, zone string, want balance, forOrders int64) {
	s.t.Helper()
	var byProductZone, byProduct, byZone balance
	var forOrdersGot int64
	s.must(s.query(`SELECT available_quantity, reserved_quantity, reserved_for_orders FROM inventory_by_product_zone WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`, warehouse, sku, zone).
		ScanContext(s.ctx, &byProductZone.Available, &byProductZone.Reserved, &forOrdersGot))
	s.must(s.query(`SELECT available_quantity, reserved_quantity FROM inventory_by_product WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`, warehouse, sku, zone).
		ScanContext(s.ctx, &byProduct.Available, &byProduct.Reserved))
	s.must(s.query(`SELECT available_quantity, reserved_quantity FROM inventory_by_zone WHERE warehouse_id = ? AND zone_id = ? AND product_id = ?`, warehouse, zone, sku).
		ScanContext(s.ctx, &byZone.Available, &byZone.Reserved))
	s.attach("Cassandra stock "+sku+"/"+zone, map[string]any{"warehouse_id": warehouse, "product_id": sku, "zone_id": zone, "inventory_by_product_zone": byProductZone, "inventory_by_product": byProduct, "inventory_by_zone": byZone, "reserved_for_orders": forOrdersGot})
	check(s.t, "inventory_by_product_zone stock", byProductZone, want)
	check(s.t, "inventory_by_product stock", byProduct, want)
	check(s.t, "inventory_by_zone stock", byZone, want)
	check(s.t, "reserved_for_orders", forOrdersGot, forOrders)
}

func (s *scenario) expectTotals(want balance) {
	s.t.Helper()
	s.expectTotalsFor(s.warehouse, product, want)
}

func (s *scenario) expectTotalsFor(warehouse, sku string, want balance) {
	s.t.Helper()
	var gotWarehouse, gotSKU string
	var got balance
	s.must(s.query(`SELECT DISTINCT warehouse_id, product_id, total_available, total_reserved FROM inventory_by_product WHERE warehouse_id = ? AND product_id = ?`, warehouse, sku).
		ScanContext(s.ctx, &gotWarehouse, &gotSKU, &got.Available, &got.Reserved))
	s.attach("Cassandra product totals", map[string]any{"warehouse_id": warehouse, "product_id": sku, "stock": got})
	check(s.t, "product totals warehouse", gotWarehouse, warehouse)
	check(s.t, "product totals SKU", gotSKU, sku)
	check(s.t, "product totals", got, want)
}

func (s *scenario) expectOrder(want string) {
	s.t.Helper()
	var status string
	s.must(s.query(`SELECT status FROM orders_by_id WHERE warehouse_id = ? AND order_id = ?`, s.warehouse, order).ScanContext(s.ctx, &status))
	s.attach("Cassandra orders_by_id", map[string]any{"order_id": order, "status": status})
	check(s.t, "order status", status, want)
}

func (s *scenario) compose(args ...string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	root, err := filepath.Abs("../..")
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	cmd.Dir = root
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, output)
	}
	return nil
}

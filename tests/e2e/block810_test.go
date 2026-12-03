//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/cassandra-gocql-driver/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"

	"soa-smart-warehouse/internal/events"
)

func TestBlock8(t *testing.T) {
	runCase(t, "B08", "Cassandra обслуживает QUORUM при отказе одной реплики", func(s *scenario) {
		s.expectCassandraRacks("UN", "UN", "UN")
		var replication map[string]string
		s.must(s.store.Session.Query(`SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'warehouse'`).
			Consistency(gocql.One).ScanContext(s.ctx, &replication))
		s.attach("Cassandra warehouse replication", replication)
		check(s.t, "replication strategy", replication["class"], "org.apache.cassandra.locator.NetworkTopologyStrategy")
		check(s.t, "dc1 replication factor", replication["dc1"], "3")
		s.expectApplied(s.receive(200))
		restore := s.stopServices("cassandra-2")
		s.expectCassandraRacks("UN", "DN", "UN")

		s.expectApplied(s.adjust(events.ProductShipped, 50))
		s.expectStock(zoneA, balance{Available: 150}, 0)
		for _, consistency := range []gocql.Consistency{gocql.One, gocql.Quorum, gocql.All} {
			var available int64
			err := s.query(`SELECT available_quantity FROM inventory_by_product_zone WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`, s.warehouse, product, zoneA).
				Consistency(consistency).ScanContext(s.ctx, &available)
			s.attach("CQL read at "+consistency.String(), map[string]any{"available": available, "error": fmt.Sprint(err)})
			if consistency == gocql.All {
				var unavailable *gocql.RequestErrUnavailable
				if !errors.As(err, &unavailable) {
					s.t.Fatalf("CQL ALL: expected unavailable, got %v", err)
				}
				check(s.t, "replicas required at ALL", unavailable.Required, 3)
				check(s.t, "replicas alive", unavailable.Alive, 2)
				continue
			}
			s.must(err)
			check(s.t, "available at "+consistency.String(), available, 150)
		}
		s.must(restore())
		s.expectCassandraRacks("UN", "UN", "UN")
	})
}

func TestBlock9(t *testing.T) {
	runCase(t, "B09-01", "Метрики обработки, рост и восстановление лага Kafka", func(s *scenario) {
		consumerURL := required(s.t, "E2E_CONSUMER")
		prometheus := required(s.t, "E2E_PROMETHEUS")
		s.expectConsumerHealth(consumerURL, http.StatusOK, "ok")
		before := s.consumerMetrics(consumerURL)
		s.expectApplied(s.receive(100))
		s.expectApplied(s.adjust(events.ProductReserved, 20))
		s.expectApplied(s.adjust(events.ProductShipped, 10))
		s.expectApplied(s.send(events.ProductMoved, map[string]any{
			"product_id": product, "from_zone_id": zoneA, "to_zone_id": zoneB, "quantity": 5,
		}))
		s.expectApplied(s.send(events.ProductMoved, map[string]any{
			"product_id": product, "from_zone_id": zoneB, "to_zone_id": zoneA, "quantity": 5,
		}))
		s.expectApplied(s.adjust(events.ProductReleased, 2))
		s.expectApplied(s.adjust(events.ProductReserved, 2))
		s.expectApplied(s.createOrder(5))
		s.expectApplied(s.completeOrder())
		last := s.send(events.InventoryCounted, map[string]any{
			"product_id": product, "zone_id": zoneA, "counted_quantity": 70,
		})
		s.expectApplied(last)
		s.expectStock(zoneA, balance{Available: 70, Reserved: 20}, 0)
		after := s.consumerMetrics(consumerURL)
		for eventType, delta := range map[string]float64{
			events.ProductReceived: 1, events.ProductShipped: 1, events.ProductMoved: 2,
			events.ProductReserved: 2, events.ProductReleased: 1, events.InventoryCounted: 1,
			events.OrderCreated: 1, events.OrderCompleted: 1,
		} {
			name := fmt.Sprintf(`events_processed_total{event_type=%q}`, eventType)
			check(s.t, eventType+" processed counter delta", after[name]-before[name], delta)
		}
		check(s.t, "processing histogram count delta", after["event_processing_duration_seconds_count"]-before["event_processing_duration_seconds_count"], 10)
		check(s.t, "successful events did not increase Cassandra write errors", after["cassandra_write_errors_total"], before["cassandra_write_errors_total"])

		lagQuery := fmt.Sprintf(`consumer_lag{topic=%q,group=%q,partition="%d",job="lag-exporter"}`, events.Topic, events.Group, last.Partition)
		s.expectPrometheusValue(prometheus, lagQuery, 0)
		s.expectLagAlert(prometheus, last.Partition, false)
		restore := s.stopServices("consumer")
		var backlog [10]receipt
		for i := range backlog {
			backlog[i] = s.receive(1)
			check(s.t, "backlog partition", backlog[i].Partition, last.Partition)
			check(s.t, "backlog offset", backlog[i].Offset, last.Offset+int64(i)+1)
		}
		s.expectPrometheusValue(prometheus, lagQuery, len(backlog))
		s.expectLagAlert(prometheus, last.Partition, true)

		s.must(restore())
		s.expectConsumerHealth(consumerURL, http.StatusOK, "ok")
		s.waitCommitted(backlog[len(backlog)-1])
		for _, ack := range backlog {
			entry, err := s.readJournal(s.ctx, ack.ID)
			s.must(err)
			s.attach("Cassandra events_by_id "+ack.ID, entry)
			check(s.t, "backlog event confirmed", entry.Confirmed, true)
			check(s.t, "backlog event result", entry.Result, "applied")
		}
		s.expectStock(zoneA, balance{Available: 80, Reserved: 20}, 0)
		s.expectPrometheusValue(prometheus, lagQuery, 0)
		s.expectLagAlert(prometheus, last.Partition, false)
		grafana := required(s.t, "E2E_GRAFANA")
		s.expectGrafana(grafana)
		s.expectPrometheusValue(grafana+"/api/datasources/proxy/uid/prometheus", lagQuery, 0)
	})

	runCase(t, "B09-02", "Без кворума Cassandra Consumer возвращает 503 и сохраняет Kafka offset", func(s *scenario) {
		consumerURL := required(s.t, "E2E_CONSUMER")
		seed := s.receive(1)
		s.expectApplied(seed)
		restore := s.stopServices("cassandra-2", "cassandra-3")
		s.expectCassandraRacks("UN", "DN", "DN")
		s.expectConsumerHealth(consumerURL, http.StatusServiceUnavailable, "Cassandra quorum unavailable")
		ack := s.receive(2)
		check(s.t, "queued event partition", ack.Partition, seed.Partition)
		check(s.t, "queued event offset", ack.Offset, seed.Offset+1)
		deadline := time.Now().Add(4 * time.Second)
		for {
			ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
			offset, err := s.committed(ctx, ack.Partition)
			cancel()
			s.must(err)
			check(s.t, "committed offset while Cassandra quorum unavailable", offset, ack.Offset)
			if time.Now().After(deadline) {
				s.attach("Kafka offset held during Cassandra outage", map[string]any{"queued_event": ack, "committed_offset": offset})
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		s.expectConsumerHealth(consumerURL, http.StatusServiceUnavailable, "Cassandra quorum unavailable")
		s.must(restore())
		s.expectCassandraRacks("UN", "UN", "UN")
		s.expectConsumerHealth(consumerURL, http.StatusOK, "ok")
		s.expectApplied(ack)
		s.expectStock(zoneA, balance{Available: 3}, 0)
	})

	runCase(t, "B09-03", "Consumer возвращает 503 без Kafka и возобновляет работу после запуска брокера", func(s *scenario) {
		consumerURL := required(s.t, "E2E_CONSUMER")
		prometheus := required(s.t, "E2E_PROMETHEUS")
		const scrapeSuccess = `consumer_lag_scrape_success{job="lag-exporter"}`
		seed := s.receive(2)
		s.expectApplied(seed)
		s.expectConsumerHealth(consumerURL, http.StatusOK, "ok")
		s.expectPrometheusValue(prometheus, scrapeSuccess, 1)

		restore := s.stopServices("kafka")
		s.expectConsumerHealth(consumerURL, http.StatusServiceUnavailable, "Kafka unavailable")
		s.expectPrometheusValue(prometheus, scrapeSuccess, 0)
		s.must(restore())
		s.expectConsumerHealth(consumerURL, http.StatusOK, "ok")
		s.expectPrometheusValue(prometheus, scrapeSuccess, 1)

		ack := s.receive(3)
		check(s.t, "partition after Kafka restart", ack.Partition, seed.Partition)
		check(s.t, "offset after Kafka restart", ack.Offset, seed.Offset+1)
		s.expectApplied(ack)
		s.expectStock(zoneA, balance{Available: 5}, 0)
	})
}

func TestBlock10(t *testing.T) {
	runCase(t, "B10", "Один Consumer применяет V1, V2 и снова V1 для одного товара", func(s *scenario) {
		registry := required(s.t, "E2E_REGISTRY")
		const subject = "warehouse-events-warehouse.events.ProductReceived"
		var versions []int
		_, err := s.getJSON(registry+"/subjects/"+subject+"/versions", &versions)
		s.must(err)
		s.attach("Schema Registry ProductReceived versions", versions)
		if !slices.Equal(versions, []int{1, 2}) {
			s.t.Fatalf("ProductReceived registry versions: got %v, want [1 2]", versions)
		}
		client, err := sr.NewClient(sr.URLs(registry), sr.HTTPClient(s.http))
		s.must(err)
		compatibility := client.Compatibility(s.ctx, subject)[0]
		s.must(compatibility.Err)
		check(s.t, "subject compatibility mode", compatibility.Level, sr.CompatBackward)
		v2, err := client.SchemaByVersion(s.ctx, subject, 2)
		s.must(err)
		result, err := client.CheckCompatibility(s.ctx, subject, 1, v2.Schema)
		s.must(err)
		s.attach("Schema Registry V2 compatibility against V1", map[string]any{"subject": subject, "mode": compatibility.Level.String(), "result": result})
		check(s.t, "V2 compatible with V1", result.Is, true)

		seen := make(map[string]bool)
		var receipts []receipt
		for _, step := range []struct {
			version   int
			quantity  int64
			available int64
			supplier  string
		}{{1, 10, 10, ""}, {2, 20, 30, "SUP-001"}, {1, 30, 60, ""}} {
			fields := map[string]any{"product_id": product, "zone_id": zoneA, "quantity": step.quantity, "schema_version": step.version}
			if step.supplier != "" {
				fields["supplier_id"] = step.supplier
			}
			ack := s.send(events.ProductReceived, fields)
			check(s.t, "event_id already used", seen[ack.ID], false)
			seen[ack.ID] = true
			receipts = append(receipts, ack)
			check(s.t, "WMS accepted schema version", ack.SchemaVersion, step.version)
			s.expectApplied(ack)
			var version int
			var supplier *string
			s.must(s.query(`SELECT schema_version, supplier_id FROM events_by_id WHERE warehouse_id = ? AND event_id = ?`, s.warehouse, ack.ID).
				ScanContext(s.ctx, &version, &supplier))
			s.attach("Cassandra schema fields "+ack.ID, map[string]any{"schema_version": version, "supplier_id": supplier})
			check(s.t, "persisted schema version", version, step.version)
			if step.supplier == "" {
				check(s.t, "V1 supplier_id must be null", supplier, nil)
			} else if supplier == nil || *supplier != step.supplier {
				s.t.Fatalf("V2 supplier_id: got %v, want %q (see Cassandra schema fields)", supplier, step.supplier)
			}
			s.expectStock(zoneA, balance{Available: step.available}, 0)
		}
		s.expectKafkaSchemaVersions(registry, receipts)
	})
}

func (s *scenario) expectKafkaSchemaVersions(registry string, receipts []receipt) {
	s.t.Helper()
	first := receipts[0]
	reader := s.kafkaClient(kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		events.Topic: {first.Partition: kgo.NewOffset().At(first.Offset)},
	}))
	ctx, cancel := context.WithTimeout(s.ctx, 15*time.Second)
	defer cancel()
	schemas, err := events.Load(ctx, registry)
	s.must(err)
	var schemaIDs []int
	for _, ack := range receipts {
		check(s.t, "schema event partition", ack.Partition, first.Partition)
		fetches := reader.PollRecords(ctx, 1)
		s.must(fetches.Err())
		records := fetches.Records()
		if len(records) != 1 {
			s.t.Fatalf("Kafka record %s:%d:%d not found: %v", events.Topic, ack.Partition, ack.Offset, ctx.Err())
		}
		record := records[0]
		s.must(expectRecord(ack, record))
		id, _, err := (&sr.ConfluentHeader{}).DecodeID(record.Value)
		s.must(err)
		event, _, err := schemas.Decode(ctx, record.Value)
		s.must(err)
		s.attach("Kafka wire schema "+ack.ID, map[string]any{"topic": record.Topic, "partition": record.Partition, "offset": record.Offset, "schema_id": id, "schema_version": event.SchemaVersion, "event_id": event.ID})
		check(s.t, "Kafka event_id", event.ID, ack.ID)
		check(s.t, "Kafka schema_version", event.SchemaVersion, ack.SchemaVersion)
		schemaIDs = append(schemaIDs, id)
	}
	check(s.t, "V1 schema ID reused", schemaIDs[2], schemaIDs[0])
	if schemaIDs[0] == schemaIDs[1] {
		s.t.Fatalf("V1 and V2 share Kafka schema ID %d", schemaIDs[0])
	}
}

func (s *scenario) stopServices(names ...string) func() error {
	s.t.Helper()
	required(s.t, "COMPOSE_PROJECT_NAME")
	restore := func() error { return s.compose(append([]string{"start"}, names...)...) }
	s.t.Cleanup(func() {
		if err := restore(); err != nil {
			s.t.Error(err)
		}
	})
	s.must(s.compose(append([]string{"stop"}, names...)...))
	return restore
}

func (s *scenario) expectCassandraRacks(rack1, rack2, rack3 string) {
	s.t.Helper()
	want := map[string]string{"rack1": rack1, "rack2": rack2, "rack3": rack3}
	var status string
	s.await(95*time.Second, fmt.Sprintf("Cassandra rack states %v", want), func(ctx context.Context) error {
		cmdCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(cmdCtx, "docker", "compose", "exec", "-T", "cassandra-1", "nodetool", "status")
		cmd.Dir = "../.."
		output, err := cmd.CombinedOutput()
		status = string(output)
		if err != nil {
			return fmt.Errorf("nodetool status: %w\n%s", err, status)
		}
		got := make(map[string]string)
		for line := range strings.SplitSeq(status, "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 2 && want[fields[len(fields)-1]] != "" {
				got[fields[len(fields)-1]] = fields[0]
			}
		}
		for rack, state := range want {
			if got[rack] != state {
				return fmt.Errorf("%s is %q, want %s\n%s", rack, got[rack], state, status)
			}
		}
		return nil
	})
	s.attach("Cassandra nodetool status", status)
}

func (s *scenario) await(timeout time.Duration, description string, probe func(context.Context) error) {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.ctx, timeout)
	defer cancel()
	tick := time.NewTicker(400 * time.Millisecond)
	defer tick.Stop()
	for {
		err := probe(ctx)
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			s.t.Fatalf("%s after %s: %v", description, timeout, err)
		case <-tick.C:
		}
	}
}

func (s *scenario) expectConsumerHealth(base string, want int, reason string) {
	s.t.Helper()
	var body []byte
	s.await(30*time.Second, fmt.Sprintf("consumer /health HTTP %d", want), func(_ context.Context) error {
		code, value, err := s.request(http.MethodGet, base+"/health", nil)
		body = value
		if err != nil {
			return err
		}
		if code != want || strings.TrimSpace(string(body)) != reason {
			return fmt.Errorf("got HTTP %d: %s", code, body)
		}
		return nil
	})
	s.attach("Consumer health", map[string]any{"http_status": want, "body": string(body)})
}

func (s *scenario) consumerMetrics(base string) map[string]float64 {
	s.t.Helper()
	status, body, err := s.request(http.MethodGet, base+"/metrics", nil)
	s.must(err)
	check(s.t, "consumer /metrics HTTP status", status, http.StatusOK)
	s.attach("Consumer metrics exposition", string(body))
	for _, declaration := range []string{
		"consumer_lag gauge", "events_processed_total counter",
		"event_processing_duration_seconds histogram", "cassandra_write_errors_total counter",
	} {
		check(s.t, "Prometheus metric type "+declaration, strings.Contains(string(body), "# TYPE "+declaration+"\n"), true)
	}
	samples := make(map[string]float64)
	for line := range strings.SplitSeq(string(body), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] == "#" {
			continue
		}
		samples[fields[0]], err = strconv.ParseFloat(fields[1], 64)
		s.must(err)
	}
	required := []string{"event_processing_duration_seconds_count", "cassandra_write_errors_total"}
	for _, eventType := range events.Types {
		required = append(required, fmt.Sprintf(`events_processed_total{event_type=%q}`, eventType))
	}
	for partition := range events.Partitions {
		required = append(required, fmt.Sprintf(`consumer_lag{group=%q,partition="%d",topic=%q}`, events.Group, partition, events.Topic))
	}
	for _, name := range required {
		_, ok := samples[name]
		check(s.t, "consumer /metrics sample "+name, ok, true)
	}
	return samples
}

func (s *scenario) getJSON(endpoint string, result any) (json.RawMessage, error) {
	status, data, err := s.request(http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("GET %s: HTTP %d: %s", endpoint, status, data)
	}
	return data, json.Unmarshal(data, result)
}

func (s *scenario) expectPrometheusValue(base, query string, want int) {
	s.t.Helper()
	var evidence json.RawMessage
	s.await(40*time.Second, fmt.Sprintf("Prometheus %s equals %d", query, want), func(_ context.Context) error {
		var response struct {
			Status string
			Data   struct {
				Result []struct{ Value []json.RawMessage }
			}
		}
		data, err := s.getJSON(base+"/api/v1/query?query="+url.QueryEscape(query), &response)
		if err != nil {
			return err
		}
		if response.Status != "success" || len(response.Data.Result) != 1 || len(response.Data.Result[0].Value) != 2 {
			return fmt.Errorf("expected one Prometheus sample: %s", data)
		}
		var raw string
		if err := json.Unmarshal(response.Data.Result[0].Value[1], &raw); err != nil {
			return err
		}
		value, err := strconv.Atoi(raw)
		if err != nil {
			return err
		}
		if value != want {
			return fmt.Errorf("value=%d", value)
		}
		evidence = data
		return nil
	})
	s.attach(fmt.Sprintf("Prometheus %s = %d", query, want), evidence)
}

func (s *scenario) expectLagAlert(base string, partition int32, firing bool) {
	s.t.Helper()
	var evidence json.RawMessage
	partitionLabel := strconv.Itoa(int(partition))
	s.await(60*time.Second, fmt.Sprintf("WarehouseConsumerLagHigh firing=%t", firing), func(_ context.Context) error {
		var response struct {
			Status string
			Data   struct {
				Alerts []struct {
					Labels map[string]string
					State  string
				}
			}
		}
		data, err := s.getJSON(base+"/api/v1/alerts", &response)
		if err != nil {
			return err
		}
		if response.Status != "success" {
			return fmt.Errorf("alerts API: %s", data)
		}
		state := "absent"
		for _, alert := range response.Data.Alerts {
			if alert.Labels["alertname"] == "WarehouseConsumerLagHigh" && alert.Labels["partition"] == partitionLabel && alert.Labels["topic"] == events.Topic && alert.Labels["group"] == events.Group {
				state = alert.State
				break
			}
		}
		if (firing && state != "firing") || (!firing && state != "absent") {
			return fmt.Errorf("alert state=%s", state)
		}
		evidence = data
		return nil
	})
	s.attach(fmt.Sprintf("Prometheus lag alert firing=%t", firing), evidence)
}

func (s *scenario) expectGrafana(base string) {
	s.t.Helper()
	var response struct {
		Dashboard struct {
			UID    string
			Panels []struct{ Targets []struct{ Expr string } }
		}
	}
	data, err := s.getJSON(base+"/api/dashboards/uid/smart-warehouse", &response)
	s.must(err)
	s.attach("Grafana smart-warehouse dashboard", data)
	check(s.t, "Grafana dashboard UID", response.Dashboard.UID, "smart-warehouse")
	if len(response.Dashboard.Panels) < 3 {
		s.t.Fatalf("Grafana smart-warehouse dashboard has %d panels, want at least 3", len(response.Dashboard.Panels))
	}
	for _, metric := range []string{"consumer_lag", "events_processed_total", "cassandra_write_errors_total"} {
		found := false
		for _, panel := range response.Dashboard.Panels {
			for _, target := range panel.Targets {
				found = found || strings.Contains(target.Expr, metric)
			}
		}
		check(s.t, "Grafana expression for "+metric, found, true)
	}
}

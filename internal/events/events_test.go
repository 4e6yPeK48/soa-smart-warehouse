package events

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/sr"
	"github.com/twmb/franz-go/pkg/sr/srfake"
)

const envelope = `"event_id":"41b28839-58c2-492e-99f9-41e06b2294a2","warehouse_id":"W-1","occurred_at":"2026-04-01T12:00:00.123+03:00",`

func TestReadJSONRequiresStructuralFields(t *testing.T) {
	tests := []struct {
		name, input string
	}{
		{"missing quantity", envelope + `"event_type":"PRODUCT_RECEIVED","product_id":"P-1","zone_id":"Z-1"`},
		{"null quantity", envelope + `"event_type":"PRODUCT_RECEIVED","product_id":"P-1","zone_id":"Z-1","quantity":null`},
		{"wrong field", envelope + `"event_type":"ORDER_COMPLETED","order_id":"O-1","quantity":1`},
		{"missing position quantity", envelope + `"event_type":"ORDER_CREATED","order_id":"O-1","positions":[{"product_id":"P-1","zone_id":"Z-1"}]`},
		{"noncanonical timestamp", strings.Replace(envelope, ".123", ".1230", 1) + `"event_type":"ORDER_COMPLETED","order_id":"O-1"`},
		{"malformed UUID", strings.Replace(envelope, "41b28839-58c2-492e-99f9-41e06b2294a2", "id", 1) + `"event_type":"ORDER_COMPLETED","order_id":"O-1"`},
		{"long ID", envelope + `"event_type":"ORDER_COMPLETED","order_id":"` + strings.Repeat("x", 65) + `"`},
		{"unexpected V1 supplier", envelope + `"event_type":"PRODUCT_RECEIVED","product_id":"P-1","zone_id":"Z-1","quantity":1,"schema_version":1,"supplier_id":null`},
		{"V2 on another type", envelope + `"event_type":"PRODUCT_SHIPPED","product_id":"P-1","zone_id":"Z-1","quantity":1,"schema_version":2`},
		{"invalid UTF-8", envelope + `"event_type":"ORDER_COMPLETED","order_id":"` + "\xff" + `"`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ReadJSON(strings.NewReader("{" + tc.input + "}")); err == nil {
				t.Fatal("expected invalid event to be rejected")
			}
		})
	}
}

func TestReadJSONWarehouseIDLimitIsMeasuredInUTF8Bytes(t *testing.T) {
	for _, test := range []struct {
		characters int
		valid      bool
	}{{32, true}, {40, false}} {
		id := strings.Repeat("я", test.characters)
		fields := strings.Replace(envelope, "W-1", id, 1)
		event, err := ReadJSON(strings.NewReader(`{` + fields + `"event_type":"ORDER_COMPLETED","order_id":"O-1"}`))
		if (err == nil) != test.valid || test.valid && event.WarehouseID != id {
			t.Fatalf("%d characters, %d bytes: got %q with error %v", test.characters, len(id), event.WarehouseID, err)
		}
	}
}

func TestRegistrySchemasRoundTripEachEventType(t *testing.T) {
	registry := srfake.New()
	t.Cleanup(registry.Close)
	if err := Register(t.Context(), registry.URL()); err != nil {
		t.Fatal(err)
	}
	registryClient, err := sr.NewClient(sr.URLs(registry.URL()))
	if err != nil {
		t.Fatal(err)
	}
	received, err := registryClient.SchemaByVersion(t.Context(), "warehouse-events-warehouse.events.ProductReceived", 1)
	if err != nil || received.ID <= 0 {
		t.Fatalf("expected V1 in the topic-record subject, got %+v (%v)", received, err)
	}
	schemas, err := Load(t.Context(), registry.URL())
	if err != nil {
		t.Fatal(err)
	}
	// The cache must allow known-schema decoding when the Registry is unavailable.
	registry.Close()

	product := `,"product_id":"P-1","zone_id":"Z-1","quantity":-5`
	tests := []struct {
		eventType string
		payload   string
	}{
		{ProductReceived, product},
		{ProductShipped, product},
		{ProductMoved, `,"product_id":"P-1","from_zone_id":"Z-1","to_zone_id":"Z-2","quantity":0`},
		{ProductReserved, product},
		{ProductReleased, product},
		{InventoryCounted, `,"product_id":"P-1","zone_id":"Z-1","counted_quantity":0`},
		{OrderCreated, `,"order_id":"O-1","positions":[{"product_id":"P-1","zone_id":"Z-1","quantity":0}]`},
		{OrderCompleted, `,"order_id":"O-1"`},
	}
	ids := make(map[int]bool)
	for _, tc := range tests {
		t.Run(tc.eventType, func(t *testing.T) {
			input := fmt.Sprintf(`{%s"event_type":%q,"schema_version":1%s}`, envelope, tc.eventType, tc.payload)
			event, err := ReadJSON(strings.NewReader(input))
			if err != nil {
				t.Fatal(err)
			}
			data, err := schemas.Encode(event)
			if err != nil {
				t.Fatal(err)
			}
			id, _, err := (&sr.ConfluentHeader{}).DecodeID(data)
			if err != nil || id == 0 || ids[id] {
				t.Fatalf("expected a distinct schema ID, got %d (%v)", id, err)
			}
			ids[id] = true
			if tc.eventType == ProductReceived && id != received.ID {
				t.Fatalf("frame schema ID = %d, want registered ID %d", id, received.ID)
			}
			decoded, original, err := schemas.Decode(t.Context(), data)
			if err != nil {
				t.Fatal(err)
			}
			if decoded.Type != tc.eventType || decoded.SchemaVersion != 1 || decoded.WarehouseID != "W-1" || decoded.OccurredAt != time.Date(2026, 4, 1, 9, 0, 0, 123000000, time.UTC) {
				t.Fatalf("invalid envelope: %+v", decoded)
			}
			if tc.eventType == InventoryCounted && original["counted_quantity"] != int64(0) {
				t.Fatalf("original lost zero quantity: %+v", original)
			}
			if tc.eventType == ProductShipped && (decoded.Quantity != -5 || original["quantity"] != int64(-5)) {
				t.Fatalf("original lost negative quantity: %+v", original)
			}
			if tc.eventType == OrderCreated && (len(decoded.Positions) != 1 || decoded.Positions[0] != (Position{ProductID: "P-1", ZoneID: "Z-1"})) {
				t.Fatalf("positions changed: %+v", decoded.Positions)
			}
			_, _, err = schemas.Decode(t.Context(), append(data, 0x00))
			var permanent *DecodeError
			if !errors.As(err, &permanent) || permanent.Code != "INVALID_AVRO" {
				t.Fatalf("trailing bytes should fail permanently, got %v", err)
			}
		})
	}
}

func TestDecodeDistinguishesUnknownSchemaFromRegistryFailure(t *testing.T) {
	registry := srfake.NewRegistry()
	var registryFailure atomic.Int32
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status := registryFailure.Load(); status != 0 {
			http.Error(w, "unavailable", int(status))
			return
		}
		registry.Handler().ServeHTTP(w, r)
	}))
	defer httpServer.Close()
	if err := Register(t.Context(), httpServer.URL); err != nil {
		t.Fatal(err)
	}
	schemas, err := Load(t.Context(), httpServer.URL)
	if err != nil {
		t.Fatal(err)
	}
	frame, _ := (&sr.ConfluentHeader{}).AppendEncode(nil, 987654, nil)
	_, _, err = schemas.Decode(t.Context(), frame)
	var permanent *DecodeError
	if !errors.As(err, &permanent) || permanent.Code != "UNSUPPORTED_SCHEMA" {
		t.Fatalf("expected permanent unsupported schema, got %v", err)
	}

	for _, status := range []int{http.StatusServiceUnavailable, http.StatusNotFound} {
		registryFailure.Store(int32(status))
		frame, _ = (&sr.ConfluentHeader{}).AppendEncode(nil, 987655, nil)
		_, _, err = schemas.Decode(t.Context(), frame)
		if err == nil || errors.As(err, &permanent) {
			t.Fatalf("expected HTTP %d without a Schema Registry error code to be retryable, got %v", status, err)
		}
	}
}

func TestDecodeRejectsSchemaIDOutsideRegistryRange(t *testing.T) {
	var requests atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error_code":404,"message":"HTTP 404 Not Found"}`))
	}))
	defer registry.Close()
	client, err := registryClient(registry.URL)
	if err != nil {
		t.Fatal(err)
	}
	schemas := &Schemas{registry: client}
	frame := []byte{0, 0x80, 0, 0, 0}
	_, _, err = schemas.Decode(t.Context(), frame)
	var permanent *DecodeError
	if !errors.As(err, &permanent) || permanent.Code != "INVALID_AVRO" {
		t.Fatalf("expected a permanent invalid Avro header, got %v", err)
	}
	if requests.Load() != 0 {
		t.Fatal("an out-of-range schema ID was sent to Registry")
	}
}

func TestDecodeInvalidTimestampKeepsDLQSerializable(t *testing.T) {
	registry := srfake.New()
	defer registry.Close()
	if err := Register(t.Context(), registry.URL()); err != nil {
		t.Fatal(err)
	}
	schemas, err := Load(t.Context(), registry.URL())
	if err != nil {
		t.Fatal(err)
	}
	entry := schemas.byType[schemaKey{ProductReceived, 1}]
	header, err := (&sr.ConfluentHeader{}).AppendEncode(nil, entry.id, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := entry.codec.BinaryFromNative(header, map[string]any{
		"event_id": "41b28839-58c2-492e-99f9-41e06b2294a2", "warehouse_id": "W-1",
		"event_type": ProductReceived, "schema_version": int32(1),
		"occurred_at": time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
		"product_id":  "P-1", "zone_id": "Z-1", "quantity": int64(4),
	})
	if err != nil {
		t.Fatal(err)
	}
	_, original, err := schemas.Decode(t.Context(), frame)
	var permanent *DecodeError
	if !errors.As(err, &permanent) || permanent.Code != "INVALID_ENVELOPE" {
		t.Fatalf("invalid timestamp should permanently reject the event, got %v", err)
	}
	if original != nil {
		t.Fatalf("DLQ should use the raw frame for an event that cannot be encoded as JSON: %+v", original)
	}
}

func TestReceivedVersionsShareSubjectAndKeepStableSchemaIDs(t *testing.T) {
	registry := srfake.New()
	defer registry.Close()
	client, err := sr.NewClient(sr.URLs(registry.URL()))
	if err != nil {
		t.Fatal(err)
	}
	const subject = "warehouse-events-warehouse.events.ProductReceived"
	oldSchema, err := specifications[ProductReceived].schema(1)
	if err != nil {
		t.Fatal(err)
	}
	oldID, err := client.RegisterSchema(t.Context(), subject, oldSchema, -1, -1)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := Register(t.Context(), registry.URL()); err != nil {
			t.Fatal(err)
		}
	}
	versions, err := client.SubjectVersions(t.Context(), subject)
	if err != nil || !slices.Equal(versions, []int{1, 2}) {
		t.Fatalf("versions = %v (%v), want [1 2]", versions, err)
	}
	policy := client.Compatibility(t.Context(), subject)[0]
	if policy.Err != nil || policy.Level != sr.CompatBackward {
		t.Fatalf("want BACKWARD compatibility, got %+v", policy)
	}
	v1, err := client.SchemaByVersion(t.Context(), subject, 1)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := client.SchemaByVersion(t.Context(), subject, 2)
	if err != nil {
		t.Fatal(err)
	}
	if v1.ID != oldID || v1.ID == v2.ID {
		t.Fatalf("unexpected wire IDs: before upgrade = %d, V1 = %d, V2 = %d", oldID, v1.ID, v2.ID)
	}
	schemas, err := Load(t.Context(), registry.URL())
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name, extra, supplier string
		version, id           int
	}{
		{"V1", `,"schema_version":1`, "", 1, v1.ID},
		{"V2 explicit", `,"schema_version":2,"supplier_id":"SUP-001"`, "SUP-001", 2, v2.ID},
		{"V1 after V2", `,"schema_version":1`, "", 1, v1.ID},
		{"V2 omitted version", `,"supplier_id":"SUP-002"`, "SUP-002", 2, v2.ID},
		{"V2 null supplier", `,"supplier_id":null`, "", 2, v2.ID},
		{"V2 omitted supplier", "", "", 2, v2.ID},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			input := "{" + envelope + `"event_type":"PRODUCT_RECEIVED","product_id":"P-1","zone_id":"Z-1","quantity":0` + tc.extra + "}"
			event, err := ReadJSON(strings.NewReader(input))
			if err != nil {
				t.Fatal(err)
			}
			frame, err := schemas.Encode(event)
			if err != nil {
				t.Fatal(err)
			}
			id, _, err := (&sr.ConfluentHeader{}).DecodeID(frame)
			if err != nil || id != tc.id {
				t.Fatalf("schema ID = %d (%v), want %d", id, err, tc.id)
			}
			decoded, original, err := schemas.Decode(t.Context(), frame)
			if err != nil {
				t.Fatal(err)
			}
			supplier, hasSupplier := original["supplier_id"]
			if decoded.SchemaVersion != tc.version || hasSupplier != (tc.version == 2) {
				t.Fatalf("wrong version or original fields: %+v, %+v", decoded, original)
			}
			if tc.supplier == "" {
				if decoded.SupplierID != nil || supplier != nil {
					t.Fatalf("expected no supplier in event, got %+v", original)
				}
			} else if decoded.SupplierID == nil || *decoded.SupplierID != tc.supplier || supplier != tc.supplier {
				t.Fatalf("supplier missing or changed: %+v", original)
			}
		})
	}
}

func TestDecodeRejectsInvalidUTF8InNestedPosition(t *testing.T) {
	registry := srfake.New()
	defer registry.Close()
	if err := Register(t.Context(), registry.URL()); err != nil {
		t.Fatal(err)
	}
	schemas, err := Load(t.Context(), registry.URL())
	if err != nil {
		t.Fatal(err)
	}
	entry := schemas.byType[schemaKey{OrderCreated, 1}]
	header, err := (&sr.ConfluentHeader{}).AppendEncode(nil, entry.id, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := entry.codec.BinaryFromNative(header, map[string]any{
		"event_id": "41b28839-58c2-492e-99f9-41e06b2294a2", "warehouse_id": "W-1",
		"event_type": OrderCreated, "schema_version": int32(1),
		"occurred_at": time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC), "order_id": "O-1",
		"positions": []any{map[string]any{"product_id": "P-\xff", "zone_id": "ZONE-1", "quantity": int64(4)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, original, err := schemas.Decode(t.Context(), frame)
	var permanent *DecodeError
	if !errors.As(err, &permanent) || permanent.Code != "INVALID_ENVELOPE" || original != nil {
		t.Fatalf("invalid UTF-8 should permanently reject the event and preserve raw bytes, got %v, original %+v", err, original)
	}
}

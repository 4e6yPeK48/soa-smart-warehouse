package wms

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr/srfake"

	"soa-smart-warehouse/internal/events"
)

func TestPostWaitsForPublishConfirmation(t *testing.T) {
	registry := srfake.New()
	defer registry.Close()
	if err := events.Register(t.Context(), registry.URL()); err != nil {
		t.Fatal(err)
	}
	schemas, err := events.Load(t.Context(), registry.URL())
	if err != nil {
		t.Fatal(err)
	}

	const input = `{"event_id":"41b28839-58c2-492e-99f9-41e06b2294a2","warehouse_id":"W-1","occurred_at":"2026-04-01T12:00:00Z","event_type":"PRODUCT_RECEIVED","product_id":"P-1","zone_id":"Z-1","quantity":-5}`
	cases := []struct {
		name      string
		input     string
		confirmed bool
		want      int
	}{
		{"accepted", input, true, http.StatusCreated},
		{"unconfirmed", input, false, http.StatusServiceUnavailable},
		{"invalid JSON", "{", false, http.StatusBadRequest},
		{"body exactly at limit", input + strings.Repeat(" ", (64<<10)-len(input)), true, http.StatusCreated},
		{"body exceeds limit", input + strings.Repeat(" ", (64<<10)-len(input)+1), false, http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			published := false
			mux := New(schemas, func(ctx context.Context, record *kgo.Record) (*kgo.Record, error) {
				published = true
				if record.Topic != "warehouse-events" || string(record.Key) != "W-1" {
					t.Fatalf("wrong Kafka routing: %+v", record)
				}
				event, _, err := schemas.Decode(ctx, record.Value)
				if err != nil || event.Quantity != -5 {
					t.Fatalf("expected original quantity in valid Avro, got %+v (%v)", event, err)
				}
				if !tc.confirmed {
					return nil, errors.New("broker unavailable")
				}
				record.Partition = 2
				record.Offset = 37
				return record, nil
			})
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(tc.input)))
			if response.Code != tc.want {
				t.Fatalf("got status %d, want %d: %s", response.Code, tc.want, response.Body)
			}
			if published != (tc.want != http.StatusBadRequest) {
				t.Fatalf("publish called: %t", published)
			}
			if tc.confirmed {
				var ack Ack
				if err := json.Unmarshal(response.Body.Bytes(), &ack); err != nil {
					t.Fatal(err)
				}
				if ack.ID != "41b28839-58c2-492e-99f9-41e06b2294a2" || ack.Partition != 2 || ack.Offset != 37 || ack.SchemaVersion != 2 {
					t.Fatalf("invalid ack: %+v", ack)
				}
			}
		})
	}
}

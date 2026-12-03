package wms

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/events"
)

type Ack struct {
	ID            string `json:"event_id"`
	Partition     int32  `json:"partition"`
	Offset        int64  `json:"offset"`
	SchemaVersion int    `json:"schema_version"`
}

func New(schemas *events.Schemas, publish func(context.Context, *kgo.Record) (*kgo.Record, error)) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/events", func(w http.ResponseWriter, r *http.Request) {
		const maxBodyBytes = 64 << 10
		event, err := events.ReadJSON(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		payload, err := schemas.Encode(event)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
		defer cancel()
		record, err := publish(ctx, &kgo.Record{
			Topic: events.Topic,
			Key:   []byte(event.WarehouseID),
			Value: payload,
		})
		if err != nil {
			slog.Error("Kafka publish not confirmed", "event_id", event.ID, "error", err)
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Kafka publish not confirmed"})
			return
		}
		writeJSON(w, http.StatusCreated, Ack{
			ID: event.ID, Partition: record.Partition, Offset: record.Offset, SchemaVersion: event.SchemaVersion,
		})
	})
	return mux
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

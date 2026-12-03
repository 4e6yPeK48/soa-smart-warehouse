package cqlstore

import (
	"context"
	"encoding/json"
	"fmt"

	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/inventory"
)

type Journal struct {
	Plan      *inventory.Plan
	Confirmed bool
	Result    string
}

func (s *Store) Journal(ctx context.Context, warehouseID, eventID string) (Journal, error) {
	var entry Journal
	var payload string
	err := s.query(`SELECT mutation_plan, confirmed, result FROM events_by_id
		WHERE warehouse_id = ? AND event_id = ?`, warehouseID, eventID).
		ScanContext(ctx, &payload, &entry.Confirmed, &entry.Result)
	if err != nil {
		return Journal{}, ignoreNotFound(err)
	}
	if payload != "" {
		entry.Plan = new(inventory.Plan)
		if err := json.Unmarshal([]byte(payload), entry.Plan); err != nil {
			return Journal{}, fmt.Errorf("decode mutation plan for event %q: %w", eventID, err)
		}
	}
	return entry, nil
}

func (s *Store) Prepare(ctx context.Context, plan inventory.Plan) error {
	payload, err := json.Marshal(plan)
	if err != nil {
		return fmt.Errorf("encode mutation plan for event %q: %w", plan.Event.ID, err)
	}
	e := plan.Event
	return s.query(`UPDATE events_by_id SET event_type = ?, occurred_at = ?, schema_version = ?,
		source_partition = ?, source_offset = ?, mutation_plan = ?
		WHERE warehouse_id = ? AND event_id = ?`,
		e.Type, e.OccurredAt, e.SchemaVersion, plan.Partition, plan.Offset, string(payload),
		e.WarehouseID, e.ID).ExecContext(ctx)
}

func (s *Store) Confirm(ctx context.Context, warehouseID, eventID string) error {
	return s.query(`UPDATE events_by_id SET confirmed = true WHERE warehouse_id = ? AND event_id = ?`,
		warehouseID, eventID).ExecContext(ctx)
}

func (s *Store) RecordResult(ctx context.Context, e events.Event, partition int32, offset int64, result string) error {
	return s.query(`UPDATE events_by_id SET event_type = ?, occurred_at = ?, schema_version = ?,
		source_partition = ?, source_offset = ?, result = ?, confirmed = true
		WHERE warehouse_id = ? AND event_id = ?`,
		e.Type, e.OccurredAt, e.SchemaVersion, partition, offset, result, e.WarehouseID, e.ID).ExecContext(ctx)
}

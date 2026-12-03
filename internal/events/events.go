package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ProductReceived  = "PRODUCT_RECEIVED"
	ProductShipped   = "PRODUCT_SHIPPED"
	ProductMoved     = "PRODUCT_MOVED"
	ProductReserved  = "PRODUCT_RESERVED"
	ProductReleased  = "PRODUCT_RELEASED"
	InventoryCounted = "INVENTORY_COUNTED"
	OrderCreated     = "ORDER_CREATED"
	OrderCompleted   = "ORDER_COMPLETED"

	Topic      = "warehouse-events"
	DLQTopic   = "warehouse-events-dlq"
	Group      = "warehouse-state-consumer"
	Partitions = 3
)

var Types = []string{
	ProductReceived, ProductShipped, ProductMoved, ProductReserved,
	ProductReleased, InventoryCounted, OrderCreated, OrderCompleted,
}

var (
	uuidPattern      = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	timestampPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,3})?(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$`)
)

type Event struct {
	ID              string     `json:"event_id"`
	WarehouseID     string     `json:"warehouse_id"`
	Type            string     `json:"event_type"`
	OccurredAt      time.Time  `json:"occurred_at"`
	SchemaVersion   int        `json:"schema_version"`
	ProductID       string     `json:"product_id,omitempty"`
	ZoneID          string     `json:"zone_id,omitempty"`
	FromZoneID      string     `json:"from_zone_id,omitempty"`
	ToZoneID        string     `json:"to_zone_id,omitempty"`
	Quantity        int64      `json:"quantity,omitempty"`
	CountedQuantity int64      `json:"counted_quantity,omitempty"`
	SupplierID      *string    `json:"supplier_id,omitempty"`
	OrderID         string     `json:"order_id,omitempty"`
	Positions       []Position `json:"positions,omitempty"`
}

type Position struct {
	ProductID string `json:"product_id"`
	ZoneID    string `json:"zone_id"`
	Quantity  int64  `json:"quantity"`
}

func ReadJSON(body io.Reader) (Event, error) {
	var raw json.RawMessage
	decoder := json.NewDecoder(body)
	if err := decoder.Decode(&raw); err != nil {
		return Event{}, err
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return Event{}, errors.New("expected one JSON event")
	}

	if !utf8.Valid(raw) {
		return Event{}, errors.New("event JSON must use valid UTF-8")
	}
	var event Event
	if err := json.Unmarshal(raw, &event); err != nil {
		return Event{}, err
	}
	spec, ok := specifications[event.Type]
	if !ok {
		return Event{}, errors.New("unknown event_type")
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return Event{}, err
	}
	if _, ok := fields["schema_version"]; !ok {
		event.SchemaVersion = defaultSchemaVersion(event.Type)
		fields["schema_version"] = json.RawMessage(strconv.Itoa(event.SchemaVersion))
	}
	if event.hasSupplierField() {
		delete(fields, "supplier_id")
	}
	if err := checkFields(fields, envelopeFields, spec.fields); err != nil {
		return Event{}, err
	}

	var timestamp string
	if err := json.Unmarshal(fields["occurred_at"], &timestamp); err != nil {
		return Event{}, err
	}
	if !timestampPattern.MatchString(timestamp) {
		return Event{}, errors.New("occurred_at must use RFC 3339 with at most three fractional digits")
	}
	if event.Type == OrderCreated {
		var positions []map[string]json.RawMessage
		if err := json.Unmarshal(fields["positions"], &positions); err != nil {
			return Event{}, err
		}
		for i, position := range positions {
			if err := checkFields(position, productQuantityFields); err != nil {
				return Event{}, fmt.Errorf("positions[%d]: %w", i, err)
			}
		}
	}

	event.ID = strings.ToLower(event.ID)
	event.OccurredAt = event.OccurredAt.UTC()
	return event, event.validate()
}

func checkFields(input map[string]json.RawMessage, groups ...[]avroField) error {
	required := make(map[string]bool)
	for _, fields := range groups {
		for _, field := range fields {
			required[field.Name] = true
			value, ok := input[field.Name]
			if !ok || string(value) == "null" {
				return fmt.Errorf("%s is required", field.Name)
			}
		}
	}
	for name := range input {
		if !required[name] {
			return fmt.Errorf("unexpected field %s", name)
		}
	}
	return nil
}

func (e Event) validate() error {
	if !uuidPattern.MatchString(e.ID) {
		return errors.New("event_id must be a UUID")
	}
	if e.OccurredAt.IsZero() || e.OccurredAt.Year() < 0 || e.OccurredAt.Year() > 9999 || e.OccurredAt.Nanosecond()%int(time.Millisecond) != 0 {
		return errors.New("occurred_at must be a timestamp with at most millisecond precision")
	}
	spec, ok := specifications[e.Type]
	if !ok {
		return errors.New("unknown event_type")
	}
	if e.SchemaVersion < 1 || e.SchemaVersion > defaultSchemaVersion(e.Type) {
		return fmt.Errorf("unsupported schema_version %d for %s", e.SchemaVersion, e.Type)
	}
	if e.SupplierID != nil {
		if !e.hasSupplierField() {
			return fmt.Errorf("supplier_id is unsupported for %s version %d", e.Type, e.SchemaVersion)
		}
		if err := checkID("supplier_id", *e.SupplierID); err != nil {
			return err
		}
	}
	if err := checkID("warehouse_id", e.WarehouseID); err != nil {
		return err
	}

	fields := e.fields()
	for _, field := range spec.fields {
		if field.Type == "string" {
			if err := checkID(field.Name, fields[field.Name].(string)); err != nil {
				return err
			}
		}
	}
	for i, position := range e.Positions {
		if err := checkID("product_id", position.ProductID); err != nil {
			return fmt.Errorf("positions[%d]: %w", i, err)
		}
		if err := checkID("zone_id", position.ZoneID); err != nil {
			return fmt.Errorf("positions[%d]: %w", i, err)
		}
	}
	return nil
}

func checkID(field, id string) error {
	if !utf8.ValidString(id) {
		return fmt.Errorf("%s must use valid UTF-8", field)
	}
	if strings.TrimSpace(id) == "" || len(id) > 64 {
		return fmt.Errorf("%s must be nonempty and contain at most 64 bytes", field)
	}
	return nil
}

func defaultSchemaVersion(eventType string) int {
	if eventType == ProductReceived {
		return 2
	}
	return 1
}

func (e Event) hasSupplierField() bool {
	return e.Type == ProductReceived && e.SchemaVersion == 2
}

func (e Event) fields() map[string]any {
	fields := map[string]any{
		"event_id":       e.ID,
		"warehouse_id":   e.WarehouseID,
		"event_type":     e.Type,
		"occurred_at":    e.OccurredAt.UTC(),
		"schema_version": e.SchemaVersion,
	}
	switch e.Type {
	case ProductReceived, ProductShipped, ProductReserved, ProductReleased:
		fields["product_id"] = e.ProductID
		fields["zone_id"] = e.ZoneID
		fields["quantity"] = e.Quantity
	case ProductMoved:
		fields["product_id"] = e.ProductID
		fields["from_zone_id"] = e.FromZoneID
		fields["to_zone_id"] = e.ToZoneID
		fields["quantity"] = e.Quantity
	case InventoryCounted:
		fields["product_id"] = e.ProductID
		fields["zone_id"] = e.ZoneID
		fields["counted_quantity"] = e.CountedQuantity
	case OrderCreated:
		fields["order_id"] = e.OrderID
		positions := make([]any, 0, len(e.Positions))
		for _, position := range e.Positions {
			positions = append(positions, map[string]any{
				"product_id": position.ProductID,
				"zone_id":    position.ZoneID,
				"quantity":   position.Quantity,
			})
		}
		fields["positions"] = positions
	case OrderCompleted:
		fields["order_id"] = e.OrderID
	}
	if e.hasSupplierField() || e.SupplierID != nil {
		fields["supplier_id"] = nil
		if e.SupplierID != nil {
			fields["supplier_id"] = *e.SupplierID
		}
	}
	return fields
}

// MarshalJSON retains required quantity fields even when their value is zero.
func (e Event) MarshalJSON() ([]byte, error) {
	if e.SchemaVersion == 0 {
		e.SchemaVersion = defaultSchemaVersion(e.Type)
	}
	return json.Marshal(e.fields())
}

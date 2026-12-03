package events

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/linkedin/goavro/v2"
	"github.com/twmb/franz-go/pkg/sr"
)

const namespace = "warehouse.events"

//go:embed product-received-v2.avsc
var productReceivedV2Schema string

type avroField struct {
	Name string `json:"name"`
	Type any    `json:"type"`
}

type avroRecord struct {
	Type      string      `json:"type"`
	Name      string      `json:"name"`
	Namespace string      `json:"namespace,omitempty"`
	Fields    []avroField `json:"fields"`
}

type eventSpec struct {
	name   string
	fields []avroField
}

var (
	envelopeFields = []avroField{
		{"event_id", "string"},
		{"warehouse_id", "string"},
		{"event_type", "string"},
		{"occurred_at", map[string]string{"type": "long", "logicalType": "timestamp-millis"}},
		{"schema_version", "int"},
	}
	productQuantityFields = []avroField{{"product_id", "string"}, {"zone_id", "string"}, {"quantity", "long"}}
	specifications        = map[string]eventSpec{
		ProductReceived: {"ProductReceived", productQuantityFields},
		ProductShipped:  {"ProductShipped", productQuantityFields},
		ProductMoved: {"ProductMoved", []avroField{
			{"product_id", "string"}, {"from_zone_id", "string"}, {"to_zone_id", "string"}, {"quantity", "long"},
		}},
		ProductReserved: {"ProductReserved", productQuantityFields},
		ProductReleased: {"ProductReleased", productQuantityFields},
		InventoryCounted: {"InventoryCounted", []avroField{
			{"product_id", "string"}, {"zone_id", "string"}, {"counted_quantity", "long"},
		}},
		OrderCreated: {"OrderCreated", []avroField{
			{"order_id", "string"},
			{"positions", map[string]any{
				"type": "array", "items": avroRecord{Type: "record", Name: "OrderPosition", Fields: productQuantityFields},
			}},
		}},
		OrderCompleted: {"OrderCompleted", []avroField{{"order_id", "string"}}},
	}
)

func (s eventSpec) subject() string {
	return Topic + "-" + namespace + "." + s.name
}

func (s eventSpec) schema(version int) (sr.Schema, error) {
	if version == 2 && s.name == "ProductReceived" {
		return sr.Schema{Type: sr.TypeAvro, Schema: productReceivedV2Schema}, nil
	}
	fields := append(make([]avroField, 0, len(envelopeFields)+len(s.fields)), envelopeFields...)
	fields = append(fields, s.fields...)
	data, err := json.Marshal(avroRecord{Type: "record", Name: s.name, Namespace: namespace, Fields: fields})
	return sr.Schema{Type: sr.TypeAvro, Schema: string(data)}, err
}

type schemaKey struct {
	eventType string
	version   int
}

type eventCodec struct {
	key   schemaKey
	id    int
	codec *goavro.Codec
}

type Schemas struct {
	registry *sr.Client
	byType   map[schemaKey]eventCodec
	byID     map[int]eventCodec
}

// DecodeError identifies a record that cannot be processed by retrying it.
type DecodeError struct {
	Code string
	Err  error
}

func (e *DecodeError) Error() string { return e.Err.Error() }
func (e *DecodeError) Unwrap() error { return e.Err }

func registryClient(url string) (*sr.Client, error) {
	if strings.TrimSpace(url) == "" {
		return nil, errors.New("Schema Registry URL is required")
	}
	return sr.NewClient(sr.URLs(url))
}

func Register(ctx context.Context, registryURL string) error {
	registry, err := registryClient(registryURL)
	if err != nil {
		return err
	}
	for _, eventType := range Types {
		spec := specifications[eventType]
		subject := spec.subject()
		compatibility := registry.SetCompatibility(ctx, sr.SetCompatibility{Level: sr.CompatBackward}, subject)[0]
		if compatibility.Err != nil {
			return fmt.Errorf("set compatibility for %s: %w", subject, compatibility.Err)
		}
		for version := 1; version <= defaultSchemaVersion(eventType); version++ {
			definition, err := spec.schema(version)
			if err != nil {
				return err
			}
			if _, err := registry.RegisterSchema(ctx, subject, definition, -1, -1); err != nil {
				return fmt.Errorf("register %s version %d: %w", subject, version, err)
			}
		}
	}
	return nil
}

func Load(ctx context.Context, registryURL string) (*Schemas, error) {
	registry, err := registryClient(registryURL)
	if err != nil {
		return nil, err
	}
	schemas := &Schemas{
		registry: registry,
		byType:   make(map[schemaKey]eventCodec),
		byID:     make(map[int]eventCodec),
	}
	for _, eventType := range Types {
		spec := specifications[eventType]
		subject := spec.subject()
		for version := 1; version <= defaultSchemaVersion(eventType); version++ {
			definition, err := spec.schema(version)
			if err != nil {
				return nil, err
			}
			registered, err := registry.LookupSchema(ctx, subject, definition)
			if err != nil {
				return nil, fmt.Errorf("look up %s version %d: %w", subject, version, err)
			}
			if registered.Version != version || registered.ID <= 0 {
				return nil, fmt.Errorf("expected %s version %d with a positive schema ID, got version %d and ID %d", subject, version, registered.Version, registered.ID)
			}
			codec, err := goavro.NewCodec(definition.Schema)
			if err != nil {
				return nil, fmt.Errorf("compile %s version %d: %w", subject, version, err)
			}
			key := schemaKey{eventType: eventType, version: version}
			entry := eventCodec{key: key, id: registered.ID, codec: codec}
			schemas.byType[key] = entry
			schemas.byID[entry.id] = entry
		}
	}
	return schemas, nil
}

func (s *Schemas) Encode(event Event) ([]byte, error) {
	if err := event.validate(); err != nil {
		return nil, err
	}
	entry := s.byType[schemaKey{eventType: event.Type, version: event.SchemaVersion}]
	header, err := (&sr.ConfluentHeader{}).AppendEncode(nil, entry.id, nil)
	if err != nil {
		return nil, err
	}
	fields := event.fields()
	if event.hasSupplierField() && event.SupplierID != nil {
		fields["supplier_id"] = goavro.Union("string", *event.SupplierID)
	}
	return entry.codec.BinaryFromNative(header, fields)
}

func (s *Schemas) Decode(ctx context.Context, data []byte) (Event, map[string]any, error) {
	id, body, err := (&sr.ConfluentHeader{}).DecodeID(data)
	if err != nil {
		return Event{}, nil, &DecodeError{Code: "INVALID_AVRO", Err: err}
	}
	// The wire reader returns an unsigned ID, but Registry accepts positive Java integers.
	if id <= 0 || id > math.MaxInt32 {
		return Event{}, nil, &DecodeError{Code: "INVALID_AVRO", Err: fmt.Errorf("schema ID %d is outside the Registry range", id)}
	}
	entry, ok := s.byID[id]
	if !ok {
		if _, err := s.registry.SchemaByID(ctx, id); err != nil {
			var response *sr.ResponseError
			if !errors.As(err, &response) || response.ErrorCode != sr.ErrSchemaNotFound.Code {
				return Event{}, nil, fmt.Errorf("look up schema ID %d: %w", id, err)
			}
		}
		return Event{}, nil, &DecodeError{Code: "UNSUPPORTED_SCHEMA", Err: fmt.Errorf("unsupported schema ID %d", id)}
	}

	native, trailing, err := entry.codec.NativeFromBinary(body)
	if err != nil {
		return Event{}, nil, &DecodeError{Code: "INVALID_AVRO", Err: err}
	}
	if len(trailing) != 0 {
		return Event{}, nil, &DecodeError{Code: "INVALID_AVRO", Err: errors.New("unexpected bytes after Avro event")}
	}
	original := native.(map[string]any)
	if !validNativeUTF8(original) {
		return Event{}, nil, &DecodeError{Code: "INVALID_ENVELOPE", Err: errors.New("Avro strings must use valid UTF-8")}
	}
	if supplier, ok := original["supplier_id"].(map[string]any); ok {
		original["supplier_id"] = supplier["string"]
	}
	raw, err := json.Marshal(original)
	if err != nil {
		// The DLQ can preserve the raw frame if the original cannot be serialized.
		return Event{}, nil, &DecodeError{Code: "INVALID_ENVELOPE", Err: err}
	}
	var event Event
	if err := json.Unmarshal(raw, &event); err != nil {
		return Event{}, original, &DecodeError{Code: "INVALID_ENVELOPE", Err: err}
	}
	if event.Type != entry.key.eventType || event.SchemaVersion != entry.key.version {
		err := fmt.Errorf("schema ID %d requires event_type %s and schema_version %d", id, entry.key.eventType, entry.key.version)
		return Event{}, original, &DecodeError{Code: "INVALID_ENVELOPE", Err: err}
	}
	event.ID = strings.ToLower(event.ID)
	event.OccurredAt = event.OccurredAt.UTC()
	if err := event.validate(); err != nil {
		return event, original, &DecodeError{Code: "INVALID_ENVELOPE", Err: err}
	}
	return event, original, nil
}

func validNativeUTF8(value any) bool {
	switch value := value.(type) {
	case string:
		return utf8.ValidString(value)
	case []any:
		for _, element := range value {
			if !validNativeUTF8(element) {
				return false
			}
		}
	case map[string]any:
		for _, field := range value {
			if !validNativeUTF8(field) {
				return false
			}
		}
	}
	return true
}

package cqlstore

import (
	"slices"
	"strings"
	"testing"

	"github.com/apache/cassandra-gocql-driver/v2"

	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/inventory"
)

func TestAppendMutationsPreservesAbsoluteQuantities(t *testing.T) {
	batch := &gocql.Batch{}
	plan := inventory.Plan{
		Event:  events.Event{WarehouseID: "warehouse-1"},
		Offset: 42,
		Stocks: []inventory.StockChange{{
			Key:   inventory.Key{ProductID: "product-1", ZoneID: "zone-1"},
			Stock: inventory.Stock{Available: 4, Reserved: 3, ReservedForOrders: 2},
		}},
		Products: []inventory.ProductChange{{
			ProductID: "product-1",
			Totals:    inventory.Totals{Available: 12, Reserved: 7},
		}},
	}
	if err := appendMutations(batch, plan); err != nil {
		t.Fatal(err)
	}
	for _, projection := range []struct {
		table string
		args  []any
	}{
		{"inventory_by_product_zone", []any{int64(4), int64(3), int64(2), "warehouse-1", "product-1", "zone-1"}},
		{"inventory_by_product", []any{int64(4), int64(3), "warehouse-1", "product-1", "zone-1"}},
		{"inventory_by_zone", []any{int64(4), int64(3), "warehouse-1", "zone-1", "product-1"}},
	} {
		found := slices.ContainsFunc(batch.Entries, func(entry gocql.BatchEntry) bool {
			return strings.HasPrefix(strings.Join(strings.Fields(entry.Stmt), " "), "UPDATE "+projection.table+" ") &&
				slices.Equal(entry.Args, projection.args)
		})
		if !found {
			t.Errorf("missing absolute values for %s", projection.table)
		}
	}
	if got, want := Timestamp(plan.Offset), int64(1_700_000_000_000_042); got != want {
		t.Errorf("write timestamp = %d, want %d", got, want)
	}
}

func TestAppendMutationsPreservesOptionalSupplier(t *testing.T) {
	supplier := "supplier-1"
	for _, value := range []*string{nil, &supplier} {
		plan := inventory.Plan{Event: events.Event{
			ID: "ab5ccfeb-fae9-461b-8340-b080620e447a", WarehouseID: "warehouse-1", SupplierID: value,
		}}
		batch := &gocql.Batch{}
		if err := appendMutations(batch, plan); err != nil {
			t.Fatal(err)
		}
		if len(batch.Entries) != 1 {
			t.Fatalf("journal-only plan wrote %d statements", len(batch.Entries))
		}
		entry := batch.Entries[0]
		if got, want := strings.Contains(entry.Stmt, "supplier_id"), value != nil; got != want {
			t.Errorf("sets supplier_id = %t, want %t", got, want)
		}
		if value != nil && !slices.Contains(entry.Args, any(supplier)) {
			t.Errorf("missing supplier ID in %v", entry.Args)
		}
	}
}

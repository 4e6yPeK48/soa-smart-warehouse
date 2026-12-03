package cqlstore

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/apache/cassandra-gocql-driver/v2"

	"soa-smart-warehouse/internal/inventory"
)

func Timestamp(offset int64) int64 {
	return 1_700_000_000_000_000 + offset
}

func (s *Store) Apply(ctx context.Context, plan inventory.Plan) error {
	batch := s.Session.Batch(gocql.LoggedBatch).Consistency(gocql.Quorum).WithTimestamp(Timestamp(plan.Offset))
	if err := appendMutations(batch, plan); err != nil {
		return err
	}
	return batch.ExecContext(ctx)
}

func appendMutations(batch *gocql.Batch, plan inventory.Plan) error {
	e := plan.Event
	for _, change := range plan.Stocks {
		key, stock := change.Key, change.Stock
		batch.Query(`UPDATE inventory_by_product_zone
			SET available_quantity = ?, reserved_quantity = ?, reserved_for_orders = ?
			WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`,
			stock.Available, stock.Reserved, stock.ReservedForOrders, e.WarehouseID, key.ProductID, key.ZoneID)
		batch.Query(`UPDATE inventory_by_product SET available_quantity = ?, reserved_quantity = ?
			WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`,
			stock.Available, stock.Reserved, e.WarehouseID, key.ProductID, key.ZoneID)
		batch.Query(`UPDATE inventory_by_zone SET available_quantity = ?, reserved_quantity = ?
			WHERE warehouse_id = ? AND zone_id = ? AND product_id = ?`,
			stock.Available, stock.Reserved, e.WarehouseID, key.ZoneID, key.ProductID)
	}
	for _, change := range plan.Products {
		totals := change.Totals
		batch.Query(`UPDATE inventory_by_product
			SET total_available = ?, total_reserved = ?, last_event_at = ?, last_event_offset = ?
			WHERE warehouse_id = ? AND product_id = ?`,
			totals.Available, totals.Reserved, totals.Mark.At, totals.Mark.Offset, e.WarehouseID, change.ProductID)
	}
	if order := plan.Order; order != nil {
		positions, err := json.Marshal(order.Positions)
		if err != nil {
			return fmt.Errorf("encode positions for order %q: %w", order.ID, err)
		}
		batch.Query(`UPDATE orders_by_id SET status = ?, positions = ?, last_event_at = ?, last_event_offset = ?
			WHERE warehouse_id = ? AND order_id = ?`,
			order.Status, string(positions), order.Mark.At, order.Mark.Offset, e.WarehouseID, order.ID)
	}
	if e.SupplierID != nil {
		batch.Query(`UPDATE events_by_id SET result = 'applied', supplier_id = ?
			WHERE warehouse_id = ? AND event_id = ?`, *e.SupplierID, e.WarehouseID, e.ID)
	} else {
		batch.Query(`UPDATE events_by_id SET result = 'applied'
			WHERE warehouse_id = ? AND event_id = ?`, e.WarehouseID, e.ID)
	}
	return nil
}

package cqlstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/apache/cassandra-gocql-driver/v2"

	"soa-smart-warehouse/internal/inventory"
)

func (s *Store) Stock(ctx context.Context, warehouseID string, key inventory.Key) (inventory.Stock, error) {
	var stock inventory.Stock
	err := s.query(`SELECT available_quantity, reserved_quantity, reserved_for_orders
		FROM inventory_by_product_zone WHERE warehouse_id = ? AND product_id = ? AND zone_id = ?`,
		warehouseID, key.ProductID, key.ZoneID).
		ScanContext(ctx, &stock.Available, &stock.Reserved, &stock.ReservedForOrders)
	return stock, ignoreNotFound(err)
}

func (s *Store) Totals(ctx context.Context, warehouseID, productID string) (inventory.Totals, error) {
	var totals inventory.Totals
	err := s.query(`SELECT total_available, total_reserved, last_event_at, last_event_offset
		FROM inventory_by_product WHERE warehouse_id = ? AND product_id = ? LIMIT 1`,
		warehouseID, productID).
		ScanContext(ctx, &totals.Available, &totals.Reserved, &totals.Mark.At, &totals.Mark.Offset)
	return totals, ignoreNotFound(err)
}

func (s *Store) Order(ctx context.Context, warehouseID, orderID string) (*inventory.Order, error) {
	order := &inventory.Order{ID: orderID}
	var positions string
	err := s.query(`SELECT status, positions, last_event_at, last_event_offset
		FROM orders_by_id WHERE warehouse_id = ? AND order_id = ?`, warehouseID, orderID).
		ScanContext(ctx, &order.Status, &positions, &order.Mark.At, &order.Mark.Offset)
	if err != nil {
		return nil, ignoreNotFound(err)
	}
	if err := json.Unmarshal([]byte(positions), &order.Positions); err != nil {
		return nil, fmt.Errorf("decode positions for order %q: %w", orderID, err)
	}
	return order, nil
}

func (s *Store) Ping(ctx context.Context) error {
	var warehouseID string
	err := s.query(`SELECT warehouse_id FROM inventory_by_product
		WHERE warehouse_id = ? AND product_id = ? LIMIT 1`, "_health", "_health").ScanContext(ctx, &warehouseID)
	return ignoreNotFound(err)
}

func (s *Store) query(statement string, args ...any) *gocql.Query {
	return s.Session.Query(statement, args...).Consistency(gocql.Quorum)
}

func ignoreNotFound(err error) error {
	if errors.Is(err, gocql.ErrNotFound) {
		return nil
	}
	return err
}

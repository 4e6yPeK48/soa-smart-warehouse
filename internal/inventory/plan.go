package inventory

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"soa-smart-warehouse/internal/events"
)

type stockOperation struct {
	key      Key
	quantity int64
}

// PlanEvent reads the current warehouse state and builds the complete set of
// changes for an event. Rejected and stale events have no changes to apply.
func PlanEvent(ctx context.Context, reader Reader, event events.Event, partition int32, offset int64) (Plan, error) {
	if strings.TrimSpace(event.WarehouseID) == "" || event.OccurredAt.IsZero() {
		return Plan{}, validationError("warehouse_id and occurred_at are required")
	}
	mark := Mark{At: event.OccurredAt.UTC().Truncate(time.Millisecond), Offset: offset}
	var existing *Order
	if event.Type == events.OrderCreated || event.Type == events.OrderCompleted {
		if strings.TrimSpace(event.OrderID) == "" {
			return Plan{}, validationError("order_id is required")
		}
		var err error
		existing, err = reader.Order(ctx, event.WarehouseID, event.OrderID)
		if err != nil {
			return Plan{}, err
		}
		if existing != nil && mark.staleAgainst(existing.Mark) {
			return Plan{}, ErrStale
		}
	}

	operations, err := eventOperations(event, existing)
	if err != nil {
		return Plan{}, err
	}
	plan := Plan{Event: event, Partition: partition, Offset: offset}
	productIndex := make(map[string]int, len(operations))
	for _, operation := range operations {
		product := operation.key.ProductID
		if _, found := productIndex[product]; found {
			continue
		}
		totals, err := reader.Totals(ctx, event.WarehouseID, product)
		if err != nil {
			return Plan{}, err
		}
		if mark.staleAgainst(totals.Mark) {
			return Plan{}, ErrStale
		}
		totals.Mark = mark
		productIndex[product] = len(plan.Products)
		plan.Products = append(plan.Products, ProductChange{ProductID: product, Totals: totals})
	}

	switch event.Type {
	case events.OrderCreated:
		if existing != nil {
			return Plan{}, &Reject{Code: "ORDER_ALREADY_EXISTS", Message: "order already exists"}
		}
		order := &Order{ID: event.OrderID, Status: OrderCreated, Mark: mark}
		for _, operation := range operations {
			order.Positions = append(order.Positions, events.Position{
				ProductID: operation.key.ProductID,
				ZoneID:    operation.key.ZoneID,
				Quantity:  operation.quantity,
			})
		}
		plan.Order = order
	case events.OrderCompleted:
		if existing.Status != OrderCreated {
			return Plan{}, &Reject{Code: "ORDER_NOT_CREATED", Message: "only a created order can be completed"}
		}
		order := *existing
		order.Status, order.Mark = OrderCompleted, mark
		plan.Order = &order
	}

	for _, operation := range operations {
		stock, err := reader.Stock(ctx, event.WarehouseID, operation.key)
		if err != nil {
			return Plan{}, err
		}
		delta, err := stockDelta(stock, event.Type, operation)
		if err != nil {
			return Plan{}, err
		}
		stock, err = applyDelta(stock, delta)
		if err != nil {
			return Plan{}, err
		}
		plan.Stocks = append(plan.Stocks, StockChange{Key: operation.key, Stock: stock})

		if event.Type == events.ProductMoved {
			continue // Moving stock between zones keeps warehouse totals unchanged.
		}
		totals := &plan.Products[productIndex[operation.key.ProductID]].Totals
		totals.Available, err = adjustBalance(totals.Available, delta.Available)
		if err != nil {
			return Plan{}, err
		}
		totals.Reserved, err = adjustBalance(totals.Reserved, delta.Reserved)
		if err != nil {
			return Plan{}, err
		}
	}
	return plan, nil
}

func (m Mark) staleAgainst(previous Mark) bool {
	if previous.At.IsZero() {
		return false
	}
	at, previousAt := m.At.UnixMilli(), previous.At.UnixMilli()
	return at < previousAt || (at == previousAt && m.Offset <= previous.Offset)
}

func eventOperations(event events.Event, order *Order) ([]stockOperation, error) {
	switch event.Type {
	case events.OrderCreated:
		return positionOperations(event.Positions)
	case events.OrderCompleted:
		if order == nil {
			return nil, &Reject{Code: "ORDER_NOT_FOUND", Message: "order does not exist"}
		}
		return positionOperations(order.Positions)
	case events.ProductMoved:
		if strings.TrimSpace(event.ProductID) == "" || strings.TrimSpace(event.FromZoneID) == "" || strings.TrimSpace(event.ToZoneID) == "" {
			return nil, validationError("product_id, from_zone_id and to_zone_id are required")
		}
		if event.FromZoneID == event.ToZoneID {
			return nil, validationError("move zones must differ")
		}
		if event.Quantity <= 0 {
			return nil, validationError("quantity must be positive")
		}
		return []stockOperation{
			{key: Key{ProductID: event.ProductID, ZoneID: event.FromZoneID}, quantity: -event.Quantity},
			{key: Key{ProductID: event.ProductID, ZoneID: event.ToZoneID}, quantity: event.Quantity},
		}, nil
	case events.InventoryCounted:
		if strings.TrimSpace(event.ProductID) == "" || strings.TrimSpace(event.ZoneID) == "" {
			return nil, validationError("product_id and zone_id are required")
		}
		if event.CountedQuantity < 0 {
			return nil, validationError("counted_quantity must be non-negative")
		}
		return []stockOperation{{key: Key{ProductID: event.ProductID, ZoneID: event.ZoneID}, quantity: event.CountedQuantity}}, nil
	case events.ProductReceived, events.ProductShipped, events.ProductReserved, events.ProductReleased:
		if strings.TrimSpace(event.ProductID) == "" || strings.TrimSpace(event.ZoneID) == "" {
			return nil, validationError("product_id and zone_id are required")
		}
		if event.Quantity <= 0 {
			return nil, validationError("quantity must be positive")
		}
		return []stockOperation{{key: Key{ProductID: event.ProductID, ZoneID: event.ZoneID}, quantity: event.Quantity}}, nil
	default:
		return nil, validationError("unknown event type")
	}
}

func positionOperations(positions []events.Position) ([]stockOperation, error) {
	if len(positions) == 0 || len(positions) > 16 {
		return nil, validationError("order must contain 1 to 16 positions")
	}
	operations := make([]stockOperation, 0, len(positions))
	index := make(map[Key]int, len(positions))
	for _, position := range positions {
		if strings.TrimSpace(position.ProductID) == "" || strings.TrimSpace(position.ZoneID) == "" || position.Quantity <= 0 {
			return nil, validationError("order position requires product_id, zone_id and positive quantity")
		}
		key := Key{ProductID: position.ProductID, ZoneID: position.ZoneID}
		if i, ok := index[key]; ok {
			var err error
			operations[i].quantity, err = adjustBalance(operations[i].quantity, position.Quantity)
			if err != nil {
				return nil, err
			}
			continue
		}
		index[key] = len(operations)
		operations = append(operations, stockOperation{key: key, quantity: position.Quantity})
	}
	return operations, nil
}

func stockDelta(stock Stock, eventType string, operation stockOperation) (Stock, error) {
	quantity := operation.quantity
	var delta Stock
	switch eventType {
	case events.ProductReceived, events.ProductMoved:
		delta.Available = quantity
	case events.ProductShipped:
		delta.Available = -quantity
	case events.ProductReserved:
		delta = Stock{Available: -quantity, Reserved: quantity}
	case events.ProductReleased:
		if quantity > stock.Reserved-stock.ReservedForOrders {
			return Stock{}, &Reject{Code: "INSUFFICIENT_RESERVED", Message: stockMessage("insufficient non-order reserved stock", operation.key)}
		}
		delta = Stock{Available: quantity, Reserved: -quantity}
	case events.InventoryCounted:
		delta.Available = quantity - stock.Available
	case events.OrderCreated:
		delta = Stock{Available: -quantity, Reserved: quantity, ReservedForOrders: quantity}
	case events.OrderCompleted:
		if quantity > stock.ReservedForOrders {
			return Stock{}, &Reject{Code: "INSUFFICIENT_RESERVED", Message: stockMessage("insufficient order reserved stock", operation.key)}
		}
		delta = Stock{Reserved: -quantity, ReservedForOrders: -quantity}
	}
	if delta.Available < -stock.Available {
		return Stock{}, &Reject{Code: "INSUFFICIENT_AVAILABLE", Message: stockMessage("insufficient available stock", operation.key)}
	}
	return delta, nil
}

func applyDelta(stock, delta Stock) (Stock, error) {
	var err error
	stock.Available, err = adjustBalance(stock.Available, delta.Available)
	if err != nil {
		return Stock{}, err
	}
	stock.Reserved, err = adjustBalance(stock.Reserved, delta.Reserved)
	if err != nil {
		return Stock{}, err
	}
	stock.ReservedForOrders, err = adjustBalance(stock.ReservedForOrders, delta.ReservedForOrders)
	if err != nil {
		return Stock{}, err
	}
	return stock, nil
}

func adjustBalance(balance, delta int64) (int64, error) {
	if delta < -balance || delta > math.MaxInt64-balance {
		return 0, validationError("quantity outside supported range")
	}
	return balance + delta, nil
}

func validationError(message string) *Reject {
	return &Reject{Code: "VALIDATION_ERROR", Message: message}
}

func stockMessage(message string, key Key) string {
	return fmt.Sprintf("%s for product %s in zone %s", message, key.ProductID, key.ZoneID)
}

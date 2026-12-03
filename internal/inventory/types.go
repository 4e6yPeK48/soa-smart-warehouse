package inventory

import (
	"context"
	"errors"
	"time"

	"soa-smart-warehouse/internal/events"
)

type Key struct {
	ProductID string
	ZoneID    string
}

type Stock struct {
	Available         int64
	Reserved          int64
	ReservedForOrders int64
}

type Mark struct {
	At     time.Time
	Offset int64
}

type Totals struct {
	Available int64
	Reserved  int64
	Mark      Mark
}

const (
	OrderCreated   = "CREATED"
	OrderCompleted = "COMPLETED"
)

type Order struct {
	ID        string
	Status    string
	Positions []events.Position
	Mark      Mark
}

type Reader interface {
	Stock(ctx context.Context, warehouseID string, key Key) (Stock, error)
	Totals(ctx context.Context, warehouseID, productID string) (Totals, error)
	Order(ctx context.Context, warehouseID, orderID string) (*Order, error)
}

type StockChange struct {
	Key   Key
	Stock Stock
}

type ProductChange struct {
	ProductID string
	Totals    Totals
}

type Plan struct {
	Event     events.Event
	Partition int32
	Offset    int64
	Stocks    []StockChange
	Products  []ProductChange
	Order     *Order
}

var ErrStale = errors.New("event is stale")

type Reject struct {
	Code    string
	Message string
}

func (r *Reject) Error() string {
	return r.Message
}

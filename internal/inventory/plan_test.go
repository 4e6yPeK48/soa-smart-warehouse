package inventory

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"soa-smart-warehouse/internal/events"
)

type memoryReader struct {
	stocks map[Key]Stock
	totals map[string]Totals
	orders map[string]*Order
}

func (m memoryReader) Stock(_ context.Context, warehouse string, key Key) (Stock, error) {
	if warehouse != "w" {
		return Stock{}, errors.New("unexpected warehouse")
	}
	return m.stocks[key], nil
}

func (m memoryReader) Totals(_ context.Context, warehouse, product string) (Totals, error) {
	if warehouse != "w" {
		return Totals{}, errors.New("unexpected warehouse")
	}
	return m.totals[product], nil
}

func (m memoryReader) Order(_ context.Context, warehouse, id string) (*Order, error) {
	if warehouse != "w" {
		return nil, errors.New("unexpected warehouse")
	}
	return m.orders[id], nil
}

func TestStockTransitions(t *testing.T) {
	site := Key{"p", "z"}
	destination := Key{"p", "next"}
	for _, tc := range []struct {
		kind       string
		want       Stock
		wantTotals Totals
	}{
		{events.ProductReceived, Stock{Available: 12, Reserved: 5, ReservedForOrders: 2}, Totals{Available: 20, Reserved: 6}},
		{events.ProductShipped, Stock{Available: 6, Reserved: 5, ReservedForOrders: 2}, Totals{Available: 14, Reserved: 6}},
		{events.ProductMoved, Stock{Available: 6, Reserved: 5, ReservedForOrders: 2}, Totals{Available: 17, Reserved: 6}},
		{events.ProductReserved, Stock{Available: 6, Reserved: 8, ReservedForOrders: 2}, Totals{Available: 14, Reserved: 9}},
		{events.ProductReleased, Stock{Available: 12, Reserved: 2, ReservedForOrders: 2}, Totals{Available: 20, Reserved: 3}},
		{events.InventoryCounted, Stock{Available: 0, Reserved: 5, ReservedForOrders: 2}, Totals{Available: 8, Reserved: 6}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			reader := memoryReader{
				stocks: map[Key]Stock{
					site:        {Available: 9, Reserved: 5, ReservedForOrders: 2},
					destination: {Available: 8, Reserved: 1},
				},
				totals: map[string]Totals{"p": {Available: 17, Reserved: 6}},
			}
			at := time.UnixMilli(5312).UTC()
			event := events.Event{
				ID: "e", WarehouseID: "w", Type: tc.kind, OccurredAt: at, ProductID: "p",
				ZoneID: "z", FromZoneID: "z", ToZoneID: "next", Quantity: 3,
			}
			plan, err := PlanEvent(t.Context(), reader, event, 2, 42)
			if err != nil {
				t.Fatal(err)
			}
			wantStocks := []StockChange{{site, tc.want}}
			if tc.kind == events.ProductMoved {
				wantStocks = append(wantStocks, StockChange{destination, Stock{Available: 11, Reserved: 1}})
			}
			if !reflect.DeepEqual(plan.Stocks, wantStocks) {
				t.Fatalf("stocks = %+v, want %+v", plan.Stocks, wantStocks)
			}
			tc.wantTotals.Mark = Mark{at, 42}
			wantProducts := []ProductChange{{"p", tc.wantTotals}}
			if !reflect.DeepEqual(plan.Products, wantProducts) {
				t.Fatalf("products = %+v, want %+v", plan.Products, wantProducts)
			}
			if plan.Event.ID != event.ID || plan.Partition != 2 || plan.Offset != 42 || plan.Order != nil {
				t.Fatalf("unexpected plan metadata: %+v", plan)
			}
		})
	}
}

func TestOrderLifecycle(t *testing.T) {
	site := Key{"p", "z"}
	reader := memoryReader{
		stocks: map[Key]Stock{site: {Available: 9, Reserved: 1}},
		totals: map[string]Totals{"p": {Available: 9, Reserved: 1}},
		orders: map[string]*Order{},
	}
	event := events.Event{
		ID: "first", WarehouseID: "w", Type: events.OrderCreated, OccurredAt: time.UnixMilli(1000).UTC(), OrderID: "order",
		Positions: []events.Position{
			{ProductID: "p", ZoneID: "z", Quantity: 3},
			{ProductID: "p", ZoneID: "z", Quantity: 2},
		},
	}
	created, err := PlanEvent(t.Context(), reader, event, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(created.Stocks) != 1 || created.Stocks[0] != (StockChange{site, Stock{4, 6, 5}}) {
		t.Fatalf("stock after creation = %+v", created.Stocks)
	}
	if created.Order == nil || created.Order.ID != "order" || created.Order.Status != OrderCreated ||
		!reflect.DeepEqual(created.Order.Positions, []events.Position{{ProductID: "p", ZoneID: "z", Quantity: 5}}) {
		t.Fatalf("order after creation = %+v", created.Order)
	}
	reader.stocks[site] = created.Stocks[0].Stock
	reader.totals["p"] = created.Products[0].Totals
	reader.orders["order"] = created.Order

	event.ID = "second"
	assertRejected(t, reader, event, "ORDER_ALREADY_EXISTS")
	event.ID = "third"
	event.Type = events.OrderCompleted
	event.Positions = nil
	completed, err := PlanEvent(t.Context(), reader, event, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(completed.Stocks) != 1 || completed.Stocks[0] != (StockChange{site, Stock{4, 1, 0}}) {
		t.Fatalf("stock after completion = %+v", completed.Stocks)
	}
	if completed.Order == nil || completed.Order.Status != OrderCompleted || completed.Order.Mark.Offset != 2 ||
		!reflect.DeepEqual(completed.Order.Positions, created.Order.Positions) || created.Order.Status != OrderCreated {
		t.Fatalf("order after completion = %+v, created = %+v", completed.Order, created.Order)
	}
	if len(completed.Products) != 1 || completed.Products[0].Totals.Available != 4 || completed.Products[0].Totals.Reserved != 1 {
		t.Fatalf("product after completion = %+v", completed.Products)
	}
}

func TestOrderIsRejectedIfAnyPositionIsUnavailable(t *testing.T) {
	reader := memoryReader{
		stocks: map[Key]Stock{{"p", "z"}: {Available: 10}, {"other", "x"}: {Available: 1}},
		totals: map[string]Totals{"p": {Available: 10}, "other": {Available: 1}},
	}
	assertRejected(t, reader, events.Event{
		WarehouseID: "w", Type: events.OrderCreated, OccurredAt: time.UnixMilli(1000).UTC(), OrderID: "order",
		Positions: []events.Position{
			{ProductID: "p", ZoneID: "z", Quantity: 3},
			{ProductID: "other", ZoneID: "x", Quantity: 2},
		},
	}, "INSUFFICIENT_AVAILABLE")
}

func TestProductReleaseCannotUseOrderReservation(t *testing.T) {
	reader := memoryReader{
		stocks: map[Key]Stock{{"p", "z"}: {Reserved: 5, ReservedForOrders: 3}},
		totals: map[string]Totals{"p": {Reserved: 5}},
	}
	assertRejected(t, reader, events.Event{
		WarehouseID: "w", Type: events.ProductReleased, OccurredAt: time.UnixMilli(1000).UTC(),
		ProductID: "p", ZoneID: "z", Quantity: 3,
	}, "INSUFFICIENT_RESERVED")
}

func TestInventoryRejectsOverflow(t *testing.T) {
	base := events.Event{
		WarehouseID: "w", Type: events.ProductReceived, OccurredAt: time.UnixMilli(1000).UTC(),
		ProductID: "p", ZoneID: "z", Quantity: 1,
	}
	t.Run("product total", func(t *testing.T) {
		reader := memoryReader{totals: map[string]Totals{"p": {Available: math.MaxInt64}}}
		assertRejected(t, reader, base, "VALIDATION_ERROR")
	})
	t.Run("stock", func(t *testing.T) {
		reader := memoryReader{stocks: map[Key]Stock{{"p", "z"}: {Available: math.MaxInt64}}}
		assertRejected(t, reader, base, "VALIDATION_ERROR")
	})
	t.Run("duplicate positions", func(t *testing.T) {
		event := base
		event.Type = events.OrderCreated
		event.OrderID = "order"
		event.Positions = []events.Position{
			{ProductID: "p", ZoneID: "z", Quantity: math.MaxInt64},
			{ProductID: "p", ZoneID: "z", Quantity: 1},
		}
		assertRejected(t, memoryReader{}, event, "VALIDATION_ERROR")
	})
}

func TestMoveWithinFullyStockedProductDoesNotOverflowAggregate(t *testing.T) {
	at := time.UnixMilli(1000).UTC()
	reader := memoryReader{
		stocks: map[Key]Stock{{"p", "z"}: {Available: math.MaxInt64}},
		totals: map[string]Totals{"p": {Available: math.MaxInt64}},
	}
	event := events.Event{
		WarehouseID: "w", Type: events.ProductMoved, OccurredAt: at, ProductID: "p",
		FromZoneID: "z", ToZoneID: "other", Quantity: math.MaxInt64,
	}
	plan, err := PlanEvent(t.Context(), reader, event, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Products) != 1 || plan.Products[0].Totals != (Totals{Available: math.MaxInt64, Mark: Mark{at, 0}}) {
		t.Fatalf("product after move = %+v", plan.Products)
	}
}

func TestWatermarkOrdering(t *testing.T) {
	savedAt := time.UnixMilli(1000).UTC()
	reader := memoryReader{totals: map[string]Totals{"p": {Mark: Mark{savedAt, 5}}}}
	for _, tc := range []struct {
		name   string
		at     time.Time
		offset int64
		stale  bool
	}{
		{"older timestamp", savedAt.Add(-time.Millisecond), 9, true},
		{"same millisecond and lower offset", savedAt.Add(time.Nanosecond), 4, true},
		{"exact tie", savedAt, 5, true},
		{"same millisecond and higher offset", savedAt, 6, false},
		{"newer timestamp", savedAt.Add(time.Millisecond), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := events.Event{
				WarehouseID: "w", Type: events.ProductReceived, OccurredAt: tc.at, ProductID: "p", ZoneID: "z", Quantity: 1,
			}
			plan, err := PlanEvent(t.Context(), reader, event, 1, tc.offset)
			if tc.stale {
				if !errors.Is(err, ErrStale) || len(plan.Stocks) != 0 || len(plan.Products) != 0 || plan.Order != nil {
					t.Fatalf("stale event produced plan %+v and error %v", plan, err)
				}
				return
			}
			if err != nil || len(plan.Products) != 1 || plan.Products[0].Totals.Mark != (Mark{tc.at.Truncate(time.Millisecond), tc.offset}) {
				t.Fatalf("new event produced plan %+v and error %v", plan, err)
			}
		})
	}
}

func TestOrderCompletionIsStaleOnAnyAffectedWatermark(t *testing.T) {
	at := time.UnixMilli(1000).UTC()
	event := events.Event{WarehouseID: "w", Type: events.OrderCompleted, OccurredAt: at, OrderID: "order"}
	for _, tc := range []struct {
		name   string
		order  Mark
		second Mark
	}{
		{name: "order", order: Mark{at, 5}},
		{name: "second product", second: Mark{at, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := memoryReader{
				stocks: map[Key]Stock{{"p", "z"}: {Reserved: 1, ReservedForOrders: 1}, {"q", "z"}: {Reserved: 1, ReservedForOrders: 1}},
				totals: map[string]Totals{"p": {Reserved: 1}, "q": {Reserved: 1, Mark: tc.second}},
				orders: map[string]*Order{
					"order": {ID: "order", Status: OrderCreated, Mark: tc.order, Positions: []events.Position{
						{ProductID: "p", ZoneID: "z", Quantity: 1}, {ProductID: "q", ZoneID: "z", Quantity: 1},
					}},
				},
			}
			plan, err := PlanEvent(t.Context(), reader, event, 1, 5)
			if !errors.Is(err, ErrStale) || len(plan.Stocks) != 0 || len(plan.Products) != 0 || plan.Order != nil {
				t.Fatalf("stale order produced plan %+v and error %v", plan, err)
			}
		})
	}
}

func assertRejected(t *testing.T, reader Reader, event events.Event, code string) {
	t.Helper()
	plan, err := PlanEvent(t.Context(), reader, event, 1, 1)
	var rejection *Reject
	if !errors.As(err, &rejection) || rejection.Code != code {
		t.Fatalf("expected %s, got %v", code, err)
	}
	if len(plan.Stocks) != 0 || len(plan.Products) != 0 || plan.Order != nil {
		t.Fatalf("rejected event produced changes: %+v", plan)
	}
}

func TestInputValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event events.Event
	}{
		{"zero quantity", events.Event{Type: events.ProductReceived, ProductID: "p", ZoneID: "z"}},
		{"negative count", events.Event{Type: events.InventoryCounted, ProductID: "p", ZoneID: "z", CountedQuantity: -1}},
		{"same move zones", events.Event{Type: events.ProductMoved, ProductID: "p", FromZoneID: "z", ToZoneID: "z", Quantity: 1}},
		{"empty order", events.Event{Type: events.OrderCreated, OrderID: "order"}},
		{"too many positions", events.Event{Type: events.OrderCreated, OrderID: "order", Positions: make([]events.Position, 17)}},
		{"unknown event", events.Event{Type: "Other"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.event.WarehouseID = "w"
			tc.event.OccurredAt = time.UnixMilli(1000).UTC()
			assertRejected(t, memoryReader{}, tc.event, "VALIDATION_ERROR")
		})
	}
}

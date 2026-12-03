//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"soa-smart-warehouse/internal/consumer"
	"soa-smart-warehouse/internal/cqlstore"
	"soa-smart-warehouse/internal/events"
	"soa-smart-warehouse/internal/inventory"
)

var errBeforeCommit = errors.New("test interruption after journal confirmation")

type failAfterApplyStore struct {
	*cqlstore.Store
	applyCalls int
}

func (s *failAfterApplyStore) Apply(ctx context.Context, plan inventory.Plan) error {
	s.applyCalls++
	if err := s.Store.Apply(ctx, plan); err != nil {
		return err
	}
	if s.applyCalls == 1 {
		// Simulate a lost response after Cassandra applied the write.
		return context.DeadlineExceeded
	}
	return nil
}

type recoveryEvidence struct {
	Stock  balance `json:"stock"`
	Event  journal `json:"journal"`
	Offset int64   `json:"committed_offset"`
}

func TestRecovery(t *testing.T) {
	runCase(t, "B04-01", "Повтор после записи остатков и до подтверждения журнала", func(s *scenario) {
		ack := s.stopConsumerAndPublish()
		store := &failAfterApplyStore{Store: s.store}
		processor := s.processor(store)
		failure := s.runUntilError(ack, func(ctx context.Context, record *kgo.Record) error {
			_, err := processor.Process(ctx, record)
			return err
		})
		if !errors.Is(failure, context.DeadlineExceeded) {
			s.t.Fatalf("expected injected write timeout, got %v", failure)
		}
		check(s.t, "initial Apply calls", store.applyCalls, 1)

		before := s.observeRecovery(s.ctx, ack)
		s.attach("After write timeout, before retry", before)
		s.expectUncommitted(ack, before, false)
		if before.Event.Plan == "" {
			s.t.Fatal("absolute mutation plan was not persisted")
		}

		after := s.replay(ack, processor)
		check(s.t, "Apply calls including replay", store.applyCalls, 2)
		check(s.t, "persisted mutation plan", after.Event.Plan, before.Event.Plan)
		s.expectStock(zoneA, balance{Available: 50}, 0)
		s.expectTotals(balance{Available: 50})
	})

	runCase(t, "B04-02", "Повтор после подтверждения журнала и до коммита offset", func(s *scenario) {
		ack := s.stopConsumerAndPublish()
		processor := s.processor(s.store)
		failure := s.runUntilError(ack, func(ctx context.Context, record *kgo.Record) error {
			if _, err := processor.Process(ctx, record); err != nil {
				return err
			}
			return errBeforeCommit
		})
		if !errors.Is(failure, errBeforeCommit) {
			s.t.Fatalf("expected injected interruption, got %v", failure)
		}

		before := s.observeRecovery(s.ctx, ack)
		s.attach("After journal confirmation, before retry", before)
		s.expectUncommitted(ack, before, true)
		check(s.t, "confirmed result", before.Event.Result, "applied")

		after := s.replay(ack, processor)
		check(s.t, "confirmed journal after replay", after.Event, before.Event)
		s.expectStock(zoneA, balance{Available: 50}, 0)
		s.expectTotals(balance{Available: 50})
	})

	runCase(t, "B04-03", "Один event_id на двух Kafka offset изменяет остаток один раз", func(s *scenario) {
		ack := s.receive(50)
		before := s.expectApplied(ack)
		duplicate := s.sendWithID(ack.ID, events.ProductReceived, map[string]any{
			"product_id": product, "zone_id": zoneA, "quantity": 50,
		})
		check(s.t, "duplicate partition", duplicate.Partition, ack.Partition)
		check(s.t, "duplicate offset", duplicate.Offset, ack.Offset+1)
		after := s.expectApplied(duplicate)
		check(s.t, "journal for duplicate event_id", after, before)
		s.expectStock(zoneA, balance{Available: 50}, 0)
		s.expectTotals(balance{Available: 50})
	})
}

func (s *scenario) stopConsumerAndPublish() receipt {
	s.t.Helper()
	seed := s.send(events.ProductReceived, map[string]any{
		"product_id": "RECOVERY-SEED", "zone_id": zoneA, "quantity": 1,
	})
	s.expectApplied(seed)
	s.stopConsumer()
	ack := s.receive(50)
	check(s.t, "recovery partition", ack.Partition, seed.Partition)
	check(s.t, "recovery offset", ack.Offset, seed.Offset+1)
	committed, err := s.committed(s.ctx, ack.Partition)
	s.must(err)
	check(s.t, "offset before interrupted processing", committed, ack.Offset)
	return ack
}

func (s *scenario) stopConsumer() {
	s.t.Helper()
	required(s.t, "COMPOSE_PROJECT_NAME")
	s.t.Cleanup(func() {
		if err := s.compose("start", "consumer"); err != nil {
			s.t.Error(err)
		}
	})
	s.must(s.compose("stop", "consumer"))
}

func (s *scenario) processor(store consumer.Store) *consumer.Processor {
	s.t.Helper()
	schemas, err := events.Load(s.ctx, required(s.t, "E2E_REGISTRY"))
	s.must(err)
	return consumer.New(store, schemas, func(_ context.Context, record *kgo.Record) error {
		return fmt.Errorf("unexpected DLQ record: %s", record.Value)
	}, func() {})
}

func (s *scenario) runUntilError(ack receipt, process func(context.Context, *kgo.Record) error) error {
	s.t.Helper()
	source, err := consumer.NewSource(s.brokers)
	s.must(err)
	defer source.CloseAllowingRebalance()
	ctx, cancel := context.WithTimeout(s.ctx, 25*time.Second)
	defer cancel()
	return consumer.RunSession(ctx, source, func(ctx context.Context, record *kgo.Record) error {
		if err := expectRecord(ack, record); err != nil {
			return err
		}
		return process(ctx, record)
	})
}

func (s *scenario) replay(ack receipt, processor *consumer.Processor) recoveryEvidence {
	s.t.Helper()
	source, err := consumer.NewSource(s.brokers)
	s.must(err)
	ctx, cancel := context.WithTimeout(s.ctx, 25*time.Second)
	finished := make(chan struct{})
	observed := make(chan recoveryEvidence, 1)
	var sessionErr error
	go func() {
		defer close(finished)
		sessionErr = consumer.RunSession(ctx, source, func(ctx context.Context, record *kgo.Record) error {
			if err := expectRecord(ack, record); err != nil {
				return err
			}
			if _, err := processor.Process(ctx, record); err != nil {
				return err
			}
			evidence, err := s.recoveryState(ctx, ack)
			if err != nil {
				return err
			}
			observed <- evidence
			if evidence.Stock != (balance{Available: 50}) || !evidence.Event.Confirmed || evidence.Event.Result != "applied" || evidence.Offset != ack.Offset {
				return fmt.Errorf("unsafe state before replay commit: %+v", evidence)
			}
			return nil
		})
	}()
	defer func() {
		cancel()
		<-finished
		source.CloseAllowingRebalance()
	}()

	var evidence recoveryEvidence
	select {
	case evidence = <-observed:
	case <-finished:
		s.t.Fatalf("replay exited before processing source offset: %v", sessionErr)
	}
	s.attach("After replay, before committing offset", evidence)
	s.expectUncommitted(ack, evidence, true)
	check(s.t, "replay result", evidence.Event.Result, "applied")
	s.expectApplied(ack)
	return evidence
}

func expectRecord(ack receipt, record *kgo.Record) error {
	if record.Topic != events.Topic || record.Partition != ack.Partition || record.Offset != ack.Offset {
		return fmt.Errorf("unexpected record %s:%d:%d, want %s:%d:%d", record.Topic, record.Partition, record.Offset, events.Topic, ack.Partition, ack.Offset)
	}
	return nil
}

func (s *scenario) recoveryState(ctx context.Context, ack receipt) (recoveryEvidence, error) {
	stock, err := s.readBalance(ctx, zoneA)
	if err != nil {
		return recoveryEvidence{}, err
	}
	entry, err := s.readJournal(ctx, ack.ID)
	if err != nil {
		return recoveryEvidence{}, err
	}
	offset, err := s.committed(ctx, ack.Partition)
	return recoveryEvidence{Stock: stock, Event: entry, Offset: offset}, err
}

func (s *scenario) observeRecovery(ctx context.Context, ack receipt) recoveryEvidence {
	s.t.Helper()
	state, err := s.recoveryState(ctx, ack)
	s.must(err)
	return state
}

func (s *scenario) expectUncommitted(ack receipt, state recoveryEvidence, confirmed bool) {
	s.t.Helper()
	check(s.t, "stock after processing", state.Stock, balance{Available: 50})
	check(s.t, "confirmed column written before offset commit", state.Event.HasConfirmed, confirmed)
	check(s.t, "journal confirmation before offset commit", state.Event.Confirmed, confirmed)
	check(s.t, "offset before completion", state.Offset, ack.Offset)
}

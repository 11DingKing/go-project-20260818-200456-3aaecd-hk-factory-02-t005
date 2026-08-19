package service

import (
	"context"
	"fmt"

	"github.com/jmspost/eqms/internal/audit"
	"github.com/jmspost/eqms/internal/domain"
	"github.com/jmspost/eqms/internal/logging"
	"github.com/jmspost/eqms/internal/store"
)

// AcceptanceService runs the acceptance stage: an inspector accepts or rejects
// each repaired item. When the last item is accepted the batch is closed out.
type AcceptanceService struct {
	store    store.Store
	recorder audit.Recorder
	clock    domain.Clock
	logger   logging.Logger
}

// NewAcceptanceService constructs an AcceptanceService.
func NewAcceptanceService(st store.Store, rec audit.Recorder, clock domain.Clock, logger logging.Logger) *AcceptanceService {
	return &AcceptanceService{store: st, recorder: rec, clock: clock, logger: logger}
}

// AcceptInput holds an inspector's acceptance verdict for one item.
type AcceptInput struct {
	InspectorID string
	Passed      bool
	Note        string
}

// Accept records an acceptance verdict. A pass promotes the item to accepted
// and, if it was the last unsettled item, closes the whole batch in the same
// transaction. A rejection demotes the item back to dispatched so a repair pass
// can retry it; the batch returns to in_repair.
func (s *AcceptanceService) Accept(ctx context.Context, itemID string, in AcceptInput) (*domain.RepairItem, bool, error) {
	var result *domain.RepairItem
	var closed bool
	err := s.store.RunInTx(ctx, func(tx store.Tx) error {
		it, err := s.store.Items().Get(ctx, tx, itemID)
		if err != nil {
			return err
		}
		if it.Status == domain.ItemClosed {
			return fmt.Errorf("item %s: %w", itemID, domain.ErrAlreadyClosed)
		}
		if it.Status != domain.ItemRepairDone && it.Status != domain.ItemAccepted {
			return fmt.Errorf("item %s not ready for acceptance (%s): %w", itemID, it.Status, domain.ErrInvalidTransition)
		}
		if err := domain.MustTransitionItem(it, domain.ItemAccepting); err != nil {
			return err
		}
		it.Status = domain.ItemAccepting
		now := s.clock.Now()
		if in.Passed {
			if err := domain.MustTransitionItem(it, domain.ItemAccepted); err != nil {
				return err
			}
			it.Status = domain.ItemAccepted
			it.AcceptedAt = &now
			if err := s.recorder.Record(ctx, tx, in.InspectorID, domain.AuditAccept, "item", it.ID, "passed"); err != nil {
				return err
			}
			_, _ = appendEvent(ctx, tx, s.store, s.clock, domain.EventAccepted, "item", it.ID, payload(it.ID, string(it.Status), in.Note))
			if err := s.store.Items().Update(ctx, tx, it); err != nil {
				return err
			}
			closedNow, err := s.maybeCloseBatch(ctx, tx, it.BatchID, in.InspectorID)
			if err != nil {
				return err
			}
			closed = closedNow
		} else {
			if err := domain.MustTransitionItem(it, domain.ItemRejected); err != nil {
				return err
			}
			it.Status = domain.ItemRejected
			it.LastError = in.Note
			it.UpdatedAt = now
			if err := s.store.Items().Update(ctx, tx, it); err != nil {
				return err
			}
			if err := s.recorder.Record(ctx, tx, in.InspectorID, domain.AuditAccept, "item", it.ID, "rejected: "+in.Note); err != nil {
				return err
			}
			_, _ = appendEvent(ctx, tx, s.store, s.clock, domain.EventRejected, "item", it.ID, payload(it.ID, string(it.Status), in.Note))
			if err := s.revertBatchToRepair(ctx, tx, it.BatchID); err != nil {
				return err
			}
		}
		result = it
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return result, closed, nil
}

// maybeCloseBatch closes the batch when every item is accepted. It runs in the
// caller's transaction so the closure is atomic with the last acceptance.
func (s *AcceptanceService) maybeCloseBatch(ctx context.Context, tx store.Tx, batchID, actor string) (bool, error) {
	items, err := s.store.Items().ListByBatch(ctx, tx, batchID)
	if err != nil {
		return false, err
	}
	for i := range items {
		if items[i].Status != domain.ItemAccepted && items[i].Status != domain.ItemClosed {
			return false, nil
		}
	}
	b, err := s.store.Batches().Get(ctx, tx, batchID)
	if err != nil {
		return false, err
	}
	if b.Status == domain.BatchClosed {
		return true, nil
	}
	if err := domain.MustTransitionBatch(b, domain.BatchClosed); err != nil {
		return false, err
	}
	now := s.clock.Now()
	for i := range items {
		if items[i].Status == domain.ItemClosed {
			continue
		}
		if err := domain.MustTransitionItem(&items[i], domain.ItemClosed); err != nil {
			return false, err
		}
		items[i].Status = domain.ItemClosed
		items[i].ClosedAt = &now
		items[i].UpdatedAt = now
		if err := s.store.Items().Update(ctx, tx, &items[i]); err != nil {
			return false, err
		}
	}
	b.Status = domain.BatchClosed
	b.UpdatedAt = now
	if err := s.store.Batches().Update(ctx, tx, b); err != nil {
		return false, err
	}
	if err := s.recorder.Record(ctx, tx, actor, domain.AuditClosure, "batch", b.ID, "closed"); err != nil {
		return false, err
	}
	if err := s.recorder.Record(ctx, tx, actor, domain.AuditClosure, "faults", b.ID, "closed"); err != nil {
		return false, err
	}
	for i := range items {
		f, err := s.store.Faults().Get(ctx, tx, items[i].FaultID)
		if err != nil {
			return false, err
		}
		if f.Status == domain.FaultStatusClosed {
			continue
		}
		if err := s.store.Faults().UpdateStatus(ctx, tx, f.ID, domain.FaultStatusClosed, f.Version); err != nil {
			return false, err
		}
	}
	_, err = appendEvent(ctx, tx, s.store, s.clock, domain.EventBatchClosed, "batch", b.ID, payload(b.ID, string(b.Status), ""))
	return true, err
}

func (s *AcceptanceService) revertBatchToRepair(ctx context.Context, tx store.Tx, batchID string) error {
	b, err := s.store.Batches().Get(ctx, tx, batchID)
	if err != nil {
		return err
	}
	if b.Status == domain.BatchInRepair {
		return nil
	}
	if err := domain.MustTransitionBatch(b, domain.BatchInRepair); err != nil {
		return err
	}
	b.Status = domain.BatchInRepair
	b.UpdatedAt = s.clock.Now()
	return s.store.Batches().Update(ctx, tx, b)
}

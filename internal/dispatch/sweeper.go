package dispatch

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/muaviz/tomato/internal/orders"
)

const expiryBatchSize = 50

func (e *Engine) sweeperLoop(ctx context.Context) {
	for {
		active := e.SweepOnce(ctx)
		interval := e.cfg.DispatchIdleInterval
		if active {
			interval = e.cfg.DispatchActiveInterval
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-e.sweeperCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// SweepOnce expires due offers (in batches of 50), reconciles orphaned READY orders,
// wakes workers for due jobs, and reports whether active dispatch work remains.
func (e *Engine) SweepOnce(ctx context.Context) bool {
	if e.expireDueOffers(ctx) {
		e.WakeWorkers()
	}
	if e.reconcileOrphans(ctx) {
		e.WakeWorkers()
	}

	var hasDue bool
	if err := e.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM dispatch_jobs
			WHERE next_attempt_at <= NOW() AND (locked_until IS NULL OR locked_until <= NOW())
		)
	`).Scan(&hasDue); err == nil && hasDue {
		e.WakeWorkers()
	}

	var hasActive bool
	if err := e.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM dispatch_jobs)
		    OR EXISTS (SELECT 1 FROM dispatch_offers WHERE status = 'PENDING')
	`).Scan(&hasActive); err != nil {
		if ctx.Err() == nil {
			e.logger.Error("sweeper_check_active_error", "error", err)
		}
		return true
	}
	return hasActive
}

func (e *Engine) expireDueOffers(ctx context.Context) bool {
	requeuedAny := false
	for {
		rows, err := e.pool.Query(ctx, `
			SELECT DISTINCT order_id FROM dispatch_offers
			WHERE status = 'PENDING' AND expires_at <= NOW()
			ORDER BY order_id
			LIMIT $1
		`, expiryBatchSize)
		if err != nil {
			if ctx.Err() == nil {
				e.logger.Error("sweeper_query_expired_error", "error", err)
			}
			return requeuedAny
		}
		var orderIDs []uuid.UUID
		for rows.Next() {
			var oid uuid.UUID
			if err := rows.Scan(&oid); err != nil {
				if ctx.Err() == nil {
					e.logger.Error("sweeper_scan_expired_error", "error", err)
				}
				break
			}
			orderIDs = append(orderIDs, oid)
		}
		if err := rows.Err(); err != nil && ctx.Err() == nil {
			e.logger.Error("sweeper_iter_expired_error", "error", err)
		}
		rows.Close()

		progressed := false
		for _, oid := range orderIDs {
			expired, requeued := e.expireOffersForOrder(ctx, oid)
			if expired {
				progressed = true
			}
			if requeued {
				requeuedAny = true
			}
		}
		if !progressed || len(orderIDs) < expiryBatchSize || ctx.Err() != nil {
			return requeuedAny
		}
	}
}

// expireOffersForOrder locks orders -> dispatch_offers -> dispatch_jobs (strict global lock order).
// Returns (expired, requeued) so the batch loop drains non-requeued expired offers while only waking workers on requeue.
func (e *Engine) expireOffersForOrder(ctx context.Context, orderID uuid.UUID) (bool, bool) {
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return false, false
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		status        string
		assignedRider *uuid.UUID
	)
	if err := tx.QueryRow(ctx, `SELECT status, assigned_rider_id FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&status, &assignedRider); err != nil {
		return false, false
	}
	tag, err := tx.Exec(ctx, `
		UPDATE dispatch_offers
		SET status = 'EXPIRED', resolved_at = NOW()
		WHERE order_id = $1 AND status = 'PENDING' AND expires_at <= NOW()
	`, orderID)
	if err != nil {
		return false, false
	}
	requeued := false
	if tag.RowsAffected() > 0 && status == orders.StatusReady && assignedRider == nil {
		if _, err := tx.Exec(ctx, `
			INSERT INTO dispatch_jobs (order_id, next_attempt_at, locked_until, updated_at)
			VALUES ($1, NOW(), NULL, NOW())
			ON CONFLICT (order_id) DO UPDATE
			SET next_attempt_at = NOW(), locked_until = NULL, updated_at = NOW()
		`, orderID); err != nil {
			return false, false
		}
		requeued = true
	}
	if err := tx.Commit(ctx); err != nil {
		return false, false
	}
	return tag.RowsAffected() > 0, requeued
}

func (e *Engine) reconcileOrphans(ctx context.Context) bool {
	tag, err := e.pool.Exec(ctx, `
		INSERT INTO dispatch_jobs (order_id, next_attempt_at, locked_until, updated_at)
		SELECT o.id, NOW(), NULL, NOW()
		FROM orders o
		WHERE o.status = 'READY'
		  AND o.assigned_rider_id IS NULL
		  AND NOT EXISTS (SELECT 1 FROM dispatch_jobs j WHERE j.order_id = o.id)
		  AND NOT EXISTS (SELECT 1 FROM dispatch_offers d WHERE d.order_id = o.id AND d.status = 'PENDING' AND d.expires_at > NOW())
		ON CONFLICT (order_id) DO NOTHING
	`)
	if err != nil {
		if ctx.Err() == nil {
			e.logger.Error("sweeper_reconcile_orphans_error", "error", err)
		}
		return false
	}
	return tag.RowsAffected() > 0
}

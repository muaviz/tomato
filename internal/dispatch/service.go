package dispatch

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/orders"
)

type OfferSummary struct {
	OfferID string `json:"offer_id"`
	OrderID string `json:"order_id"`
}

type ListOffersInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
}

type ListOffersOutput struct {
	Body struct {
		Offers []OfferSummary `json:"offers"`
	}
}

type AcceptOfferInput struct {
	Authorization string `header:"Authorization"`
	ID            string `path:"id"`
	OfferID       string `path:"offerId"`
}

type AcceptOfferOutput struct {
	Body struct {
		OrderID         string    `json:"order_id"`
		OfferID         string    `json:"offer_id"`
		Status          string    `json:"status"`
		AssignedRiderID string    `json:"assigned_rider_id"`
		AssignedAt      time.Time `json:"assigned_at"`
		ETAMinutes      *int      `json:"eta_minutes"`
	}
}

func (e *Engine) RegisterRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "riders-list-offers",
		Method:      http.MethodGet,
		Path:        "/api/riders/{id}/offers",
		Summary:     "List active non-expired dispatch offers for a rider",
		Tags:        []string{"Dispatch"},
		Security:    []map[string][]string{{"bearerAuth": {}}},
	}, e.ListOffers)

	huma.Register(api, huma.Operation{
		OperationID: "riders-accept-offer",
		Method:      http.MethodPost,
		Path:        "/api/riders/{id}/offers/{offerId}/accept",
		Summary:     "Atomically accept a dispatch offer (prevents double assignment and over-capacity)",
		Tags:        []string{"Dispatch"},
		Security:    []map[string][]string{{"bearerAuth": {}}},
	}, e.AcceptOffer)
}

func (e *Engine) ListOffers(ctx context.Context, input *ListOffersInput) (*ListOffersOutput, error) {
	claims, err := e.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	riderID, err := uuid.Parse(strings.TrimSpace(input.ID))
	if err != nil {
		return nil, apierr.BadRequest("rider id must be a valid UUID")
	}
	if !canActAsRider(claims, riderID) {
		return nil, apierr.Forbidden("you can only view offers for your own rider account")
	}

	rows, err := e.pool.Query(ctx, `
		SELECT id, order_id
		FROM dispatch_offers
		WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > NOW()
		ORDER BY created_at ASC
	`, riderID)
	if err != nil {
		return nil, apierr.Internal("failed to list offers")
	}
	defer rows.Close()

	offers := make([]OfferSummary, 0)
	for rows.Next() {
		var oid, orderID uuid.UUID
		if err := rows.Scan(&oid, &orderID); err != nil {
			return nil, apierr.Internal("failed to scan offer")
		}
		offers = append(offers, OfferSummary{OfferID: oid.String(), OrderID: orderID.String()})
	}
	if err := rows.Err(); err != nil {
		return nil, apierr.Internal("failed to iterate offers")
	}

	out := &ListOffersOutput{}
	out.Body.Offers = offers
	return out, nil
}

// AcceptOffer enforces single-source-of-truth Postgres locking in strict order:
// orders -> dispatch_offers -> riders -> dispatch_jobs.
func (e *Engine) AcceptOffer(ctx context.Context, input *AcceptOfferInput) (*AcceptOfferOutput, error) {
	claims, err := e.authSvc.AuthenticateHeader(input.Authorization)
	if err != nil {
		return nil, err
	}
	riderID, err := uuid.Parse(strings.TrimSpace(input.ID))
	if err != nil {
		return nil, apierr.BadRequest("rider id must be a valid UUID")
	}
	offerID, err := uuid.Parse(strings.TrimSpace(input.OfferID))
	if err != nil {
		return nil, apierr.BadRequest("offer id must be a valid UUID")
	}
	if !canActAsRider(claims, riderID) {
		return nil, apierr.Forbidden("you can only accept offers for your own rider account")
	}

	var orderID uuid.UUID
	err = e.pool.QueryRow(ctx,
		`SELECT order_id FROM dispatch_offers WHERE id = $1 AND rider_id = $2`,
		offerID, riderID,
	).Scan(&orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.NotFound("offer not found")
	}
	if err != nil {
		return nil, apierr.Internal("failed to load offer")
	}

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return nil, apierr.Internal("failed to start transaction")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Lock orders FIRST.
	var (
		orderStatus   string
		assignedRider *uuid.UUID
		pickup        orders.Point
		dropoff       orders.Point
	)
	if err := tx.QueryRow(ctx, `
		SELECT status, assigned_rider_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng
		FROM orders WHERE id = $1 FOR UPDATE
	`, orderID).Scan(&orderStatus, &assignedRider, &pickup.Lat, &pickup.Lng, &dropoff.Lat, &dropoff.Lng); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, apierr.NotFound("order not found")
		}
		return nil, apierr.Internal("failed to lock order")
	}

	// Lock dispatch_offers SECOND, checking DB NOW() for expiry.
	var (
		offerStatus string
		expired     bool
	)
	if err := tx.QueryRow(ctx, `
		SELECT status, expires_at <= NOW()
		FROM dispatch_offers
		WHERE id = $1 AND order_id = $2 AND rider_id = $3
		FOR UPDATE
	`, offerID, orderID, riderID).Scan(&offerStatus, &expired); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, apierr.NotFound("offer not found")
		}
		return nil, apierr.Internal("failed to lock offer")
	}

	if offerStatus != "PENDING" {
		if offerStatus == "EXPIRED" {
			return nil, apierr.OfferExpired("this offer has expired")
		}
		return nil, apierr.OfferNotPending("this offer is no longer pending")
	}

	if expired {
		// Lazy expiry: commit expiry + immediate re-dispatch before returning 409 OFFER_EXPIRED.
		if _, err := tx.Exec(ctx, `UPDATE dispatch_offers SET status = 'EXPIRED', resolved_at = NOW() WHERE id = $1`, offerID); err != nil {
			return nil, apierr.Internal("failed to expire offer")
		}
		if orderStatus == orders.StatusReady && assignedRider == nil {
			if _, err := tx.Exec(ctx, `
				INSERT INTO dispatch_jobs (order_id, next_attempt_at, locked_until, updated_at)
				VALUES ($1, NOW(), NULL, NOW())
				ON CONFLICT (order_id) DO UPDATE
				SET next_attempt_at = NOW(), locked_until = NULL, updated_at = NOW()
			`, orderID); err != nil {
				return nil, apierr.Internal("failed to re-enqueue expired offer")
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, apierr.Internal("failed to commit lazy offer expiry")
		}
		e.WakeWorkers()
		return nil, apierr.OfferExpired("this offer has expired")
	}

	if orderStatus != orders.StatusReady {
		return nil, apierr.InvalidTransition("order is no longer READY")
	}
	if assignedRider != nil {
		return nil, apierr.OrderAlreadyAssigned("order is already assigned to another rider")
	}

	// Lock riders THIRD with atomic conditional capacity check.
	var newActive, capacity int
	err = tx.QueryRow(ctx, `
		UPDATE riders
		SET active_count = active_count + 1
		WHERE id = $1 AND active_count < capacity
		RETURNING active_count, capacity
	`, riderID).Scan(&newActive, &capacity)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.RiderAtCapacity("rider is already at maximum active order capacity")
	}
	if err != nil {
		return nil, apierr.Internal("failed to reserve rider capacity")
	}

	if _, err := tx.Exec(ctx, `UPDATE dispatch_offers SET status = 'ACCEPTED', resolved_at = NOW() WHERE id = $1`, offerID); err != nil {
		return nil, apierr.Internal("failed to accept offer")
	}
	if _, err := tx.Exec(ctx, `
		UPDATE dispatch_offers SET status = 'CANCELLED', resolved_at = NOW()
		WHERE order_id = $1 AND id <> $2 AND status = 'PENDING'
	`, orderID, offerID); err != nil {
		return nil, apierr.Internal("failed to cancel competing offers")
	}

	var assignedAt time.Time
	if err := tx.QueryRow(ctx, `
		UPDATE orders
		SET assigned_rider_id = $2, assigned_at = NOW(), updated_at = NOW()
		WHERE id = $1
		RETURNING assigned_at
	`, orderID, riderID).Scan(&assignedAt); err != nil {
		return nil, apierr.Internal("failed to assign rider to order")
	}
	if _, err := tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id = $1`, orderID); err != nil {
		return nil, apierr.Internal("failed to clear dispatch job")
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, reason)
		VALUES ($1, 'READY', 'READY', $2, $3, 'RIDER_ASSIGNED')
	`, orderID, claims.UserID, claims.Role); err != nil {
		return nil, apierr.Internal("failed to record assignment event")
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, apierr.Internal("failed to commit assignment")
	}

	// Post-commit: decouple from caller's HTTP context so client disconnect doesn't abort cleanup.
	postCtx, postCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer postCancel()

	// Add to active_orders before cancelling other offers to shrink the race window with an immediate cancel.
	e.locStore.AddActiveOrder(postCtx, riderID, orderID)

	// If rider is now full, release their other pending offers in separate orders->offers TXs
	// so those orders re-dispatch immediately instead of waiting 30s to expire.
	if newActive == capacity {
		e.cancelRiderOtherPendingOffers(postCtx, riderID, offerID)
	}

	riderIDStr := riderID.String()
	var eta *int
	if e.computeETA != nil {
		pos, _ := e.locStore.GetRiderPos(postCtx, riderID)
		eta = e.computeETA(orders.StatusReady, true, pickup, dropoff, pos)
	}
	if e.onStatusChange != nil {
		e.onStatusChange(postCtx, orders.StatusEvent{
			OrderID:         orderID.String(),
			Status:          orders.StatusReady,
			AssignedRiderID: &riderIDStr,
			TS:              time.Now().UTC(),
		})
	}

	out := &AcceptOfferOutput{}
	out.Body.OrderID = orderID.String()
	out.Body.OfferID = offerID.String()
	out.Body.Status = orders.StatusReady
	out.Body.AssignedRiderID = riderIDStr
	out.Body.AssignedAt = assignedAt
	out.Body.ETAMinutes = eta
	return out, nil
}

func (e *Engine) cancelRiderOtherPendingOffers(ctx context.Context, riderID, acceptedOfferID uuid.UUID) {
	rows, err := e.pool.Query(ctx, `
		SELECT id, order_id FROM dispatch_offers
		WHERE rider_id = $1 AND id <> $2 AND status = 'PENDING'
		ORDER BY order_id
	`, riderID, acceptedOfferID)
	if err != nil {
		return
	}
	type pair struct{ offerID, orderID uuid.UUID }
	var others []pair
	for rows.Next() {
		var p pair
		if err := rows.Scan(&p.offerID, &p.orderID); err != nil {
			e.logger.Warn("dispatch_scan_other_offer_failed", "rider_id", riderID, "error", err)
			break
		}
		others = append(others, p)
	}
	if err := rows.Err(); err != nil {
		e.logger.Warn("dispatch_iter_other_offers_failed", "rider_id", riderID, "error", err)
	}
	rows.Close()

	requeued := false
	for _, p := range others {
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			continue
		}
		var st string
		var ar *uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT status, assigned_rider_id FROM orders WHERE id = $1 FOR UPDATE`, p.orderID).Scan(&st, &ar); err != nil {
			_ = tx.Rollback(ctx)
			continue
		}
		tag, err := tx.Exec(ctx, `
			UPDATE dispatch_offers SET status = 'CANCELLED', resolved_at = NOW()
			WHERE id = $1 AND status = 'PENDING' AND rider_id = $2
		`, p.offerID, riderID)
		if err != nil {
			_ = tx.Rollback(ctx)
			continue
		}
		needsWake := false
		if tag.RowsAffected() > 0 && st == orders.StatusReady && ar == nil {
			if _, err := tx.Exec(ctx, `
				INSERT INTO dispatch_jobs (order_id, next_attempt_at, locked_until, updated_at)
				VALUES ($1, NOW(), NULL, NOW())
				ON CONFLICT (order_id) DO UPDATE
				SET next_attempt_at = NOW(), locked_until = NULL, updated_at = NOW()
			`, p.orderID); err != nil {
				e.logger.Warn("dispatch_requeue_job_failed", "order_id", p.orderID, "error", err)
				_ = tx.Rollback(ctx)
				continue
			}
			needsWake = true
		}
		if err := tx.Commit(ctx); err != nil {
			e.logger.Warn("dispatch_cancel_other_offer_commit_failed", "order_id", p.orderID, "error", err)
			continue
		}
		if needsWake {
			requeued = true
		}
	}
	if requeued {
		e.WakeWorkers()
	}
}

func canActAsRider(claims auth.Claims, riderID uuid.UUID) bool {
	if claims.Role == auth.RoleAdmin {
		return true
	}
	return claims.Role == auth.RoleRider && claims.RiderID != nil && *claims.RiderID == riderID
}

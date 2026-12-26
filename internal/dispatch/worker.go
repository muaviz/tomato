package dispatch

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/orders"
)

type Engine struct {
	pool           *pgxpool.Pool
	locStore       *locations.Store
	authSvc        *auth.Service
	cfg            config.Config
	logger         *slog.Logger
	workerCh       chan struct{}
	sweeperCh      chan struct{}
	wg             sync.WaitGroup
	onStatusChange func(ctx context.Context, ev orders.StatusEvent)
	computeETA     func(status string, hasRider bool, pickup, dropoff orders.Point, riderPos *orders.RiderLocationDTO) *int
	surgeMu        sync.Mutex
	surgeCache     SurgeStats
	surgeAt        time.Time
}

func NewEngine(
	pool *pgxpool.Pool,
	locStore *locations.Store,
	authSvc *auth.Service,
	cfg config.Config,
	logger *slog.Logger,
) *Engine {
	workers := cfg.DispatchWorkers
	if workers <= 0 {
		workers = 1
	}
	return &Engine{
		pool:      pool,
		locStore:  locStore,
		authSvc:   authSvc,
		cfg:       cfg,
		logger:    logger,
		workerCh:  make(chan struct{}, workers),
		sweeperCh: make(chan struct{}, 1),
	}
}

func (e *Engine) SetCallbacks(
	onStatusChange func(ctx context.Context, ev orders.StatusEvent),
	computeETA func(status string, hasRider bool, pickup, dropoff orders.Point, riderPos *orders.RiderLocationDTO) *int,
) {
	e.onStatusChange = onStatusChange
	e.computeETA = computeETA
}

func (e *Engine) WakeWorkers() {
	for i := 0; i < cap(e.workerCh); i++ {
		select {
		case e.workerCh <- struct{}{}:
		default:
			return
		}
	}
}

func (e *Engine) WakeSweeper() {
	select {
	case e.sweeperCh <- struct{}{}:
	default:
	}
}

func (e *Engine) WakeAll() {
	e.WakeWorkers()
	e.WakeSweeper()
}

func (e *Engine) Start(ctx context.Context) {
	for i := 0; i < cap(e.workerCh); i++ {
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			e.workerLoop(ctx)
		}()
	}
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		e.sweeperLoop(ctx)
	}()
	e.WakeAll()
}

func (e *Engine) Wait() {
	e.wg.Wait()
}

type claimedJob struct {
	OrderID       uuid.UUID
	AttemptCount  int
	RadiusStage   int
	TriedRiderIDs []uuid.UUID
}

func (e *Engine) workerLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.workerCh:
			for {
				if ctx.Err() != nil {
					return
				}
				job, err := e.claimJob(ctx)
				if err != nil {
					if ctx.Err() == nil {
						e.logger.Error("dispatch_claim_error", "error", err)
					}
					break
				}
				if job == nil {
					break
				}
				// Re-signal sibling workers immediately so bursts fan out across all workers.
				select {
				case e.workerCh <- struct{}{}:
				default:
				}
				e.processJob(ctx, *job)
			}
		}
	}
}

// claimJob acquires a short-lived lease via SKIP LOCKED and commits immediately
// so no Postgres lock is ever held while calling Redis.
func (e *Engine) claimJob(ctx context.Context) (*claimedJob, error) {
	leaseSecs := int(e.cfg.DispatchLease.Seconds())
	if leaseSecs <= 0 {
		leaseSecs = 15
	}
	var job claimedJob
	err := e.pool.QueryRow(ctx, `
		UPDATE dispatch_jobs
		SET locked_until = NOW() + make_interval(secs => $1),
		    attempt_count = attempt_count + 1,
		    updated_at = NOW()
		WHERE order_id = (
		    SELECT order_id FROM dispatch_jobs
		    WHERE next_attempt_at <= NOW()
		      AND (locked_until IS NULL OR locked_until <= NOW())
		    ORDER BY next_attempt_at ASC
		    LIMIT 1
		    FOR UPDATE SKIP LOCKED
		)
		RETURNING order_id, attempt_count, radius_stage, tried_rider_ids
	`, leaseSecs).Scan(&job.OrderID, &job.AttemptCount, &job.RadiusStage, &job.TriedRiderIDs)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func (e *Engine) processJob(ctx context.Context, job claimedJob) {
	var (
		status         string
		assignedRider  *uuid.UUID
		pickupLat      float64
		pickupLng      float64
		dropoffLat     float64
		dropoffLng     float64
		allowUnbatched bool
	)
	err := e.pool.QueryRow(ctx, `
		SELECT status, assigned_rider_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
		       COALESCE(ready_at <= NOW() - interval '2 seconds', true)
		FROM orders WHERE id = $1
	`, job.OrderID).Scan(&status, &assignedRider, &pickupLat, &pickupLng, &dropoffLat, &dropoffLng, &allowUnbatched)
	if errors.Is(err, pgx.ErrNoRows) || status != orders.StatusReady || assignedRider != nil {
		_, _ = e.pool.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id = $1`, job.OrderID)
		return
	}
	if err != nil {
		e.logger.Error("dispatch_read_order_error", "order_id", job.OrderID, "error", err)
		e.releaseJobRetry(ctx, job.OrderID, 1*time.Second)
		return
	}

	// If an active non-expired pending offer already exists, reschedule past its expiry without overwriting fresher schedules.
	var existingExpiry time.Time
	err = e.pool.QueryRow(ctx, `
		SELECT expires_at FROM dispatch_offers
		WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW()
		LIMIT 1
	`, job.OrderID).Scan(&existingExpiry)
	if err == nil {
		_, _ = e.pool.Exec(ctx, `
			UPDATE dispatch_jobs
			SET next_attempt_at = GREATEST(next_attempt_at, $2 + interval '1 second'),
			    locked_until = NULL,
			    updated_at = NOW()
			WHERE order_id = $1
		`, job.OrderID, existingExpiry)
		e.WakeSweeper()
		return
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		e.logger.Error("dispatch_check_offer_error", "order_id", job.OrderID, "error", err)
		e.releaseJobRetry(ctx, job.OrderID, 1*time.Second)
		return
	}

	stage := job.RadiusStage
	// Under surge, jump directly from stage 0 (3 km) to stage 1 (8 km) so orders match faster.
	if stage == 0 && len(e.cfg.RadiiKm) > 1 && e.getSurgeStats(ctx).SurgeRatio > 1.5 {
		stage = 1
	}
	if stage < 0 || stage >= len(e.cfg.RadiiKm) {
		stage = len(e.cfg.RadiiKm) - 1
	}

	nearby, err := e.locStore.FindNearbyOnline(ctx, pickupLat, pickupLng, e.cfg.RadiiKm[stage], e.cfg.GeoCounts[stage])
	if err != nil {
		e.logger.Error("dispatch_geo_error", "order_id", job.OrderID, "error", err)
		e.releaseJobRetry(ctx, job.OrderID, 1*time.Second)
		return
	}

	tried := make(map[uuid.UUID]struct{}, len(job.TriedRiderIDs))
	for _, id := range job.TriedRiderIDs {
		tried[id] = struct{}{}
	}
	candidates := make([]locations.NearbyRider, 0, len(nearby))
	for _, nr := range nearby {
		if _, seen := tried[nr.RiderID]; !seen {
			candidates = append(candidates, nr)
		}
	}

	newPickup := orders.Point{Lat: pickupLat, Lng: pickupLng}
	newDropoff := orders.Point{Lat: dropoffLat, Lng: dropoffLng}
	// Only allow unbatched busy cap=2 fallback on the widest radius stage so closer busy riders never beat distant idle/batch riders.
	chosen, err := e.pickEligibleRider(ctx, candidates, newPickup, newDropoff, allowUnbatched && stage == len(e.cfg.RadiiKm)-1)
	if err != nil {
		e.logger.Error("dispatch_filter_error", "order_id", job.OrderID, "error", err)
		e.releaseJobRetry(ctx, job.OrderID, 1*time.Second)
		return
	}

	if chosen == nil {
		// Expand search radius (and GeoCount) immediately, or reset after exhausting all stages.
		if stage+1 < len(e.cfg.RadiiKm) {
			_, _ = e.pool.Exec(ctx, `
				UPDATE dispatch_jobs
				SET radius_stage = $2, locked_until = NULL, next_attempt_at = NOW(), updated_at = NOW()
				WHERE order_id = $1
			`, job.OrderID, stage+1)
			e.WakeWorkers()
			return
		}
		retryMs := e.cfg.DispatchSaturationRetry.Milliseconds()
		_, _ = e.pool.Exec(ctx, `
			UPDATE dispatch_jobs
			SET tried_rider_ids = '{}'::uuid[],
			    radius_stage = 0,
			    locked_until = NULL,
			    next_attempt_at = NOW() + make_interval(secs => $2),
			    updated_at = NOW()
			WHERE order_id = $1
		`, job.OrderID, float64(retryMs)/1000.0)
		e.WakeSweeper()
		return
	}

	e.createOffer(ctx, job.OrderID, *chosen)
}

func (e *Engine) pickEligibleRider(ctx context.Context, candidates []locations.NearbyRider, newPickup, newDropoff orders.Point, allowUnbatched bool) (*uuid.UUID, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	idStrings := make([]string, len(candidates))
	for i, c := range candidates {
		idStrings[i] = c.RiderID.String()
	}
	rows, err := e.pool.Query(ctx, `
		SELECT r.id, r.active_count, r.capacity
		FROM riders r
		WHERE r.id = ANY($1::uuid[])
		  AND r.active_count < r.capacity
		  AND (
		      SELECT count(*) FROM dispatch_offers d
		      WHERE d.rider_id = r.id AND d.status = 'PENDING' AND d.expires_at > NOW()
		  ) < $2
	`, idStrings, e.cfg.MaxPendingOffersPerRider)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type riderLoad struct{ active, capacity int }
	loads := make(map[uuid.UUID]riderLoad, len(candidates))
	var batchIDs []string
	for rows.Next() {
		var rid uuid.UUID
		var ac, capVal int
		if err := rows.Scan(&rid, &ac, &capVal); err != nil {
			return nil, err
		}
		loads[rid] = riderLoad{active: ac, capacity: capVal}
		if ac == 1 && capVal == 2 {
			batchIDs = append(batchIDs, rid.String())
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()
	if len(loads) == 0 {
		return nil, nil
	}

	// Fetch existing active orders in one query for capacity-2 riders considered for 2-order route batching.
	existingByRider := make(map[uuid.UUID]activeOrderInfo, len(batchIDs))
	var posIDs []uuid.UUID
	if len(batchIDs) > 0 {
		oRows, err := e.pool.Query(ctx, `
			SELECT assigned_rider_id, status, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng
			FROM orders
			WHERE assigned_rider_id = ANY($1::uuid[]) AND status IN ('READY', 'PICKED_UP')
		`, batchIDs)
		if err != nil {
			return nil, err
		}
		for oRows.Next() {
			var rid uuid.UUID
			var info activeOrderInfo
			if err := oRows.Scan(&rid, &info.Status, &info.Pickup.Lat, &info.Pickup.Lng, &info.Dropoff.Lat, &info.Dropoff.Lng); err != nil {
				oRows.Close()
				return nil, err
			}
			existingByRider[rid] = info
			if info.Status == orders.StatusPickedUp {
				posIDs = append(posIDs, rid)
			}
		}
		if err := oRows.Err(); err != nil {
			oRows.Close()
			return nil, err
		}
		oRows.Close()
	}

	var posByRider map[uuid.UUID]*orders.RiderLocationDTO
	if len(posIDs) > 0 && e.locStore != nil {
		posByRider = e.locStore.GetRiderPositions(ctx, posIDs)
	}

	// Score eligible riders: distance_km + active_count*1.5 (+ 1.0km batch penalty so idle riders win ties).
	var (
		bestID    uuid.UUID
		bestScore float64
		found     bool
	)
	for _, nr := range candidates {
		rl, ok := loads[nr.RiderID]
		if !ok {
			continue
		}
		score := nr.DistanceKM + float64(rl.active)*activeLoadPenKM
		if rl.active == 1 && rl.capacity == 2 {
			existing, hasOrder := existingByRider[nr.RiderID]
			if !hasOrder {
				continue
			}
			var pos *orders.RiderLocationDTO
			if existing.Status == orders.StatusPickedUp {
				pos = posByRider[nr.RiderID]
			}
			if _, ok := BatchDetourKM(existing, pos, newPickup, newDropoff); !ok {
				if !allowUnbatched {
					continue
				}
				// Anti-starvation fallback after 2s in READY (widest radius stage only) so distant/opposite orders still match busy cap=2 riders.
				score += unbatchedPenKM
			} else {
				score += batchScorePenKM
			}
		}
		if !found || score < bestScore {
			bestID = nr.RiderID
			bestScore = score
			found = true
		}
	}
	if !found {
		return nil, nil
	}
	return &bestID, nil
}

// createOffer locks in strict ascending order: orders -> riders -> dispatch_jobs.
// Any retry/lock-release happens strictly AFTER the transaction returns so pool connections are never nested.
func (e *Engine) createOffer(ctx context.Context, orderID, riderID uuid.UUID) {
	delay, retry := e.createOfferTX(ctx, orderID, riderID)
	if retry {
		e.releaseJobRetry(ctx, orderID, delay)
	}
}

func (e *Engine) createOfferTX(ctx context.Context, orderID, riderID uuid.UUID) (time.Duration, bool) {
	offerTTLSecs := int(e.cfg.OfferTTL.Seconds())
	if offerTTLSecs <= 0 {
		offerTTLSecs = 30
	}

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return 500 * time.Millisecond, true
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		status        string
		assignedRider *uuid.UUID
	)
	if err := tx.QueryRow(ctx, `SELECT status, assigned_rider_id FROM orders WHERE id = $1 FOR UPDATE`, orderID).Scan(&status, &assignedRider); err != nil {
		return 500 * time.Millisecond, true
	}
	if status != orders.StatusReady || assignedRider != nil {
		if _, err := tx.Exec(ctx, `DELETE FROM dispatch_jobs WHERE order_id = $1`, orderID); err != nil {
			e.logger.Warn("dispatch_delete_job_failed", "order_id", orderID, "error", err)
			return 500 * time.Millisecond, true
		}
		if err := tx.Commit(ctx); err != nil {
			return 500 * time.Millisecond, true
		}
		return 0, false
	}

	var existingExpiry time.Time
	err = tx.QueryRow(ctx, `
		SELECT expires_at FROM dispatch_offers
		WHERE order_id = $1 AND status = 'PENDING' AND expires_at > NOW()
		LIMIT 1
	`, orderID).Scan(&existingExpiry)
	if err == nil {
		if _, err := tx.Exec(ctx, `
			UPDATE dispatch_jobs
			SET next_attempt_at = GREATEST(next_attempt_at, $2 + interval '1 second'),
			    locked_until = NULL,
			    updated_at = NOW()
			WHERE order_id = $1
		`, orderID, existingExpiry); err != nil {
			e.logger.Warn("dispatch_reschedule_job_failed", "order_id", orderID, "error", err)
			return 500 * time.Millisecond, true
		}
		if err := tx.Commit(ctx); err != nil {
			return 500 * time.Millisecond, true
		}
		e.WakeSweeper()
		return 0, false
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 500 * time.Millisecond, true
	}

	// Lock rider row FIRST so concurrent offer creation for the same rider serializes the pending-count check.
	var activeCount, capacity int
	if err := tx.QueryRow(ctx, `SELECT active_count, capacity FROM riders WHERE id = $1 FOR UPDATE`, riderID).Scan(&activeCount, &capacity); err != nil {
		return 500 * time.Millisecond, true
	}
	var pendingCount int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM dispatch_offers
		WHERE rider_id = $1 AND status = 'PENDING' AND expires_at > NOW()
	`, riderID).Scan(&pendingCount); err != nil {
		return 500 * time.Millisecond, true
	}
	if activeCount >= capacity || pendingCount >= e.cfg.MaxPendingOffersPerRider {
		return 0, true
	}

	offerID := uuid.New()
	if _, err := tx.Exec(ctx, `
		INSERT INTO dispatch_offers (id, order_id, rider_id, status, expires_at)
		VALUES ($1, $2, $3, 'PENDING', NOW() + make_interval(secs => $4))
	`, offerID, orderID, riderID, offerTTLSecs); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return 500 * time.Millisecond, true
		}
		e.logger.Error("dispatch_insert_offer_error", "order_id", orderID, "error", err)
		return 500 * time.Millisecond, true
	}

	if _, err := tx.Exec(ctx, `
		UPDATE dispatch_jobs
		SET tried_rider_ids = CASE WHEN NOT ($2 = ANY(tried_rider_ids)) THEN array_append(tried_rider_ids, $2) ELSE tried_rider_ids END,
		    locked_until = NULL,
		    next_attempt_at = NOW() + make_interval(secs => $3),
		    updated_at = NOW()
		WHERE order_id = $1
	`, orderID, riderID, offerTTLSecs+1); err != nil {
		return 500 * time.Millisecond, true
	}

	if err := tx.Commit(ctx); err != nil {
		return 500 * time.Millisecond, true
	}
	e.WakeSweeper()
	return 0, false
}

func (e *Engine) releaseJobRetry(ctx context.Context, orderID uuid.UUID, delay time.Duration) {
	if delay <= 0 {
		_, _ = e.pool.Exec(ctx, `
			UPDATE dispatch_jobs SET locked_until = NULL, next_attempt_at = NOW(), updated_at = NOW() WHERE order_id = $1
		`, orderID)
		e.WakeWorkers()
		return
	}
	_, _ = e.pool.Exec(ctx, `
		UPDATE dispatch_jobs
		SET locked_until = NULL, next_attempt_at = NOW() + make_interval(secs => $2), updated_at = NOW()
		WHERE order_id = $1
	`, orderID, delay.Seconds())
	e.WakeSweeper()
}

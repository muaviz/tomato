package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/dispatch"
	"github.com/muaviz/tomato/internal/eval"
	"github.com/muaviz/tomato/internal/locations"
	"github.com/muaviz/tomato/internal/orders"
	"github.com/muaviz/tomato/internal/payments"
	"github.com/muaviz/tomato/internal/ratelimit"
	"github.com/muaviz/tomato/internal/support"
	"github.com/muaviz/tomato/internal/tracking"
	"github.com/redis/go-redis/v9"
)

const maxBodyBytes = 1 << 20 // 1 MiB

type Server struct {
	Router      http.Handler
	API         huma.API
	Orders      *orders.Service
	Payments    *payments.WebhookHandler
	Locations   *locations.Store
	Dispatch    *dispatch.Engine
	TrackingHub *tracking.Hub
	Support     *support.Service
}

func New(cfg config.Config, pool *pgxpool.Pool, rdb *redis.Client, logger *slog.Logger) *Server {
	apierr.InstallHuma()

	tokens := auth.NewTokenManager(cfg.JWTSecret, cfg.JWTTTL)

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(requestIDHeaderMiddleware)
	r.Use(accessLogger(logger))
	r.Use(jsonRecoverer(logger))
	r.Use(corsMiddleware(cfg.CORSOrigins))
	r.Use(bodyLimitMiddleware(maxBodyBytes))
	r.Use(nonSSETimeoutMiddleware(15 * time.Second))
	r.Use(ratelimit.NewLimiter(rdb, tokens, logger).Middleware)

	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		apierr.WriteJSON(w, apierr.NotFound("route not found"))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		apierr.WriteJSON(w, apierr.New(http.StatusMethodNotAllowed, apierr.CodeMethodNotAllowed, "method not allowed"))
	})

	// Process-only liveness check (never hits Postgres or Redis — safe for 10-min keepalive pings).
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	})

	// Full readiness check (pings Postgres + Redis).
	r.Get("/readyz", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), 3*time.Second)
		defer cancel()

		pgErr := pool.Ping(ctx)
		redisErr := rdb.Ping(ctx).Err()
		status := http.StatusOK
		if pgErr != nil || redisErr != nil {
			status = http.StatusServiceUnavailable
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":       status == http.StatusOK,
			"postgres": pgErr == nil,
			"redis":    redisErr == nil,
		})
	})

	humaCfg := huma.DefaultConfig("Tomato Live API", "1.0.0")
	humaCfg.DocsPath = "/docs"
	humaCfg.OpenAPIPath = "/openapi"
	humaCfg.DocsRenderer = huma.DocsRendererScalar
	humaCfg.Info.Description = "Order dispatch, high-frequency rider locations, live tracking (SSE), signed payment webhooks, and grounded AI support."
	humaCfg.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		"bearerAuth": {
			Type:         "http",
			Scheme:       "bearer",
			BearerFormat: "JWT",
		},
	}

	api := humachi.New(r, humaCfg)

	authSvc := auth.NewService(pool, tokens)
	authSvc.RegisterRoutes(api)

	evalSvc := eval.NewService(pool, tokens, cfg.EnableEvalHooks)
	evalSvc.RegisterRoutes(api)

	locStore := locations.NewStore(rdb, pool, authSvc, cfg.RiderOnlineTTL, logger)
	locStore.RegisterRoutes(api)

	publishStatus := func(ctx context.Context, ev orders.StatusEvent) {
		tracking.PublishStatusEvent(ctx, locStore, ev)
	}
	computeETA := func(status string, hasRider bool, pickup, dropoff orders.Point, riderPos *orders.RiderLocationDTO) *int {
		eta, _ := tracking.ComputeETA(status, hasRider, pickup, dropoff, riderPos, cfg.AvgRiderSpeedKMH)
		return eta
	}

	dispatchEngine := dispatch.NewEngine(pool, locStore, authSvc, cfg, logger)
	dispatchEngine.SetCallbacks(publishStatus, computeETA)
	dispatchEngine.RegisterRoutes(api)
	dispatchEngine.RegisterStatsRoute(api)

	ordersSvc := orders.NewService(pool, authSvc, cfg.AvgRiderSpeedKMH, orders.Hooks{
		GetRiderPos:    locStore.GetRiderPos,
		ComputeETA:     computeETA,
		OnStatusChange: publishStatus,
		OnReady:        dispatchEngine.WakeAll,
		OnRiderFreed: func(ctx context.Context, riderID, orderID uuid.UUID) {
			locStore.RemoveActiveOrder(ctx, riderID, orderID)
			dispatchEngine.WakeAll()
		},
	})
	ordersSvc.RegisterRoutes(api)

	// Mount raw-body payment webhook directly on chi so exact request bytes are verified before parsing.
	paymentsHandler := payments.NewWebhookHandler(pool, cfg.PaymentWebhookSecret, cfg.WebhookTolerance, publishStatus)
	r.Post("/api/payments/webhook", paymentsHandler.ServeHTTP)
	payments.RegisterOpenAPI(api)

	// Mount SSE tracking directly on chi so auth/ownership JSON errors run before flushing 200 text/event-stream.
	trackingHub := tracking.NewHub(rdb, logger)
	sseHandler := tracking.NewSSEHandler(pool, locStore, authSvc, tokens, trackingHub, cfg.AvgRiderSpeedKMH, cfg.SSEHeartbeat)
	r.Get("/api/orders/{id}/track", sseHandler.ServeHTTP)
	tracking.RegisterOpenAPI(api)

	geminiClient := support.NewGeminiClient(cfg.GeminiBaseURL, cfg.GeminiModel, cfg.GeminiAPIKey, cfg.GeminiTimeout)
	supportSvc := support.NewService(pool, locStore, authSvc, geminiClient, cfg.AvgRiderSpeedKMH, logger)
	supportSvc.RegisterRoutes(api)

	return &Server{
		Router:      r,
		API:         api,
		Orders:      ordersSvc,
		Payments:    paymentsHandler,
		Locations:   locStore,
		Dispatch:    dispatchEngine,
		TrackingHub: trackingHub,
		Support:     supportSvc,
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status  int
	written bool
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.written = true
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	sr.written = true
	return sr.ResponseWriter.Write(p)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Unwrap lets http.NewResponseController reach the underlying writer for SSE Flush/SetWriteDeadline.
func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func accessLogger(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)
			// Log r.URL.Path only (never query string, so ?access_token= cannot leak into logs).
			logger.Info("http_request",
				"method", r.Method,
				"path", r.URL.Path,
				"status", rec.status,
				"duration_ms", time.Since(start).Milliseconds(),
				"request_id", middleware.GetReqID(r.Context()),
			)
		})
	}
}

func jsonRecoverer(logger *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					if rec == http.ErrAbortHandler {
						panic(rec)
					}
					logger.Error("panic_recovered",
						"error", rec,
						"stack", string(debug.Stack()),
						"request_id", middleware.GetReqID(r.Context()),
					)
					if sr, ok := w.(*statusRecorder); ok && sr.written {
						return
					}
					apierr.WriteJSON(w, apierr.Internal("internal server error"))
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

func corsMiddleware(origin string) func(http.Handler) http.Handler {
	if origin == "" {
		origin = "*"
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, X-Signature, Last-Event-ID")
			if r.Method == http.MethodOptions {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func requestIDHeaderMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id := middleware.GetReqID(r.Context()); id != "" {
			w.Header().Set("X-Request-ID", id)
		}
		next.ServeHTTP(w, r)
	})
}

func nonSSETimeoutMiddleware(timeout time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/track") {
				next.ServeHTTP(w, r)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func bodyLimitMiddleware(limit int64) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Body != nil {
				r.Body = http.MaxBytesReader(w, r.Body, limit)
			}
			next.ServeHTTP(w, r)
		})
	}
}

package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/muaviz/tomato/internal/config"
	"github.com/muaviz/tomato/internal/db"
	"github.com/muaviz/tomato/internal/server"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg, err := config.Load()
	if err != nil {
		logger.Error("config_invalid", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error("postgres_connect_failed", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	if err := db.Migrate(ctx, pool); err != nil {
		logger.Error("migrations_failed", "error", err)
		os.Exit(1)
	}

	redisOpt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		logger.Error("redis_url_invalid", "error", err)
		os.Exit(1)
	}
	redisOpt.PoolSize = 20
	redisOpt.MinIdleConns = 2
	redisOpt.DialTimeout = 5 * time.Second
	redisOpt.ReadTimeout = 3 * time.Second
	redisOpt.WriteTimeout = 3 * time.Second
	redisOpt.MaxRetries = 3
	redisOpt.ConnMaxLifetime = 30 * time.Minute
	redisOpt.ConnMaxIdleTime = 5 * time.Minute

	rdb := redis.NewClient(redisOpt)
	defer func() { _ = rdb.Close() }()

	if err := rdb.Ping(ctx).Err(); err != nil {
		logger.Error("redis_connect_failed", "error", err)
		os.Exit(1)
	}

	srv := server.New(cfg, pool, rdb, logger)
	if err := srv.Locations.ReconcileActiveOrders(ctx); err != nil {
		logger.Error("reconcile_active_orders_failed", "error", err)
	}
	srv.TrackingHub.Start(ctx)
	srv.Dispatch.Start(ctx)
	httpServer := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           srv.Router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      0, // SSE streams stay open indefinitely; non-SSE handlers enforce context timeouts.
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("server_starting", "addr", httpServer.Addr, "eval_hooks", cfg.EnableEvalHooks)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case err := <-errCh:
		logger.Error("server_failed", "error", err)
		os.Exit(1)
	case <-ctx.Done():
		logger.Info("server_shutting_down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("server_shutdown_error", "error", err)
		}
		srv.Dispatch.Wait()
		srv.TrackingHub.Close()
	}
}

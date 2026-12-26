package ratelimit

import (
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/muaviz/tomato/internal/apierr"
	"github.com/muaviz/tomato/internal/auth"
	"github.com/redis/go-redis/v9"
)

const (
	defaultGeneralRPM  = 120
	defaultLocationRPM = 60
	defaultSupportRPM  = 20
	windowSeconds      = 60
)

type Limiter struct {
	rdb         *redis.Client
	tokens      *auth.TokenManager
	logger      *slog.Logger
	generalRPM  int
	locationRPM int
	supportRPM  int
}

func NewLimiter(rdb *redis.Client, tokens *auth.TokenManager, logger *slog.Logger) *Limiter {
	return &Limiter{
		rdb:         rdb,
		tokens:      tokens,
		logger:      logger,
		generalRPM:  defaultGeneralRPM,
		locationRPM: defaultLocationRPM,
		supportRPM:  defaultSupportRPM,
	}
}

func (l *Limiter) SetLimits(generalRPM, locationRPM, supportRPM int) {
	if generalRPM > 0 {
		l.generalRPM = generalRPM
	}
	if locationRPM > 0 {
		l.locationRPM = locationRPM
	}
	if supportRPM > 0 {
		l.supportRPM = supportRPM
	}
}

// Middleware enforces per-actor fixed-window rate limits using Redis INCR + EXPIRE.
// Exempt routes (/healthz, /readyz, /docs, /openapi.json, /api/eval/*, /api/payments/webhook)
// and unauthenticated requests pass through untouched. Fails open on Redis error.
func (l *Limiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		if isExempt(path) {
			next.ServeHTTP(w, r)
			return
		}

		rawTok, ok := auth.ExtractBearer(r.Header.Get("Authorization"))
		if !ok {
			if strings.HasSuffix(path, "/track") {
				rawTok = strings.TrimSpace(r.URL.Query().Get("access_token"))
				ok = rawTok != ""
			}
		}
		if !ok {
			next.ServeHTTP(w, r)
			return
		}

		claims, err := l.tokens.Parse(rawTok)
		if err != nil {
			next.ServeHTTP(w, r)
			return
		}

		bucket, actorID, limit := l.classify(path, claims)
		if limit <= 0 {
			next.ServeHTTP(w, r)
			return
		}

		now := time.Now().Unix()
		win := now / windowSeconds
		key := fmt.Sprintf("rl:%s:%s:%d", bucket, actorID, win)

		pipe := l.rdb.Pipeline()
		incr := pipe.Incr(r.Context(), key)
		pipe.Expire(r.Context(), key, time.Duration(windowSeconds)*time.Second)
		if _, err := pipe.Exec(r.Context()); err != nil {
			if l.logger != nil {
				l.logger.Warn("ratelimit_redis_fail_open", "key", key, "error", err)
			}
			next.ServeHTTP(w, r)
			return
		}

		count := incr.Val()
		if count > int64(limit) {
			retryAfter := windowSeconds - (now % windowSeconds)
			if retryAfter <= 0 {
				retryAfter = 1
			}
			w.Header().Set("Retry-After", strconv.FormatInt(retryAfter, 10))
			apierr.WriteJSON(w, apierr.RateLimited(fmt.Sprintf("rate limit exceeded (%d requests per minute)", limit)))
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (l *Limiter) classify(path string, claims auth.Claims) (bucket, actorID string, limit int) {
	if strings.HasPrefix(path, "/api/riders/") && strings.HasSuffix(path, "/location") {
		id := claims.UserID.String()
		if claims.RiderID != nil {
			id = claims.RiderID.String()
		}
		return "location", id, l.locationRPM
	}
	if path == "/api/support/ask" {
		return "support", claims.UserID.String(), l.supportRPM
	}
	return "general", claims.UserID.String(), l.generalRPM
}

func isExempt(path string) bool {
	switch path {
	case "/healthz", "/readyz", "/docs", "/openapi.json", "/openapi.yaml", "/api/payments/webhook":
		return true
	}
	return strings.HasPrefix(path, "/api/eval/") || strings.HasPrefix(path, "/schemas/")
}

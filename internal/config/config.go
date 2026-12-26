package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	// Env-configurable fields (9 total).
	Port                 string
	DatabaseURL          string
	RedisURL             string
	JWTSecret            string
	PaymentWebhookSecret string
	EnableEvalHooks      bool
	GeminiAPIKey         string
	GeminiModel          string
	DispatchIdleInterval time.Duration

	// Fixed defaults (override on the struct directly inside tests).
	JWTTTL                   time.Duration
	WebhookTolerance         time.Duration
	OfferTTL                 time.Duration
	RiderOnlineTTL           time.Duration
	MaxPendingOffersPerRider int
	DispatchWorkers          int
	DispatchActiveInterval   time.Duration
	DispatchSaturationRetry  time.Duration
	DispatchLease            time.Duration
	RadiiKm                  []float64
	GeoCounts                []int
	AvgRiderSpeedKMH         float64
	SSEHeartbeat             time.Duration
	GeminiBaseURL            string
	GeminiTimeout            time.Duration
	CORSOrigins              string
}

func Defaults() Config {
	return Config{
		Port:                     "8080",
		GeminiModel:              "gemini-3.5-flash-lite",
		DispatchIdleInterval:     60 * time.Second,
		JWTTTL:                   24 * time.Hour,
		WebhookTolerance:         300 * time.Second,
		OfferTTL:                 30 * time.Second,
		RiderOnlineTTL:           60 * time.Second,
		MaxPendingOffersPerRider: 3,
		DispatchWorkers:          4,
		DispatchActiveInterval:   1 * time.Second,
		DispatchSaturationRetry:  2 * time.Second,
		DispatchLease:            15 * time.Second,
		RadiiKm:                  []float64{3, 8, 20},
		GeoCounts:                []int{50, 150, 500},
		AvgRiderSpeedKMH:         24.0,
		SSEHeartbeat:             15 * time.Second,
		GeminiBaseURL:            "https://generativelanguage.googleapis.com/v1beta",
		GeminiTimeout:            10 * time.Second,
		CORSOrigins:              "*",
	}
}

func Load() (Config, error) {
	cfg := Defaults()

	if v := strings.TrimSpace(os.Getenv("PORT")); v != "" {
		cfg.Port = v
	}
	cfg.DatabaseURL = strings.TrimSpace(os.Getenv("DATABASE_URL"))
	cfg.RedisURL = strings.TrimSpace(os.Getenv("REDIS_URL"))
	cfg.JWTSecret = os.Getenv("JWT_SECRET")
	cfg.PaymentWebhookSecret = os.Getenv("PAYMENT_WEBHOOK_SECRET")
	cfg.GeminiAPIKey = strings.TrimSpace(os.Getenv("GEMINI_API_KEY"))
	if v := strings.TrimSpace(os.Getenv("GEMINI_MODEL")); v != "" {
		cfg.GeminiModel = v
	}
	if v := strings.TrimSpace(os.Getenv("ENABLE_EVAL_HOOKS")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return cfg, fmt.Errorf("ENABLE_EVAL_HOOKS: %w", err)
		}
		cfg.EnableEvalHooks = b
	}
	if v := strings.TrimSpace(os.Getenv("DISPATCH_IDLE_INTERVAL")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return cfg, fmt.Errorf("DISPATCH_IDLE_INTERVAL: %w", err)
		}
		cfg.DispatchIdleInterval = d
	}

	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	var errs []error
	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if c.RedisURL == "" {
		errs = append(errs, errors.New("REDIS_URL is required"))
	}
	if len(c.JWTSecret) < 32 {
		errs = append(errs, errors.New("JWT_SECRET must be at least 32 bytes"))
	}
	if c.PaymentWebhookSecret == "" {
		errs = append(errs, errors.New("PAYMENT_WEBHOOK_SECRET is required"))
	}
	if c.JWTSecret != "" && c.JWTSecret == c.PaymentWebhookSecret {
		errs = append(errs, errors.New("JWT_SECRET must not equal PAYMENT_WEBHOOK_SECRET"))
	}
	if len(c.RadiiKm) == 0 || len(c.RadiiKm) != len(c.GeoCounts) {
		errs = append(errs, errors.New("RadiiKm and GeoCounts must be non-empty and equal length"))
	}
	for i, r := range c.RadiiKm {
		if r <= 0 {
			errs = append(errs, fmt.Errorf("RadiiKm[%d] must be > 0", i))
		}
	}
	for i, cnt := range c.GeoCounts {
		if cnt <= 0 {
			errs = append(errs, fmt.Errorf("GeoCounts[%d] must be > 0", i))
		}
	}
	if c.DispatchIdleInterval <= 0 {
		errs = append(errs, errors.New("DISPATCH_IDLE_INTERVAL must be > 0"))
	}
	return errors.Join(errs...)
}

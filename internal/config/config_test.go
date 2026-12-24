package config

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	base := func() Config {
		c := Defaults()
		c.DatabaseURL = "postgres://tomato:tomato@localhost:5432/tomato?sslmode=disable"
		c.RedisURL = "redis://localhost:6379/0"
		c.JWTSecret = strings.Repeat("a", 32)
		c.PaymentWebhookSecret = "whsec_different_value"
		return c
	}

	if err := base().Validate(); err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"missing db", func(c *Config) { c.DatabaseURL = "" }},
		{"missing redis", func(c *Config) { c.RedisURL = "" }},
		{"short jwt secret", func(c *Config) { c.JWTSecret = "too-short" }},
		{"missing webhook secret", func(c *Config) { c.PaymentWebhookSecret = "" }},
		{"reused webhook secret", func(c *Config) { c.PaymentWebhookSecret = c.JWTSecret }},
		{"mismatched radii/counts", func(c *Config) { c.GeoCounts = []int{50, 100} }},
		{"zero radius", func(c *Config) { c.RadiiKm = []float64{0, 8, 20} }},
		{"zero geo count", func(c *Config) { c.GeoCounts = []int{50, 0, 500} }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := base()
			tc.mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

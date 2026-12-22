// Package config reads settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Addr            string
	MetricsAddr     string
	DatabaseURL     string
	AdminToken      string
	Workers         int
	DeliveryTimeout time.Duration
	MaxAttempts     int
	RetryBase       time.Duration
	RetryMax        time.Duration
}

// Load reports every invalid setting at once.
func Load() (Config, error) {
	c := Config{
		Addr:        envOr("ADDR", ":8080"),
		MetricsAddr: envOr("METRICS_ADDR", ":9090"),
		DatabaseURL: os.Getenv("DATABASE_URL"),
		AdminToken:  os.Getenv("ADMIN_TOKEN"),
	}
	var errs []error
	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if c.AdminToken == "" {
		errs = append(errs, errors.New("ADMIN_TOKEN is required"))
	}
	positiveInt := func(key, fallback string) int {
		n, err := strconv.Atoi(envOr(key, fallback))
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("%s must be a positive integer, got %q", key, os.Getenv(key)))
		}
		return n
	}
	positiveDuration := func(key, fallback string) time.Duration {
		d, err := time.ParseDuration(envOr(key, fallback))
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be a positive duration such as 10s, got %q", key, os.Getenv(key)))
		}
		return d
	}
	c.Workers = positiveInt("WORKERS", "8")
	c.DeliveryTimeout = positiveDuration("DELIVERY_TIMEOUT", "10s")
	c.MaxAttempts = positiveInt("MAX_ATTEMPTS", "12")
	c.RetryBase = positiveDuration("RETRY_BASE_DELAY", "5s")
	c.RetryMax = positiveDuration("RETRY_MAX_DELAY", "1h")
	return c, errors.Join(errs...)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

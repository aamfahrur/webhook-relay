// Command relay runs the webhook relay service.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aamfahrur/webhook-relay/internal/config"
	"github.com/aamfahrur/webhook-relay/internal/delivery"
	"github.com/aamfahrur/webhook-relay/internal/httpapi"
	"github.com/aamfahrur/webhook-relay/internal/metrics"
	"github.com/aamfahrur/webhook-relay/internal/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("relay stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()
	st := store.New(db)
	if err := st.Migrate(ctx); err != nil {
		return err
	}

	m := metrics.New()
	m.WatchQueue(st.Stats)
	pool := delivery.NewPool(st, log, m, delivery.Config{
		Workers:     cfg.Workers,
		Timeout:     cfg.DeliveryTimeout,
		MaxAttempts: cfg.MaxAttempts,
		RetryBase:   cfg.RetryBase,
		RetryMax:    cfg.RetryMax,
	})
	poolDone := make(chan struct{})
	go func() {
		defer close(poolDone)
		pool.Run(ctx)
	}()

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           httpapi.New(st, log, m, cfg.AdminToken, pool.Notify),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
	}
	// A separate port keeps metrics private when the main one is public.
	metricsSrv := &http.Server{Addr: cfg.MetricsAddr, Handler: m.Handler(), ReadHeaderTimeout: 5 * time.Second}
	defer metricsSrv.Close()

	srvErr := make(chan error, 2)
	go func() { srvErr <- srv.ListenAndServe() }()
	go func() { srvErr <- metricsSrv.ListenAndServe() }()
	log.Info("relay started", "addr", cfg.Addr, "metrics_addr", cfg.MetricsAddr, "workers", cfg.Workers)

	select {
	case err = <-srvErr:
		stop() // also stops the pool
	case <-ctx.Done():
		log.Info("shutting down")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		err = srv.Shutdown(shutdownCtx)
	}
	<-poolDone
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

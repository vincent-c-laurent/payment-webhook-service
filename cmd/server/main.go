package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"webhook-service/internal/api"
	"webhook-service/internal/store"
	"webhook-service/internal/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" { // the container image has no curl
		res, err := http.Get("http://127.0.0.1" + port(env("LISTEN_ADDR", ":8080")) + "/readyz")
		if err != nil || res.StatusCode != 200 {
			os.Exit(1)
		}
		return
	}
	if err := run(log); err != nil {
		log.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	var bad []error
	dur := func(k, d string) time.Duration {
		v, err := time.ParseDuration(env(k, d))
		if err != nil || v <= 0 {
			bad = append(bad, fmt.Errorf("%s must be a duration above zero, such as 5s", k))
		}
		return v
	}
	num := func(k, d string) int {
		v, err := strconv.Atoi(env(k, d))
		if err != nil || v <= 0 {
			bad = append(bad, fmt.Errorf("%s must be a whole number above zero", k))
		}
		return v
	}
	var secrets []string
	for s := range strings.SplitSeq(os.Getenv("WEBHOOK_SECRETS"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			secrets = append(secrets, s)
		}
	}
	if len(secrets) == 0 {
		bad = append(bad, errors.New("WEBHOOK_SECRETS is required"))
	}
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		bad = append(bad, errors.New("DATABASE_URL is required"))
	}
	cfg := worker.Config{
		Count:         num("WORKERS", "8"),
		MaxAttempts:   num("MAX_ATTEMPTS", "8"),
		BackoffBase:   dur("BACKOFF_BASE", "2s"),
		BackoffMax:    dur("BACKOFF_MAX", "1h"),
		Lease:         dur("LEASE", "60s"),
		Poll:          dur("POLL_INTERVAL", "1s"),
		Timeout:       dur("DOWNSTREAM_TIMEOUT", "10s"),
		DownstreamURL: os.Getenv("DOWNSTREAM_URL"),
	}
	conns, grace, tolerance := num("DB_MAX_CONNS", "20"), dur("SHUTDOWN_TIMEOUT", "25s"), dur("SIGNATURE_TOLERANCE", "5m")
	if cfg.Lease < 2*cfg.Timeout {
		bad = append(bad, errors.New("LEASE must be at least twice DOWNSTREAM_TIMEOUT"))
	}
	if len(bad) > 0 {
		return errors.Join(bad...)
	}

	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	db, err := store.Open(stop, dbURL, int32(conns))
	if err != nil {
		return err
	}
	defer db.Close()
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(time.Second) { // the database may still be starting
		if err = db.Migrate(stop); err == nil {
			break
		}
		if time.Now().After(deadline) || stop.Err() != nil {
			return fmt.Errorf("database: %w", err)
		}
		log.Warn("database not ready, trying again", "error", err)
	}

	pool := worker.New(cfg, db, log)
	srv := &api.Server{DB: db, Log: log, Secrets: secrets, Tolerance: tolerance, AdminToken: os.Getenv("ADMIN_TOKEN"), Wake: pool.Wake}
	hs := &http.Server{Addr: env("LISTEN_ADDR", ":8080"), Handler: srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: time.Minute}

	// Workers stop after the HTTP side, so an event accepted during shutdown can still be handled.
	workCtx, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	workDone := make(chan struct{})
	go func() { pool.Run(workCtx); close(workDone) }()
	failed := make(chan error, 1)
	go func() { failed <- hs.ListenAndServe() }()
	log.Info("service started", "addr", hs.Addr, "workers", cfg.Count)

	select {
	case err := <-failed:
		return err
	case <-stop.Done():
	}
	log.Info("shutdown started")
	srv.Stopping.Store(true)
	ctx, cancelGrace := context.WithTimeout(context.Background(), grace)
	defer cancelGrace()
	if err := hs.Shutdown(ctx); err != nil {
		log.Warn("some requests were cut off", "error", err)
	}
	stopWork()
	select {
	case <-workDone:
		log.Info("shutdown finished")
		return nil
	case <-ctx.Done():
		return errors.New("jobs still running at the shutdown limit; they run again after their lease ends")
	}
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func port(addr string) string { return addr[strings.LastIndex(addr, ":"):] }

// Package worker turns stored events into payment records and downstream notices.
package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"webhook-service/internal/store"
	"webhook-service/internal/webhook"
)

type Config struct {
	Count         int
	MaxAttempts   int
	BackoffBase   time.Duration
	BackoffMax    time.Duration
	Lease         time.Duration
	Poll          time.Duration
	DownstreamURL string // empty: record payments only
	Timeout       time.Duration
}

type Pool struct {
	cfg  Config
	db   *store.Store
	log  *slog.Logger
	http *http.Client
	wake chan struct{}
}

func New(cfg Config, db *store.Store, log *slog.Logger) *Pool {
	return &Pool{cfg, db, log, &http.Client{Timeout: cfg.Timeout}, make(chan struct{}, 1)}
}

// Wake tells an idle worker that there is a new event. It never blocks.
func (p *Pool) Wake() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Run takes jobs until ctx ends. It then finishes the jobs in hand and returns.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range p.cfg.Count {
		wg.Go(func() { p.loop(ctx) })
	}
	wg.Wait()
}

func (p *Pool) loop(ctx context.Context) {
	timer := time.NewTicker(p.cfg.Poll)
	defer timer.Stop()
	for ctx.Err() == nil {
		// One job for each claim: a job never waits behind a slow one while its lease runs.
		// A shutdown does not cut the claim off, or the job would sit until its lease ends.
		claimCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		jobs, err := p.db.Claim(claimCtx, 1, p.cfg.Lease)
		cancel()
		if err != nil {
			p.log.Error("claim failed", "error", err)
		}
		if len(jobs) == 1 {
			p.Wake() // there may be more: get a second worker going
			p.handle(context.WithoutCancel(ctx), jobs[0])
			continue
		}
		select {
		case <-ctx.Done():
		case <-p.wake:
		case <-timer.C:
		}
	}
}

type permanent struct{ error }

func (p *Pool) handle(ctx context.Context, j store.Job) {
	ctx, cancel := context.WithTimeout(ctx, p.cfg.Lease)
	defer cancel()
	log := p.log.With("event_id", j.ID, "type", j.Type, "attempt", j.Attempts)

	err := p.process(ctx, j)
	var perm permanent
	var result string
	var save error
	switch {
	case err == nil:
		result, save = "done", p.db.Done(ctx, j, false)
	case errors.Is(err, webhook.ErrIgnored):
		result, save = "ignored", p.db.Done(ctx, j, true)
	case errors.Is(err, store.ErrLeaseLost):
		save = err
	case errors.As(err, &perm) || j.Attempts >= p.cfg.MaxAttempts:
		result, save = "dead", p.db.Dead(ctx, j, err.Error())
	default:
		wait := Backoff(j.Attempts, p.cfg.BackoffBase, p.cfg.BackoffMax)
		log = log.With("wait_ms", wait.Milliseconds())
		result, save = "retry", p.db.Retry(ctx, j, wait, err.Error())
	}
	switch {
	case save != nil: // the lease ends and the event is tried again
		log.Warn("result not saved", "error", save)
	case err != nil && result != "ignored":
		log.Warn("event failed", "result", result, "error", err)
	default:
		log.Info("event finished", "result", result)
	}
}

func (p *Pool) process(ctx context.Context, j store.Job) error {
	if j.Attempts > p.cfg.MaxAttempts {
		return permanent{errors.New("worker stopped during every attempt")}
	}
	notice := j.Notice
	if !j.Applied {
		change, err := webhook.ParseChange(j.Body)
		if errors.Is(err, webhook.ErrIgnored) {
			return err
		} else if err != nil {
			return permanent{err}
		}
		var conflict store.ConflictError
		if notice, err = p.db.Apply(ctx, j, change); errors.As(err, &conflict) {
			return permanent{err}
		} else if err != nil {
			return err
		}
	}
	if notice == nil || p.cfg.DownstreamURL == "" {
		return nil
	}
	return p.notify(ctx, j.ID, notice)
}

// notify tells the downstream system. The key stays the same on every attempt,
// so the receiver can ignore a repeat.
func (p *Pool) notify(ctx context.Context, key string, notice []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.cfg.DownstreamURL, bytes.NewReader(notice))
	if err != nil {
		return permanent{err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	res, err := p.http.Do(req)
	if err != nil {
		return fmt.Errorf("downstream did not answer: %w", err)
	}
	defer res.Body.Close()
	io.Copy(io.Discard, io.LimitReader(res.Body, 1<<16))
	err = fmt.Errorf("downstream answered %d", res.StatusCode)
	switch {
	case res.StatusCode < 300:
		return nil
	case res.StatusCode < 500 && res.StatusCode != 408 && res.StatusCode != 409 && res.StatusCode != 425 && res.StatusCode != 429:
		return permanent{err}
	}
	return err
}

// Backoff doubles the wait after each attempt, up to max, and takes a random
// point in the upper half so that failed events do not all come back together.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	d := max
	if attempt < 30 && base<<(attempt-1) < max {
		d = base << (attempt - 1)
	}
	return d/2 + rand.N(d/2+1)
}

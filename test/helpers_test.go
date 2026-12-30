// Package test runs the real service binary against a real PostgreSQL server.
package test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"webhook-service/internal/webhook"
)

const secret = "whsec_integration"

var binary, adminURL string

func TestMain(m *testing.M) {
	adminURL = os.Getenv("TEST_DATABASE_URL")
	if adminURL == "" {
		fmt.Println("TEST_DATABASE_URL is not set. Run: scripts/with-postgres.sh go test ./...")
		os.Exit(1)
	}
	dir, _ := os.MkdirTemp("", "webhook")
	binary = filepath.Join(dir, "server")
	args := []string{"build", "-o", binary}
	if os.Getenv("RACE") != "" {
		args = append(args, "-race")
	}
	if out, err := exec.Command("go", append(args, "../cmd/server")...).CombinedOutput(); err != nil {
		fmt.Println(string(out))
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type env struct {
	t    *testing.T
	url  string
	db   *pgxpool.Pool
	name string
}

func newEnv(t *testing.T) *env {
	ctx := context.Background()
	name := fmt.Sprintf("t%d", time.Now().UnixNano())
	admin, err := pgxpool.New(ctx, adminURL)
	must(t, err)
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	must(t, err)
	cfg, _ := pgxpool.ParseConfig(adminURL)
	cfg.ConnConfig.Database = name
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	t.Cleanup(func() {
		db.Close()
		admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		admin.Close()
	})
	c := cfg.ConnConfig
	return &env{t, fmt.Sprintf("postgres://%s@%s:%d/%s?sslmode=disable", c.User, c.Host, c.Port, name), db, name}
}

type service struct {
	cmd  *exec.Cmd
	base string
	logs *bytes.Buffer
}

func (e *env) start(extra ...string) *service {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(e.t, err)
	addr := l.Addr().String()
	l.Close()
	s := &service{exec.Command(binary), "http://" + addr, &bytes.Buffer{}}
	s.cmd.Env = append([]string{"DATABASE_URL=" + e.url, "WEBHOOK_SECRETS=" + secret + ",whsec_older", "LISTEN_ADDR=" + addr,
		"ADMIN_TOKEN=admin", "BACKOFF_BASE=50ms", "BACKOFF_MAX=1s", "POLL_INTERVAL=20ms", "LEASE=2s", "DOWNSTREAM_TIMEOUT=1s",
		"MAX_ATTEMPTS=4"}, extra...)
	s.cmd.Stdout, s.cmd.Stderr = s.logs, s.logs
	must(e.t, s.cmd.Start())
	e.t.Cleanup(func() {
		s.kill()
		if e.t.Failed() {
			e.t.Log(s.logs.String())
		}
		if bytes.Contains(s.logs.Bytes(), []byte("DATA RACE")) {
			e.t.Error("data race in the service")
		}
	})
	eventually(e.t, "service is ready", func() bool {
		r, err := http.Get(s.base + "/readyz")
		if err != nil {
			return false
		}
		r.Body.Close()
		return r.StatusCode == 200
	})
	return s
}

// kill is SIGKILL: the process gets no chance to clean up.
func (s *service) kill() { s.cmd.Process.Kill(); s.cmd.Wait() }

func (s *service) terminate() error { s.cmd.Process.Signal(syscall.SIGTERM); return s.cmd.Wait() }

var client = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 100}}

func (s *service) post(header string, body []byte) (int, string, error) {
	req, _ := http.NewRequest("POST", s.base+"/webhooks/payments", bytes.NewReader(body))
	if header != "" {
		req.Header.Set("Stripe-Signature", header)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer res.Body.Close()
	var out map[string]string
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return 0, "", err
	}
	return res.StatusCode, out["result"], nil
}

func (s *service) send(t *testing.T, body []byte, want string) {
	t.Helper()
	code, result, err := s.post(webhook.Sign(secret, time.Now(), body), body)
	if err != nil || code != 200 || result != want {
		t.Fatalf("got %d %q %v, want 200 %q", code, result, err, want)
	}
}

func (s *service) admin(method, path, token string) (int, string) {
	req, _ := http.NewRequest(method, s.base+path, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := client.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b)
}

func event(id, typ string, object map[string]any) []byte {
	b, _ := json.Marshal(map[string]any{"id": id, "object": "event", "type": typ, "created": 1764547200, "data": map[string]any{"object": object}})
	return b
}

func paid(id, payment string, amount int) []byte {
	return event(id, "payment_intent.succeeded", map[string]any{"id": payment, "currency": "usd", "amount": amount, "amount_received": amount})
}

func failed(id, payment string) []byte {
	return event(id, "payment_intent.payment_failed", map[string]any{"id": payment, "currency": "usd", "amount": 1000})
}

func refunded(id, payment string, total int) []byte {
	return event(id, "charge.refunded", map[string]any{"id": "ch_1", "payment_intent": payment, "currency": "usd", "amount": 1000, "amount_refunded": total})
}

// downstream is the system that acts on a payment, for example a shop that ships the order.
type downstream struct {
	*httptest.Server
	mu    sync.Mutex
	calls map[string][]time.Time
}

func newDownstream(t *testing.T, answer func(key string, call int) int) *downstream {
	d := &downstream{calls: map[string][]time.Time{}}
	d.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		d.mu.Lock()
		d.calls[key] = append(d.calls[key], time.Now())
		n := len(d.calls[key])
		d.mu.Unlock()
		w.WriteHeader(answer(key, n))
	}))
	t.Cleanup(func() { d.CloseClientConnections(); d.Close() })
	return d
}

func (d *downstream) count(key string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.calls[key])
}
func (d *downstream) keys() int { d.mu.Lock(); defer d.mu.Unlock(); return len(d.calls) }

func ok(string, int) int { return 200 }

func (e *env) int(sql string, args ...any) (n int) {
	e.t.Helper()
	must(e.t, e.db.QueryRow(context.Background(), sql, args...).Scan(&n))
	return n
}

func (e *env) text(sql string, args ...any) (s string) {
	e.t.Helper()
	must(e.t, e.db.QueryRow(context.Background(), sql, args...).Scan(&s))
	return s
}

func (e *env) settled() {
	e.t.Helper()
	eventually(e.t, "all events are finished", func() bool {
		return e.int(`SELECT count(*) FROM webhook_events WHERE state IN ('pending','processing')`) == 0
	})
}

func (e *env) want(what string, got, want int) {
	e.t.Helper()
	if got != want {
		e.t.Errorf("%s: got %d, want %d", what, got, want)
	}
}

func eventually(t *testing.T, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out waiting until %s", what)
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// outage closes one database and cuts its connections, or opens it again.
func outage(t *testing.T, name string, down bool) {
	t.Helper()
	ctx := context.Background()
	admin, err := pgxpool.New(ctx, adminURL)
	must(t, err)
	defer admin.Close()
	_, err = admin.Exec(ctx, fmt.Sprintf("ALTER DATABASE %s ALLOW_CONNECTIONS %t", name, !down))
	must(t, err)
	if down {
		_, err = admin.Exec(ctx, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1", name)
		must(t, err)
	}
}

// Command simulate plays the payment provider and the downstream system.
//
//	simulate batch   sends 1,000 deliveries with repeats, forgeries, wrong order, a downstream that fails
//	                 and one SIGKILL of the service in the middle. Writes every delivery to a JSON file.
//	simulate load    sends valid new events as fast as the service answers and reports the times.
//
// It needs an empty database in DATABASE_URL and the service binary in -server.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"webhook-service/internal/webhook"
)

const secret = "whsec_simulation"

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: simulate batch|load [flags]")
		os.Exit(2)
	}
	f := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	bin := f.String("server", "bin/server", "service binary")
	out := f.String("out", "", "JSON result file")
	seed := f.Uint64("seed", 7, "random seed for the batch")
	clients := f.Int("clients", 32, "parallel connections for the load test")
	length := f.Duration("for", 30*time.Second, "length of the load test")
	f.Parse(os.Args[2:])
	db, err := pgxpool.New(context.Background(), os.Getenv("DATABASE_URL"))
	check(err)
	defer db.Close()
	var result any
	if os.Args[1] == "batch" {
		result = batch(*bin, db, *seed)
	} else {
		result = load(*bin, db, *clients, *length)
	}
	if *out != "" {
		b, err := json.Marshal(result)
		check(err)
		check(os.WriteFile(*out, b, 0o644))
	}
}

type service struct {
	cmd  *exec.Cmd
	addr string
}

func start(bin, addr string, extra ...string) *service {
	log, err := os.OpenFile("simulate.log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	check(err)
	s := &service{exec.Command(bin), addr}
	s.cmd.Env = append([]string{"DATABASE_URL=" + os.Getenv("DATABASE_URL"), "WEBHOOK_SECRETS=" + secret, "LISTEN_ADDR=" + addr}, extra...)
	s.cmd.Stdout, s.cmd.Stderr = log, log
	check(s.cmd.Start())
	for range 500 {
		if r, err := http.Get("http://" + addr + "/readyz"); err == nil {
			r.Body.Close()
			if r.StatusCode == 200 {
				return s
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	panic("service did not start, see simulate.log")
}

func freeAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	defer l.Close()
	return l.Addr().String()
}

var client = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 512, MaxConnsPerHost: 512}}

func post(addr, header string, body []byte) (int, string) {
	req, _ := http.NewRequest("POST", "http://"+addr+"/webhooks/payments", bytes.NewReader(body))
	req.Header.Set("Stripe-Signature", header)
	res, err := client.Do(req)
	if err != nil {
		return 0, ""
	}
	defer res.Body.Close()
	var a map[string]string
	json.NewDecoder(res.Body).Decode(&a)
	return res.StatusCode, a["result"]
}

// ---- batch ----

type Delivery struct {
	N       int    `json:"n"`
	Event   string `json:"event"`
	Payment string `json:"payment"`
	Type    string `json:"type"`
	Amount  int    `json:"amount"` // cents
	Forged  string `json:"forged,omitempty"`
	Status  int    `json:"status"` // 0: no answer, the service was down
	Result  string `json:"result"`
	body    []byte
}

func batch(bin string, db *pgxpool.Pool, seed uint64) any {
	const total, killAt = 1000, 400
	r := rand.New(rand.NewPCG(seed, 1))
	var plan []Delivery
	id := 0
	add := func(typ, payment string, amount int, object map[string]any) {
		id++
		ev := fmt.Sprintf("evt_%04d", id)
		b, _ := json.Marshal(map[string]any{"id": ev, "object": "event", "type": typ, "created": 1764547200 + id, "data": map[string]any{"object": object}})
		plan = append(plan, Delivery{Event: ev, Payment: payment, Type: typ, Amount: amount, body: b})
	}
	const payments = 520
	for i := 1; i <= payments; i++ {
		p, amount := fmt.Sprintf("pi_%04d", i), 500+r.IntN(200)*100
		if r.IntN(10) == 0 { // the card fails once before it works
			add("payment_intent.payment_failed", p, amount, map[string]any{"id": p, "currency": "usd", "amount": amount})
		}
		add("payment_intent.succeeded", p, amount, map[string]any{"id": p, "currency": "usd", "amount": amount, "amount_received": amount})
		if r.IntN(12) == 0 {
			add("charge.refunded", p, amount, map[string]any{"id": "ch_" + p, "payment_intent": p, "currency": "usd", "amount": amount, "amount_refunded": amount})
		}
	}
	unique := len(plan)
	for range 60 { // forged: a real looking body that the provider did not sign
		d := plan[r.IntN(unique)]
		d.Forged = []string{"wrong secret", "changed amount", "old signature"}[r.IntN(3)]
		plan = append(plan, d)
	}
	for range total - len(plan) - 40 { // repeats; 40 places stay free for deliveries that get no answer
		plan = append(plan, plan[r.IntN(unique)])
	}
	r.Shuffle(len(plan), func(i, j int) { plan[i], plan[j] = plan[j], plan[i] })

	// Downstream: 1 in 8 events fails one to three times, 6 fail until the end of the run,
	// and 1 in 10 is acted on but the answer is lost, so the service has to call again.
	var mu sync.Mutex
	calls, acted := map[string]int{}, map[string]int{}
	var repaired atomic.Bool
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		io.Copy(io.Discard, q.Body)
		key := q.Header.Get("Idempotency-Key")
		var n int
		fmt.Sscanf(key, "evt_%d", &n)
		mu.Lock()
		defer mu.Unlock()
		calls[key]++
		switch {
		case n%100 == 50 && !repaired.Load():
			w.WriteHeader(500)
		case n%8 == 3 && calls[key] <= 1+n%3:
			w.WriteHeader(503)
		default:
			if acted[key] == 0 {
				acted[key]++
			}
			if n%10 == 7 && calls[key] == 1 {
				w.WriteHeader(502)
			}
		}
	}))
	defer down.Close()
	addr := freeAddr()
	opts := []string{"DOWNSTREAM_URL=" + down.URL, "BACKOFF_BASE=50ms", "BACKOFF_MAX=2s", "MAX_ATTEMPTS=6", "LEASE=2s",
		"DOWNSTREAM_TIMEOUT=1s", "POLL_INTERVAL=50ms", "ADMIN_TOKEN=admin"}
	s := start(bin, addr, opts...)

	var sent []Delivery
	var smu sync.Mutex
	var unanswered []Delivery
	send := func(n int, d Delivery) {
		at, key, body := time.Now(), secret, d.body
		switch d.Forged {
		case "wrong secret":
			key = "whsec_guess"
		case "old signature":
			at = at.Add(-time.Hour)
		}
		h := webhook.Sign(key, at, body)
		if d.Forged == "changed amount" {
			body = bytes.Replace(body, []byte(`"amount`), []byte(`"amount_received":99999900,"amount`), 1)
		}
		d.N = n
		d.Status, d.Result = post(addr, h, body)
		smu.Lock()
		sent = append(sent, d)
		if d.Status == 0 {
			unanswered = append(unanswered, d)
		}
		smu.Unlock()
	}
	// Eight connections, as a provider sends in parallel.
	run := func(list []Delivery, from int) {
		ch := make(chan int)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for i := range ch {
					send(from+i+1, list[i])
				}
			})
		}
		for i := range list {
			ch <- i
		}
		close(ch)
		wg.Wait()
	}
	run(plan[:killAt], 0)
	killed := make(chan struct{})
	go func() { time.Sleep(3 * time.Millisecond); s.cmd.Process.Kill(); s.cmd.Wait(); close(killed) }()
	run(plan[killAt:killAt+30], killAt) // these meet the crash
	<-killed
	var waiting int
	check(db.QueryRow(context.Background(), `SELECT count(*) FROM webhook_events WHERE state IN ('pending','processing')`).Scan(&waiting))
	s = start(bin, addr, opts...)
	run(plan[killAt+30:], killAt+30)
	again := unanswered
	unanswered = nil
	run(again, len(plan))
	n := len(plan) + len(again)
	var fill []Delivery
	for range total - n {
		fill = append(fill, plan[r.IntN(len(plan))])
	}
	run(fill, n)
	if len(sent) != total || len(unanswered) != 0 {
		panic(fmt.Sprintf("sent %d, unanswered %d", len(sent), len(unanswered)))
	}
	settle(db)

	ctx := context.Background()
	type Event struct {
		ID         string `json:"id"`
		State      string `json:"state"`
		Outcome    string `json:"outcome"`
		Deliveries int    `json:"deliveries"`
		Attempts   int    `json:"attempts"`
		LastError  string `json:"last_error,omitempty"`
	}
	var events []Event
	rows, err := db.Query(ctx, `SELECT id, state, COALESCE(outcome,''), deliveries, attempts, COALESCE(last_error,'') FROM webhook_events ORDER BY id`)
	check(err)
	for rows.Next() {
		var e Event
		check(rows.Scan(&e.ID, &e.State, &e.Outcome, &e.Deliveries, &e.Attempts, &e.LastError))
		events = append(events, e)
	}
	check(rows.Err())
	num := func(sql string) (v int) { check(db.QueryRow(ctx, sql).Scan(&v)); return }
	sum := map[string]int{
		"deliveries": len(sent), "payments_sent": payments, "waiting_at_crash": waiting,
		"events_stored": num(`SELECT count(*) FROM webhook_events`), "payments_recorded": num(`SELECT count(*) FROM payments`),
		"payments_confirmed":      num(`SELECT count(*) FROM payments WHERE succeeded_at IS NOT NULL`),
		"payments_refunded":       num(`SELECT count(*) FROM payments WHERE status='refunded'`),
		"cents_recorded":          num(`SELECT sum(amount) FROM payments`),
		"dead_letters":            num(`SELECT count(*) FROM webhook_events WHERE state='dead'`),
		"events_retried":          num(`SELECT count(*) FROM webhook_events WHERE attempts > 1`),
		"no_change":               num(`SELECT count(*) FROM webhook_events WHERE outcome='no_change'`),
		"stored_delivery_counter": num(`SELECT sum(deliveries) FROM webhook_events`),
	}
	truth := map[string]int{}
	for _, d := range sent {
		switch {
		case d.Status == 0:
			sum["no_answer"]++
		case d.Status == 401:
			sum["refused"]++
		case d.Result == "duplicate":
			sum["duplicate"]++
		case d.Result == "accepted":
			sum["accepted"]++
		}
		if d.Type == "payment_intent.succeeded" {
			if d.Forged == "" {
				truth[d.Payment] = d.Amount
			}
			// A handler with no checks books every success message that reaches it.
			if d.Status != 0 {
				sum["naive_bookings"]++
				if d.Forged == "changed amount" {
					sum["naive_cents"] += 99999900
				} else {
					sum["naive_cents"] += d.Amount
				}
			}
		}
	}
	for _, a := range truth {
		sum["cents_true"] += a
	}
	// Repair the downstream system and requeue the dead letters.
	repaired.Store(true)
	for _, e := range events {
		if e.State == "dead" {
			q, _ := http.NewRequest("POST", "http://"+addr+"/dead-letters/"+e.ID+"/requeue", nil)
			q.Header.Set("Authorization", "Bearer admin")
			res, err := client.Do(q)
			check(err)
			res.Body.Close()
			if res.StatusCode == 200 {
				sum["requeued"]++
			}
		}
	}
	settle(db)
	sum["dead_letters_after_requeue"] = num(`SELECT count(*) FROM webhook_events WHERE state='dead'`)
	sum["payments_after_requeue"] = num(`SELECT count(*) FROM payments`)
	s.cmd.Process.Signal(syscall.SIGTERM)
	check(s.cmd.Wait())
	mu.Lock()
	for _, c := range calls {
		sum["downstream_calls"] += c
	}
	sum["downstream_acted"] = len(acted)
	mu.Unlock()
	keys := make([]string, 0, len(sum))
	for k := range sum {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("%-28s %d\n", k, sum[k])
	}
	for what, bad := range map[string]bool{
		"every payment recorded once":  sum["payments_recorded"] != payments || sum["payments_confirmed"] != payments,
		"money equals what was sent":   sum["cents_recorded"] != sum["cents_true"],
		"one event for each unique id": sum["events_stored"] != unique,
		"deliveries add up":            sum["accepted"]+sum["duplicate"]+sum["refused"]+sum["no_answer"] != total,
		"requeue clears the list":      sum["dead_letters_after_requeue"] != 0,
	} {
		if bad {
			fmt.Println("FAILED:", what)
			defer os.Exit(1)
		} else {
			fmt.Println("ok:", what)
		}
	}
	sort.Slice(sent, func(i, j int) bool { return sent[i].N < sent[j].N })
	return map[string]any{"seed": seed, "killed_after": killAt, "summary": sum, "deliveries": sent, "events": events}
}

func settle(db *pgxpool.Pool) {
	for range 6000 {
		var n int
		check(db.QueryRow(context.Background(), `SELECT count(*) FROM webhook_events WHERE state IN ('pending','processing')`).Scan(&n))
		if n == 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	panic("events did not finish")
}

// ---- load ----

func load(bin string, db *pgxpool.Pool, clients int, length time.Duration) any {
	s := start(bin, freeAddr())
	defer func() { s.cmd.Process.Signal(syscall.SIGTERM); s.cmd.Wait() }()
	runID := time.Now().UnixNano()
	var next atomic.Int64
	one := func() bool {
		i := next.Add(1)
		p := fmt.Sprintf("pi_%d_%d", runID, i)
		body := fmt.Appendf(nil, `{"id":"evt_%d_%d","object":"event","type":"payment_intent.succeeded","created":1764547200,"data":{"object":{"id":%q,"currency":"usd","amount":1000,"amount_received":1000}}}`, runID, i, p)
		code, result := post(s.addr, webhook.Sign(secret, time.Now(), body), body)
		return code == 200 && result == "accepted"
	}
	var wg sync.WaitGroup
	times := make([][]time.Duration, clients)
	var bad atomic.Int64
	begin := time.Now()
	for c := range clients {
		wg.Go(func() {
			for time.Since(begin) < length {
				t := time.Now()
				if !one() {
					bad.Add(1)
				}
				times[c] = append(times[c], time.Since(t))
			}
		})
	}
	wg.Wait()
	took := time.Since(begin)
	settle(db)
	done := time.Since(begin)
	var all []time.Duration
	for _, t := range times {
		all = append(all, t...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	ms := func(q float64) float64 { return float64(all[int(q*float64(len(all)-1))].Microseconds()) / 1000 }
	var payments int
	check(db.QueryRow(context.Background(), `SELECT count(*) FROM payments WHERE version = 1`).Scan(&payments))
	res := map[string]any{"clients": clients, "seconds": took.Seconds(), "events": len(all), "failed": bad.Load(),
		"received_per_second": float64(len(all)) / took.Seconds(), "p50_ms": ms(.5), "p95_ms": ms(.95), "p99_ms": ms(.99), "max_ms": ms(1),
		"payments_recorded": payments, "recorded_per_second": float64(payments) / done.Seconds(), "seconds_until_all_recorded": done.Seconds()}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if payments != len(all) || bad.Load() != 0 {
		fmt.Println("FAILED: events and payments differ")
		os.Exit(1)
	}
	return res
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

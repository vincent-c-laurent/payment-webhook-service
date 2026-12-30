package test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"webhook-service/internal/store"
	"webhook-service/internal/webhook"
)

func TestPaymentIsRecordedAndDownstreamIsTold(t *testing.T) {
	e, d := newEnv(t), newDownstream(t, ok)
	s := e.start("DOWNSTREAM_URL=" + d.URL)
	s.send(t, paid("evt_1", "pi_1", 1000), "accepted")
	e.settled()
	if got := e.text(`SELECT status || ' ' || amount || ' ' || currency FROM payments WHERE id='pi_1'`); got != "paid 1000 usd" {
		t.Error(got)
	}
	e.want("downstream calls", d.count("evt_1"), 1)
}

func TestDuplicateDelivery(t *testing.T) {
	e, d := newEnv(t), newDownstream(t, ok)
	s := e.start("DOWNSTREAM_URL=" + d.URL)
	s.send(t, paid("evt_1", "pi_1", 1000), "accepted")
	for range 5 {
		s.send(t, paid("evt_1", "pi_1", 1000), "duplicate")
	}
	e.settled()
	s.send(t, paid("evt_1", "pi_1", 1000), "duplicate") // also after it is finished
	time.Sleep(100 * time.Millisecond)
	e.want("payments", e.int(`SELECT count(*) FROM payments`), 1)
	e.want("deliveries counted", e.int(`SELECT deliveries FROM webhook_events`), 7)
	e.want("downstream calls", d.count("evt_1"), 1)
}

func TestTwoEventIDsForOnePayment(t *testing.T) {
	e, d := newEnv(t), newDownstream(t, ok)
	s := e.start("DOWNSTREAM_URL=" + d.URL)
	for i := range 20 {
		s.send(t, paid(fmt.Sprintf("evt_%d", i), "pi_1", 1000), "accepted")
	}
	e.settled()
	e.want("events", e.int(`SELECT count(*) FROM webhook_events`), 20)
	e.want("payments", e.int(`SELECT count(*) FROM payments`), 1)
	e.want("payment versions", e.int(`SELECT version FROM payments`), 1)
	e.want("orders acted on", d.keys(), 1)
}

func TestConcurrentDuplicatesOnTwoInstances(t *testing.T) {
	e, d := newEnv(t), newDownstream(t, ok)
	a, b := e.start("DOWNSTREAM_URL="+d.URL), e.start("DOWNSTREAM_URL="+d.URL)
	const events, copies = 20, 50
	var accepted, duplicate atomic.Int64
	var wg sync.WaitGroup
	begin := make(chan struct{})
	for i := range events {
		body := paid(fmt.Sprintf("evt_%d", i), fmt.Sprintf("pi_%d", i), 1000)
		for c := range copies {
			s := a
			if c%2 == 1 {
				s = b
			}
			wg.Go(func() {
				<-begin
				code, result, err := s.post(webhook.Sign(secret, time.Now(), body), body)
				switch {
				case err != nil || code != 200:
					t.Errorf("%d %v", code, err)
				case result == "accepted":
					accepted.Add(1)
				default:
					duplicate.Add(1)
				}
			})
		}
	}
	close(begin)
	wg.Wait()
	e.settled()
	e.want("accepted", int(accepted.Load()), events)
	e.want("duplicate", int(duplicate.Load()), events*(copies-1))
	e.want("payments", e.int(`SELECT count(*) FROM payments`), events)
	e.want("deliveries counted", e.int(`SELECT sum(deliveries) FROM webhook_events`), events*copies)
	for i := range events {
		e.want("downstream calls", d.count(fmt.Sprintf("evt_%d", i)), 1)
	}
}

func TestEveryOrderGivesTheSamePayment(t *testing.T) {
	e := newEnv(t)
	s := e.start()
	kinds := []func(id, p string) []byte{
		failed,
		func(id, p string) []byte { return paid(id, p, 1000) },
		func(id, p string) []byte { return refunded(id, p, 300) },
		func(id, p string) []byte { return refunded(id, p, 700) },
	}
	n := 0
	var try func(done []int)
	try = func(done []int) {
		if len(done) == len(kinds) {
			p := fmt.Sprintf("pi_%d", n)
			n++
			for _, k := range done {
				s.send(t, kinds[k](fmt.Sprintf("evt_%s_%d", p, k), p), "accepted")
				e.settled() // each event is applied before the next one arrives
			}
			return
		}
		for k := range kinds {
			if !strings.Contains(fmt.Sprint(done), fmt.Sprint(k)) {
				try(append(done[:len(done):len(done)], k))
			}
		}
	}
	try(nil)
	e.want("orders tried", n, 24)
	e.want("payments", e.int(`SELECT count(*) FROM payments`), 24)
	e.want("payments with the right end state", e.int(`SELECT count(*) FROM payments
		WHERE status='partly_refunded' AND amount=1000 AND amount_refunded=700 AND succeeded_at=to_timestamp(1764547200)`), 24)
}

func TestRefundBeforePaymentIsVisible(t *testing.T) {
	e := newEnv(t)
	s := e.start()
	s.send(t, refunded("evt_2", "pi_1", 1000), "accepted")
	e.settled()
	if got := e.text(`SELECT status FROM payments`); got != "refund_before_payment" {
		t.Error(got)
	}
	s.send(t, paid("evt_1", "pi_1", 1000), "accepted")
	e.settled()
	if got := e.text(`SELECT status FROM payments`); got != "refunded" {
		t.Error(got)
	}
}

func TestCrashBetweenReceiveAndProcess(t *testing.T) {
	e := newEnv(t)
	release := make(chan struct{})
	d := newDownstream(t, func(key string, call int) int {
		if call == 1 && key == "evt_0" {
			<-release // the only worker is stuck here, so later events are received but not processed
		}
		return 200
	})
	defer close(release)
	s := e.start("DOWNSTREAM_URL="+d.URL, "WORKERS=1")
	s.send(t, paid("evt_0", "pi_0", 1000), "accepted")
	eventually(t, "first event is in process", func() bool { return d.count("evt_0") == 1 })
	for i := 1; i <= 20; i++ {
		s.send(t, paid(fmt.Sprintf("evt_%d", i), fmt.Sprintf("pi_%d", i), 1000), "accepted")
	}
	s.kill()
	e.want("events waiting after the crash", e.int(`SELECT count(*) FROM webhook_events WHERE state='pending' AND applied_at IS NULL`), 20)
	e.want("events cut off in process", e.int(`SELECT count(*) FROM webhook_events WHERE state='processing'`), 1)
	e.want("payments before restart", e.int(`SELECT count(*) FROM payments`), 1)

	e.start("DOWNSTREAM_URL=" + d.URL)
	e.settled()
	e.want("events done", e.int(`SELECT count(*) FROM webhook_events WHERE state='done'`), 21)
	e.want("payments", e.int(`SELECT count(*) FROM payments`), 21)
	e.want("payments changed more than once", e.int(`SELECT count(*) FROM payments WHERE version > 1`), 0)
	e.want("orders acted on", d.keys(), 21)
	e.want("calls for the event cut off, same key", d.count("evt_0"), 2)
}

func TestRepeatedCrashesUnderTraffic(t *testing.T) {
	e, d := newEnv(t), newDownstream(t, ok)
	const events, crashes = 400, 5
	var mu sync.RWMutex
	s := e.start("DOWNSTREAM_URL=" + d.URL)
	var next, unanswered atomic.Int64
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := next.Add(1); i <= events; i = next.Add(1) {
				body := paid(fmt.Sprintf("evt_%d", i), fmt.Sprintf("pi_%d", i), 1000)
				for { // a provider sends again until it gets a 200
					mu.RLock()
					cur := s
					mu.RUnlock()
					if code, _, err := cur.post(webhook.Sign(secret, time.Now(), body), body); err == nil && code == 200 {
						break
					}
					unanswered.Add(1)
					time.Sleep(20 * time.Millisecond)
				}
				time.Sleep(time.Duration(rand.IntN(20)) * time.Millisecond)
			}
		})
	}
	for range crashes {
		time.Sleep(time.Duration(50+rand.IntN(100)) * time.Millisecond)
		mu.RLock()
		s.kill()
		mu.RUnlock()
		fresh := e.start("DOWNSTREAM_URL=" + d.URL)
		mu.Lock()
		s = fresh
		mu.Unlock()
	}
	wg.Wait()
	e.settled()
	t.Logf("%d deliveries got no answer and were sent again", unanswered.Load())
	if unanswered.Load() == 0 {
		t.Error("no crash hit the traffic, so the test proves nothing")
	}
	e.want("payments", e.int(`SELECT count(*) FROM payments WHERE status='paid' AND version=1`), events)
	e.want("total recorded", e.int(`SELECT sum(amount) FROM payments`), events*1000)
	e.want("orders acted on", d.keys(), events)
}

func TestBadSignaturesStoreNothing(t *testing.T) {
	e := newEnv(t)
	s := e.start()
	body := paid("evt_1", "pi_1", 1000)
	for name, header := range map[string]string{
		"missing":       "",
		"malformed":     "hello",
		"wrong secret":  webhook.Sign("whsec_guess", time.Now(), body),
		"other body":    webhook.Sign(secret, time.Now(), paid("evt_1", "pi_1", 1)),
		"replayed late": webhook.Sign(secret, time.Now().Add(-10*time.Minute), body),
		"future":        webhook.Sign(secret, time.Now().Add(10*time.Minute), body),
	} {
		if code, _, err := s.post(header, body); err != nil || code != 401 {
			t.Errorf("%s: got %d %v, want 401", name, code, err)
		}
	}
	e.want("events stored", e.int(`SELECT count(*) FROM webhook_events`), 0)
	if code, result, _ := s.post(webhook.Sign("whsec_older", time.Now(), body), body); code != 200 || result != "accepted" {
		t.Errorf("the older secret must work during a rotation: %d", code)
	}
}

func TestRetryBackoffDeadLetterAndRequeue(t *testing.T) {
	e := newEnv(t)
	var fixed atomic.Bool
	d := newDownstream(t, func(key string, call int) int {
		switch {
		case key == "evt_flaky" && call <= 3:
			return 503
		case key == "evt_down" && !fixed.Load():
			return 500
		case key == "evt_refused" && !fixed.Load():
			return 422
		}
		return 200
	})
	s := e.start("DOWNSTREAM_URL=" + d.URL)
	for _, k := range []string{"flaky", "down", "refused"} {
		s.send(t, paid("evt_"+k, "pi_"+k, 1000), "accepted")
	}
	e.settled()
	e.want("calls, fails 3 times then works", d.count("evt_flaky"), 4)
	e.want("calls, always fails", d.count("evt_down"), 4)
	e.want("calls, refused for good", d.count("evt_refused"), 1)
	calls := d.calls["evt_down"]
	for i, least := range []time.Duration{25, 50, 100} { // half of 50, 100 and 200 ms
		if gap := calls[i+1].Sub(calls[i]); gap < least*time.Millisecond {
			t.Errorf("wait %d was %s, want at least %d ms", i+1, gap, least)
		}
	}
	e.want("dead letters", e.int(`SELECT count(*) FROM webhook_events WHERE state='dead'`), 2)
	e.want("payments, also for dead letters", e.int(`SELECT count(*) FROM payments WHERE status='paid'`), 3)

	if code, _ := s.admin("GET", "/dead-letters", "wrong"); code != 401 {
		t.Errorf("wrong token: %d", code)
	}
	code, list := s.admin("GET", "/dead-letters", "admin")
	if code != 200 || !strings.Contains(list, "evt_down") || !strings.Contains(list, "downstream answered 422") {
		t.Errorf("%d %s", code, list)
	}
	fixed.Store(true)
	for id, want := range map[string]int{"evt_down": 200, "evt_refused": 200, "evt_flaky": 404, "evt_none": 404} {
		if code, _ := s.admin("POST", "/dead-letters/"+id+"/requeue", "admin"); code != want {
			t.Errorf("requeue %s: got %d, want %d", id, code, want)
		}
	}
	e.settled()
	e.want("dead letters after requeue", e.int(`SELECT count(*) FROM webhook_events WHERE state='dead'`), 0)
	e.want("payments recorded once", e.int(`SELECT count(*) FROM payments WHERE version=1`), 3)
}

func TestEventsThatCannotBeUsed(t *testing.T) {
	e := newEnv(t)
	s := e.start()
	sign := func(b []byte) (int, string, error) { return s.post(webhook.Sign(secret, time.Now(), b), b) }
	if code, _, _ := sign([]byte(`not json`)); code != 400 {
		t.Errorf("not JSON: %d", code)
	}
	if code, _, _ := sign([]byte(`{"id":"evt_x"}`)); code != 400 {
		t.Errorf("no type: %d", code)
	}
	if code, _, _ := sign(make([]byte, 1<<20+1)); code != 413 {
		t.Errorf("too large: %d", code)
	}
	s.send(t, event("evt_other", "customer.created", nil), "accepted")
	s.send(t, paid("evt_zero", "pi_zero", 0), "accepted")
	s.send(t, paid("evt_1", "pi_1", 1000), "accepted")
	e.settled()
	s.send(t, paid("evt_2", "pi_1", 2000), "accepted") // contradicts evt_1
	eur := event("evt_3", "charge.refunded", map[string]any{"payment_intent": "pi_1", "currency": "eur", "amount_refunded": 100})
	s.send(t, eur, "accepted")
	e.settled()
	e.want("ignored", e.int(`SELECT count(*) FROM webhook_events WHERE outcome='ignored'`), 1)
	e.want("dead at the first attempt", e.int(`SELECT count(*) FROM webhook_events WHERE state='dead' AND attempts=1`), 3)
	e.want("amount unchanged", e.int(`SELECT sum(amount - amount_refunded) FROM payments`), 1000)
}

func TestGracefulShutdownFinishesTheJobInHand(t *testing.T) {
	e := newEnv(t)
	d := newDownstream(t, func(string, int) int { time.Sleep(600 * time.Millisecond); return 200 })
	s := e.start("DOWNSTREAM_URL=" + d.URL)
	s.send(t, paid("evt_1", "pi_1", 1000), "accepted")
	eventually(t, "the job has started", func() bool { return d.count("evt_1") == 1 })
	if err := s.terminate(); err != nil {
		t.Errorf("exit: %v", err)
	}
	e.want("events done", e.int(`SELECT count(*) FROM webhook_events WHERE state='done' AND attempts=1`), 1)
	if !strings.Contains(s.logs.String(), `"msg":"shutdown finished"`) {
		t.Error("no shutdown line in the log")
	}
}

func TestDatabaseOutage(t *testing.T) {
	e := newEnv(t)
	s := e.start()
	// Close the database to the service, as in an outage.
	outage(t, e.name, true)
	body := paid("evt_1", "pi_1", 1000)
	if code, _, err := s.post(webhook.Sign(secret, time.Now(), body), body); err != nil || code != 503 {
		t.Errorf("got %d %v, want 503 so that the provider sends it again", code, err)
	}
	for path, want := range map[string]int{"/healthz": 200, "/readyz": 503} {
		if code, _ := s.admin("GET", path, ""); code != want {
			t.Errorf("%s: got %d, want %d", path, code, want)
		}
	}
	outage(t, e.name, false)
	eventually(t, "service is ready again", func() bool { code, _ := s.admin("GET", "/readyz", ""); return code == 200 })
	s.send(t, body, "accepted")
	e.settled()
	e.want("payments", e.int(`SELECT count(*) FROM payments`), 1)
}

func TestWorkerThatLostItsLeaseChangesNothing(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	db, err := store.Open(ctx, e.url, 4)
	must(t, err)
	defer db.Close()
	must(t, db.Migrate(ctx))
	body := paid("evt_1", "pi_1", 1000)
	_, err = db.Receive(ctx, "evt_1", "payment_intent.succeeded", body)
	must(t, err)
	slow, err := db.Claim(ctx, 1, 50*time.Millisecond)
	must(t, err)
	if again, _ := db.Claim(ctx, 1, time.Second); len(again) != 0 {
		t.Fatal("claimed twice during the lease")
	}
	time.Sleep(80 * time.Millisecond)
	fast, err := db.Claim(ctx, 1, time.Second)
	must(t, err)
	change, _ := webhook.ParseChange(body)
	if _, err := db.Apply(ctx, slow[0], change); !errors.Is(err, store.ErrLeaseLost) {
		t.Errorf("slow worker: %v", err)
	}
	e.want("payments from the slow worker", e.int(`SELECT count(*) FROM payments`), 0)
	_, err = db.Apply(ctx, fast[0], change)
	must(t, err)
	if err := db.Done(ctx, slow[0], false); !errors.Is(err, store.ErrLeaseLost) {
		t.Errorf("slow worker: %v", err)
	}
	must(t, db.Done(ctx, fast[0], false))
}

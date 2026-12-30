# Payment webhooks, recorded once

Payment providers send the same webhook more than once, sometimes in the wrong order, and sometimes while your service is down. This Go service turns that into one row for each payment.

The hard test: 1,000 deliveries with repeats and forgeries, and a forced crash after the first 400. PostgreSQL ended with exactly the 520 payments that were sent, worth $55,110. [All 1,000 deliveries](sample-output/delivery-results.csv) are listed.

![Deliveries and payments](docs/preview.png)

There is no queue and no Redis. PostgreSQL already has unique keys, transactions and `SKIP LOCKED`, and those are enough here.

## How it works

1. **Check.** The signature (HMAC-SHA256 over time and raw body) must match, and the time must be at most 5 minutes away. If not: 401, nothing stored.
2. **Store.** The event goes into PostgreSQL. The event id is the primary key, so a repeat can only add 1 to a counter. The service says 200 only after the commit.
3. **Record.** A worker writes the payment and marks the event as applied in one transaction. The payment id is the primary key. The write is safe in any order: a payment can only become confirmed, and the refunded total can only grow.
4. **Tell.** If the payment changed, the worker calls your system (`DOWNSTREAM_URL`) with an `Idempotency-Key`.
5. **Retry.** A failure is tried again with a wait that doubles, plus a random part. After `MAX_ATTEMPTS`, or at once if a retry cannot help, the event goes to the dead-letter list. You can requeue it.

If a worker dies, its lease ends and another worker takes the event. A worker that lost its lease can change nothing.

**What "once" means.** The payment record is written once, and PostgreSQL enforces this. The call to your system can
happen more than once, for example if the service dies before it reads the answer. Your system must
ignore a repeat of the same `Idempotency-Key`. No design can remove this need. The notice also has a `version`
that grows for each payment, so your system can drop an older notice that arrives late.

## Run it

```
cp .env.example .env      # set the values
docker compose up --build
```

The API is described in `openapi.yaml`.

| Setting | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | PostgreSQL address |
| `WEBHOOK_SECRETS` | required | One or more signing secrets, split by commas |
| `ADMIN_TOKEN` | empty | Token for the dead-letter routes. Empty turns them off |
| `DOWNSTREAM_URL` | empty | Your system. Empty records payments only |
| `WORKERS` | 8 | Parallel workers |
| `MAX_ATTEMPTS` | 8 | Attempts before the dead-letter list |
| `BACKOFF_BASE`, `BACKOFF_MAX` | 2s, 1h | First and longest wait |
| `LEASE` | 60s | Time after which an unfinished event is given to another worker. At least twice `DOWNSTREAM_TIMEOUT` |
| `DOWNSTREAM_TIMEOUT` | 10s | Limit for one call to your system |
| `SHUTDOWN_TIMEOUT` | 25s | Time to finish open work after SIGTERM |
| `SIGNATURE_TOLERANCE` | 5m | Allowed age of a signature |
| `POLL_INTERVAL`, `DB_MAX_CONNS`, `LISTEN_ADDR` | 1s, 20, :8080 | |

Dead letters:

```
curl -H "Authorization: Bearer $ADMIN_TOKEN" localhost:8080/dead-letters
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" localhost:8080/dead-letters/evt_0050/requeue
```

## Test it

You need Go 1.27 and the PostgreSQL programs (`initdb`, `pg_ctl`, `psql`). The script starts a throwaway server and removes it.

```
scripts/with-postgres.sh go test -count=1 ./...            # tests against the real binary and a real PostgreSQL
RACE=1 scripts/with-postgres.sh go test -race -count=1 ./... # the same with the race detector
scripts/with-postgres.sh scripts/simulate.sh                # 1,000 mixed deliveries, then a 30 second load test
```

## Limits

- It uses the Stripe event and signature format, but has not been connected to a live Stripe account.
- One provider and one currency per payment. Subscriptions, disputes and payouts are stored and ignored.
- Event bodies stay in the database and may hold personal data. Add a clean-up job that fits your rules.
- There is no alert for new dead letters. Watch the list or the log.
- Put a proxy with HTTPS in front of it.

Reference: [Stripe webhook docs](https://docs.stripe.com/webhooks). Driver: [pgx](https://github.com/jackc/pgx).
Sample project, not client work. All payments are generated. Built with AI agents. [Interactive version](https://vincent-laurent.cv/work/webhook-service/)

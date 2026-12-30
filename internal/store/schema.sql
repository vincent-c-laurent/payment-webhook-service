CREATE TABLE IF NOT EXISTS webhook_events (
    id              text PRIMARY KEY,          -- the provider's event id: one row per event, always
    type            text        NOT NULL,
    body            bytea       NOT NULL,      -- raw body as signed
    state           text        NOT NULL DEFAULT 'pending'
                    CHECK (state IN ('pending', 'processing', 'done', 'dead')),
    outcome         text CHECK (outcome IN ('recorded', 'no_change', 'ignored')),
    deliveries      integer     NOT NULL DEFAULT 1,
    attempts        integer     NOT NULL DEFAULT 0,   -- also guards against a worker that lost its lease
    run_at          timestamptz NOT NULL DEFAULT now(), -- next attempt, or end of the lease while processing
    last_error      text,
    applied_at      timestamptz,               -- set in the same transaction as the payment row
    notice          jsonb,                     -- message for the downstream system, fixed when applied
    received_at     timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz
);
CREATE INDEX IF NOT EXISTS webhook_events_due ON webhook_events (run_at) WHERE state IN ('pending', 'processing');
CREATE INDEX IF NOT EXISTS webhook_events_dead ON webhook_events (finished_at) WHERE state = 'dead';

CREATE TABLE IF NOT EXISTS payments (
    id              text PRIMARY KEY,          -- the provider's payment id: one row per payment, always
    currency        text        NOT NULL,
    amount          bigint CHECK (amount > 0), -- minor units; NULL until the payment is confirmed
    amount_refunded bigint      NOT NULL DEFAULT 0 CHECK (amount_refunded >= 0),
    succeeded_at    timestamptz,
    version         integer     NOT NULL DEFAULT 1,
    status          text GENERATED ALWAYS AS (
        CASE WHEN amount IS NULL AND amount_refunded > 0 THEN 'refund_before_payment'
             WHEN amount IS NULL                         THEN 'failed'
             WHEN amount_refunded >= amount              THEN 'refunded'
             WHEN amount_refunded > 0                    THEN 'partly_refunded'
             ELSE 'paid' END) STORED,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

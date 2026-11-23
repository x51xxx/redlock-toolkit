-- Ticketing: Postgres is the source of truth for every invariant.
-- Applied into a fresh schema per test (see migrate.ts); objects are unqualified on purpose.

-- Named seats: one status column per seat, every transition conditional.
CREATE TABLE seats (
  event_id        text        NOT NULL,
  seat_id         text        NOT NULL,              -- "<sector>-<row>-<seat>"
  sector          text        NOT NULL,
  row_no          int         NOT NULL,
  seat_no         int         NOT NULL,
  status          text        NOT NULL DEFAULT 'available'
                              CHECK (status IN ('available', 'held', 'paying', 'sold')),
  hold_id         uuid,                               -- current owner: the fencing token
  hold_expires_at timestamptz,
  order_id        uuid,
  PRIMARY KEY (event_id, seat_id),
  -- An owned seat always names its owner; a free seat names nobody.
  CHECK ((status = 'available') = (hold_id IS NULL)),
  CHECK ((status = 'sold') = (order_id IS NOT NULL))
);
CREATE INDEX seats_hold_idx ON seats (hold_id) WHERE hold_id IS NOT NULL;

-- GA zones: capacity split into buckets so one hot row does not serialise the zone.
CREATE TABLE ga_buckets (
  zone_id  text NOT NULL,
  bucket   int  NOT NULL,
  capacity int  NOT NULL CHECK (capacity >= 0),
  held     int  NOT NULL DEFAULT 0 CHECK (held >= 0),
  sold     int  NOT NULL DEFAULT 0 CHECK (sold >= 0),
  PRIMARY KEY (zone_id, bucket),
  CHECK (held + sold <= capacity)                     -- oversell is impossible even with a bug in the code
);

CREATE TABLE holds (
  id              uuid        PRIMARY KEY,
  idempotency_key text        NOT NULL UNIQUE,        -- a concurrent duplicate waits on this index, then replays
  request_hash    text        NOT NULL,
  user_id         text        NOT NULL,
  kind            text        NOT NULL CHECK (kind IN ('seats', 'ga')),
  event_id        text,
  seat_ids        text[],                             -- kind = 'seats', sorted
  zone_id         text,                               -- kind = 'ga'
  qty             int         NOT NULL CHECK (qty BETWEEN 1 AND 8),
  status          text        NOT NULL DEFAULT 'active'
                              CHECK (status IN ('active', 'paying', 'converted', 'expired', 'cancelled')),
  expires_at      timestamptz NOT NULL,               -- DB clock, never host clock
  pay_deadline    timestamptz,                        -- set when checkout starts; bounds the 'paying' state
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX holds_due_idx ON holds (expires_at) WHERE status = 'active';
CREATE INDEX holds_paying_idx ON holds (pay_deadline) WHERE status = 'paying';

-- Which buckets a GA hold took (or, after a late re-claim, sold).
CREATE TABLE hold_ga_allocations (
  hold_id uuid NOT NULL REFERENCES holds (id),
  zone_id text NOT NULL,
  bucket  int  NOT NULL,
  qty     int  NOT NULL CHECK (qty > 0),
  PRIMARY KEY (hold_id, zone_id, bucket)
);

CREATE TABLE orders (
  id            uuid        PRIMARY KEY,
  hold_id       uuid        NOT NULL UNIQUE REFERENCES holds (id),   -- one order per hold
  status        text        NOT NULL DEFAULT 'pending_payment'
                            CHECK (status IN ('pending_payment', 'paid', 'refund_required', 'refunded',
                                              'payment_failed', 'expired')),
  amount_cents  int         NOT NULL,
  psp_intent_id text,
  updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Webhook dedupe: inserted in the same transaction as the state change it guards.
CREATE TABLE psp_events (
  id          text        PRIMARY KEY,
  order_id    uuid        NOT NULL,
  type        text        NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);

-- Transactional outbox. dedup_key is set only where a duplicate must be impossible (refunds);
-- other topics leave it NULL so a double transition would show up as two rows.
CREATE TABLE outbox (
  id           bigserial   PRIMARY KEY,
  topic        text        NOT NULL,
  dedup_key    text        UNIQUE,
  payload      jsonb       NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  processed_at timestamptz
);
CREATE INDEX outbox_pending_idx ON outbox (topic, id) WHERE processed_at IS NULL;

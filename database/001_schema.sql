CREATE TABLE IF NOT EXISTS requests (
 request_id uuid PRIMARY KEY,
 idempotency_key uuid UNIQUE NOT NULL,
 text text NOT NULL CHECK (length(btrim(text)) BETWEEN 1 AND 2000),
 payload_hash text NOT NULL,
 submitted_at timestamptz NOT NULL DEFAULT now(),
 status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','completed','failed')),
 error_code text
);
CREATE TABLE IF NOT EXISTS outbox (
 event_id uuid PRIMARY KEY,
 request_id uuid UNIQUE NOT NULL REFERENCES requests,
 payload jsonb NOT NULL,
 published_at timestamptz,
 attempts integer NOT NULL DEFAULT 0,
 last_error text
);
CREATE TABLE IF NOT EXISTS predictions (
 request_id uuid PRIMARY KEY REFERENCES requests,
 label text NOT NULL CHECK (label IN ('ham','spam')),
 score double precision NOT NULL CHECK (score BETWEEN 0 AND 1),
 threshold double precision NOT NULL CHECK (threshold BETWEEN 0 AND 1),
 model_version text NOT NULL,
 predicted_at timestamptz NOT NULL DEFAULT now(),
 processing_ms double precision NOT NULL CHECK (processing_ms >= 0)
);
CREATE TABLE IF NOT EXISTS feedback (
 request_id uuid PRIMARY KEY REFERENCES predictions,
 corrected_label text NOT NULL CHECK (corrected_label IN ('ham','spam')),
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS requests_submitted_idx ON requests(submitted_at DESC);
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox(event_id) WHERE published_at IS NULL;

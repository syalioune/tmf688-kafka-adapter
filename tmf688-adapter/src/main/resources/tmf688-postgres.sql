-- Schema of tmf688.storage.type=postgres. Run at startup (idempotent) unless
-- tmf688.storage.postgres.initialize-schema=false, in which case apply it yourself.

CREATE TABLE IF NOT EXISTS tmf688_topic (
    id            text PRIMARY KEY,
    name          text NOT NULL,
    content_query text,
    header_query  text,
    kafka_topic   text NOT NULL,
    created_at    timestamptz NOT NULL,
    tenant        text,
    deleted_at    timestamptz
);

-- One live TMF topic per Kafka topic, hence unique names across all instances.
CREATE UNIQUE INDEX IF NOT EXISTS tmf688_topic_live_kafka_topic
    ON tmf688_topic (kafka_topic) WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS tmf688_hub (
    connector_name text PRIMARY KEY,
    hub_id         text NOT NULL,
    topic_id       text NOT NULL,
    tenant         text,
    callback       text NOT NULL,
    query          text,
    state          text NOT NULL CHECK (state IN ('PENDING', 'ACTIVE', 'DELETING', 'FAILED')),
    updated_at     timestamptz NOT NULL
);

-- Optional TMF attributes, added after the first release.
ALTER TABLE tmf688_topic ADD COLUMN IF NOT EXISTS entity_type text;
ALTER TABLE tmf688_topic ADD COLUMN IF NOT EXISTS base_type text;
ALTER TABLE tmf688_topic ADD COLUMN IF NOT EXISTS schema_location text;
ALTER TABLE tmf688_hub ADD COLUMN IF NOT EXISTS entity_type text;
ALTER TABLE tmf688_hub ADD COLUMN IF NOT EXISTS base_type text;
ALTER TABLE tmf688_hub ADD COLUMN IF NOT EXISTS schema_location text;

CREATE TABLE IF NOT EXISTS tmf688_idempotency (
    id          text PRIMARY KEY,
    fingerprint text NOT NULL,
    completed   boolean NOT NULL,
    created_at  timestamptz NOT NULL,
    expires_at  timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS tmf688_idempotency_expires ON tmf688_idempotency (expires_at);

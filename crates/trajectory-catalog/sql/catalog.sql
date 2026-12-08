CREATE TABLE IF NOT EXISTS catalog_scope(singleton boolean PRIMARY KEY CHECK(singleton), name text NOT NULL);
-- Stage B serves one tenant/project, with two independent journal partitions.
CREATE TABLE IF NOT EXISTS source_head (
    partition smallint PRIMARY KEY CHECK (partition BETWEEN 0 AND 1),
    incarnation uuid NOT NULL DEFAULT gen_random_uuid(),
    generation bigint NOT NULL DEFAULT 0,
    next_batch bigint NOT NULL DEFAULT 1
);
INSERT INTO source_head(partition) VALUES (0), (1) ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS segment (
    object_key text PRIMARY KEY,
    digest text NOT NULL,
    size_bytes bigint NOT NULL CHECK (size_bytes > 0)
);
CREATE TABLE IF NOT EXISTS receipt_batch (
    protocol text NOT NULL,
    token text NOT NULL,
    partition smallint NOT NULL REFERENCES source_head,
    incarnation uuid NOT NULL,
    batch_seq bigint NOT NULL,
    event_count integer NOT NULL CHECK (event_count > 0),
    object_key text NOT NULL REFERENCES segment,
    PRIMARY KEY (protocol, token),
    UNIQUE (partition, incarnation, batch_seq)
);

CREATE TABLE IF NOT EXISTS wal_decision (
    partition smallint NOT NULL,
    incarnation uuid NOT NULL,
    batch_seq bigint NOT NULL,
    epoch bigint NOT NULL,
    frame_key text NOT NULL UNIQUE,
    replicas uuid[] NOT NULL CHECK(cardinality(replicas) >= 2),
    archived boolean NOT NULL DEFAULT false,
    collected boolean NOT NULL DEFAULT false,
    PRIMARY KEY (partition, incarnation, batch_seq),
    FOREIGN KEY (partition, incarnation, batch_seq) REFERENCES receipt_batch(partition,incarnation,batch_seq)
);

CREATE TABLE IF NOT EXISTS work_intent (
    id uuid PRIMARY KEY,
    generation bigint NOT NULL,
    predecessor bigint NOT NULL,
    input_cut bigint[] NOT NULL CHECK (cardinality(input_cut) = 2),
    state text NOT NULL CHECK (state IN ('staging','published','superseded'))
);
CREATE TABLE IF NOT EXISTS release (
    id bigint PRIMARY KEY CHECK (id > 0),
    intent uuid NOT NULL UNIQUE REFERENCES work_intent,
    input_cut bigint[] NOT NULL,
    tables jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS release_head (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    signing_key uuid NOT NULL DEFAULT gen_random_uuid(),
    generation bigint NOT NULL DEFAULT 0,
    current_id bigint NOT NULL DEFAULT 0
);
INSERT INTO release_head(singleton) VALUES (true) ON CONFLICT DO NOTHING;

-- One catalog row per packed index page. Trace and run keys live in object storage.
ALTER TABLE release ADD COLUMN IF NOT EXISTS index_base bigint;
ALTER TABLE release ADD COLUMN IF NOT EXISTS event_identity_epoch bigint;
ALTER TABLE work_intent ADD COLUMN IF NOT EXISTS event_identity_epoch bigint;
CREATE TABLE IF NOT EXISTS release_index_page (
    release_id bigint NOT NULL REFERENCES release(id),
    kind smallint NOT NULL,
    lo bytea NOT NULL,
    hi bytea NOT NULL,
    object_key text NOT NULL,
    byte_offset bigint NOT NULL,
    byte_length bigint NOT NULL CHECK (byte_length > 0),
    PRIMARY KEY(kind, release_id, byte_offset)
);
CREATE INDEX IF NOT EXISTS release_index_page_bounds ON release_index_page(kind, lo, release_id, byte_offset);
CREATE INDEX IF NOT EXISTS release_index_page_upper ON release_index_page(kind, hi);
ALTER TABLE release_index_page ADD COLUMN IF NOT EXISTS trace_filter bytea;

CREATE TABLE IF NOT EXISTS payload_domain (
    id text PRIMARY KEY, encryption_key bytea, held boolean NOT NULL DEFAULT false,
    erased boolean NOT NULL DEFAULT false, CHECK (erased = (encryption_key IS NULL))
);
CREATE TABLE IF NOT EXISTS identity_epoch (
    singleton boolean PRIMARY KEY CHECK(singleton), value bigint NOT NULL DEFAULT 0
);
INSERT INTO identity_epoch(singleton) VALUES(true) ON CONFLICT DO NOTHING;
CREATE OR REPLACE FUNCTION bump_identity_epoch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE identity_epoch SET value=value+1 WHERE singleton;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER payload_identity_epoch AFTER UPDATE OF erased ON payload_domain
FOR EACH ROW WHEN (OLD.erased IS DISTINCT FROM NEW.erased) EXECUTE FUNCTION bump_identity_epoch();

CREATE TABLE IF NOT EXISTS payload_chunk (
    domain text REFERENCES payload_domain, id text, pack text NOT NULL,
    off_bytes bigint NOT NULL, stored_bytes bigint NOT NULL, raw_bytes bigint NOT NULL,
    PRIMARY KEY(domain,id)
);
CREATE TABLE IF NOT EXISTS payload_manifest (
    id text PRIMARY KEY, domain text NOT NULL REFERENCES payload_domain, manifest jsonb NOT NULL
);

CREATE TABLE IF NOT EXISTS investigation_definition (
    kind text NOT NULL,
    name text NOT NULL,
    version bigint NOT NULL CHECK (version > 0),
    release_id bigint NOT NULL REFERENCES release(id),
    specification jsonb NOT NULL,
    PRIMARY KEY(kind, name, version)
);

CREATE TABLE IF NOT EXISTS monitor_run (
    rule_name text NOT NULL,
    rule_version bigint NOT NULL,
    release_id bigint NOT NULL REFERENCES release(id),
    execution_key text PRIMARY KEY,
    previous_key text REFERENCES monitor_run(execution_key),
    runner_policy text NOT NULL,
    firing boolean NOT NULL,
    transition text NOT NULL CHECK (transition IN ('quiet','firing','active','recovery')),
    output_table jsonb NOT NULL,
    UNIQUE(rule_name,rule_version,release_id)
);
-- The per-project catalog publishes the Lance pin in the execution/outbox transaction.
CREATE TABLE IF NOT EXISTS monitor_export_directory (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    table_pin jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS monitor_outbox (
    action_key text PRIMARY KEY,
    execution_key text NOT NULL REFERENCES monitor_run(execution_key),
    action text NOT NULL,
    subject jsonb,
    delivered boolean NOT NULL DEFAULT false,
    attempts int NOT NULL DEFAULT 0,
    last_error text
);
CREATE TABLE IF NOT EXISTS monitor_completion (
    evaluation_key text PRIMARY KEY,
    execution_key text NOT NULL REFERENCES monitor_run(execution_key),
    outcome_digest text NOT NULL,
    output_table jsonb NOT NULL
);

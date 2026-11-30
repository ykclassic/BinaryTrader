-- BT-P2-001: initial provider-neutral historical market-data schema.
-- PostgreSQL 14+. Apply once with psql; do not run against a shared project
-- until the target database has been explicitly provisioned and verified.
BEGIN;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version         varchar(64) PRIMARY KEY,
    description     text NOT NULL,
    applied_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS market_data_sources (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_code   varchar(64) NOT NULL UNIQUE,
    display_name    varchar(128) NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_market_data_sources_provider_code
        CHECK (provider_code ~ '^[a-z][a-z0-9_]{1,63}$')
);

CREATE TABLE IF NOT EXISTS market_instruments (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id           bigint NOT NULL REFERENCES market_data_sources(id) ON DELETE RESTRICT,
    provider_symbol     varchar(128) NOT NULL,
    canonical_symbol    varchar(128),
    display_name        varchar(256) NOT NULL,
    market_category     varchar(64),
    quote_currency      varchar(16),
    quote_precision     smallint,
    is_active           boolean NOT NULL DEFAULT false,
    provider_metadata   jsonb NOT NULL DEFAULT '{}'::jsonb,
    first_seen_at       timestamptz NOT NULL DEFAULT now(),
    last_seen_at        timestamptz NOT NULL DEFAULT now(),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_market_instruments_source_symbol UNIQUE (source_id, provider_symbol),
    -- Required as the referenced key for the provider-consistency FK below.
    CONSTRAINT uq_market_instruments_id_source UNIQUE (id, source_id),
    CONSTRAINT ck_market_instruments_quote_precision
        CHECK (quote_precision IS NULL OR quote_precision BETWEEN 0 AND 18),
    CONSTRAINT ck_market_instruments_metadata_object
        CHECK (jsonb_typeof(provider_metadata) = 'object')
);

CREATE INDEX IF NOT EXISTS ix_market_instruments_active_category
    ON market_instruments (is_active, market_category);

CREATE TABLE IF NOT EXISTS market_ticks (
    id                      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instrument_id           bigint NOT NULL REFERENCES market_instruments(id) ON DELETE RESTRICT,
    provider_event_at       timestamptz NOT NULL,
    received_at             timestamptz NOT NULL,
    quote                   numeric(38, 18) NOT NULL,
    provider_tick_id        varchar(256),
    provider_sequence       bigint,
    source_connection_id    varchar(128),
    event_fingerprint       char(64),
    quality_status          varchar(24) NOT NULL DEFAULT 'valid',
    created_at              timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_market_ticks_quote_finite_positive
        CHECK (quote > 0 AND quote < 'Infinity'::numeric),
    CONSTRAINT ck_market_ticks_quality_status
        CHECK (quality_status IN ('valid', 'late', 'out_of_order', 'suspect')),
    CONSTRAINT ck_market_ticks_fingerprint
        CHECK (event_fingerprint IS NULL OR event_fingerprint ~ '^[0-9a-f]{64}$')
);

-- Provider IDs are preferred for deduplication. Fingerprints provide a
-- provider-neutral fallback when the provider does not issue stable IDs.
CREATE UNIQUE INDEX IF NOT EXISTS uq_market_ticks_provider_id
    ON market_ticks (instrument_id, provider_tick_id)
    WHERE provider_tick_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_market_ticks_fingerprint
    ON market_ticks (instrument_id, event_fingerprint)
    WHERE event_fingerprint IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_market_ticks_instrument_event_desc
    ON market_ticks (instrument_id, provider_event_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS ix_market_ticks_received_at
    ON market_ticks (received_at DESC);

CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
    instrument_id           bigint PRIMARY KEY
                            REFERENCES market_instruments(id) ON DELETE RESTRICT,
    last_provider_event_at  timestamptz,
    last_provider_tick_id   varchar(256),
    last_provider_sequence  bigint,
    last_received_at        timestamptz,
    cursor_metadata         jsonb NOT NULL DEFAULT '{}'::jsonb,
    updated_at              timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_ingestion_checkpoints_metadata_object
        CHECK (jsonb_typeof(cursor_metadata) = 'object')
);

CREATE TABLE IF NOT EXISTS data_quality_events (
    id                  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id           bigint NOT NULL REFERENCES market_data_sources(id) ON DELETE RESTRICT,
    instrument_id       bigint,
    event_type          varchar(64) NOT NULL,
    severity            varchar(16) NOT NULL,
    observed_at         timestamptz NOT NULL DEFAULT now(),
    provider_event_at   timestamptz,
    received_at         timestamptz,
    details             jsonb NOT NULL DEFAULT '{}'::jsonb,
    -- MATCH SIMPLE permits source-wide events with a NULL instrument_id.
    -- When an instrument is supplied, it must belong to this exact source.
    CONSTRAINT fk_data_quality_events_instrument_source
        FOREIGN KEY (instrument_id, source_id)
        REFERENCES market_instruments (id, source_id)
        ON DELETE RESTRICT,
    CONSTRAINT ck_data_quality_events_severity
        CHECK (severity IN ('info', 'warning', 'error', 'critical')),
    CONSTRAINT ck_data_quality_events_details_object
        CHECK (jsonb_typeof(details) = 'object')
);

CREATE INDEX IF NOT EXISTS ix_data_quality_events_observed_at
    ON data_quality_events (observed_at DESC);

CREATE INDEX IF NOT EXISTS ix_data_quality_events_instrument_observed
    ON data_quality_events (instrument_id, observed_at DESC)
    WHERE instrument_id IS NOT NULL;

INSERT INTO schema_migrations (version, description)
VALUES ('0001_bt_p2_001', 'Initial provider-neutral historical market-data schema')
ON CONFLICT (version) DO NOTHING;

COMMIT;

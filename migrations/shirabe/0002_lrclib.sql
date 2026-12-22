-- Lyrics fetched through /lrclib. A record is kept for good, once per LRCLIB id.
CREATE TABLE IF NOT EXISTS shirabe.lrclib_record (
    id          bigint PRIMARY KEY,
    payload     jsonb NOT NULL,
    fetched_at  timestamptz NOT NULL DEFAULT now()
);

-- What a request resolved to: a record, the result list of a search, or neither for a 404.
CREATE TABLE IF NOT EXISTS shirabe.lrclib_lookup (
    lookup_key  text PRIMARY KEY,
    record_id   bigint REFERENCES shirabe.lrclib_record (id) ON DELETE CASCADE,
    results     jsonb,
    fetched_at  timestamptz NOT NULL DEFAULT now()
);

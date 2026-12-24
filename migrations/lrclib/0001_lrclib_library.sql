-- The local copy of LRCLIB, filled by `shirabe sync lrclib`.

-- Case, accents, width and punctuation make no difference; a value of punctuation only stays as
-- it is. The named collation keeps the rules the same whatever locale the database has.
CREATE OR REPLACE FUNCTION lrclib_key(value text) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN coalesce(
    nullif(
        btrim(
            regexp_replace(
                translate(
                    lower(
                        normalize(
                            regexp_replace(normalize(value, NFKD), '[\u0300-\u036f]+', '', 'g'),
                            NFC
                        ) COLLATE "pg_c_utf8"
                    ),
                    '''’', ''
                ) COLLATE "pg_c_utf8",
                '[^[:alnum:]]+', ' ', 'g'
            )
        ),
        ''
    ),
    lower(btrim(value) COLLATE "pg_c_utf8"),
    ''
);

CREATE OR REPLACE FUNCTION lrclib_signature(track text, artist text) RETURNS bigint
LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN hashtextextended((lrclib_key(track) || E'\n' || lrclib_key(artist)) COLLATE "C", 0);

-- The length limit keeps one endless word below the size of an index entry.
CREATE OR REPLACE FUNCTION lrclib_words(value text) RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE
RETURN array_remove(string_to_array(left(lrclib_key(value), 500), ' '), '');

CREATE TABLE IF NOT EXISTS lrclib_track (
    id bigint NOT NULL,
    lyrics_id bigint NOT NULL,
    duration double precision,
    name text NOT NULL,
    artist_name text NOT NULL,
    album_name text NOT NULL
);

CREATE TABLE IF NOT EXISTS lrclib_lyrics (
    id bigint PRIMARY KEY,
    instrumental boolean NOT NULL,
    word_sync boolean NOT NULL,
    -- Deflated JSON: [plain, synced].
    body bytea NOT NULL
) WITH (toast_tuple_target = 8160);
ALTER TABLE lrclib_lyrics ALTER COLUMN body SET STORAGE EXTERNAL;

CREATE TABLE IF NOT EXISTS lrclib_dump (
    name text PRIMARY KEY,
    -- Every try downloads the whole dump, so one that keeps failing is given up.
    tries integer NOT NULL DEFAULT 0,
    imported_at timestamptz
);

-- The import builds the same indexes on each new track list (src/sources/lrclib.rs).
CREATE UNIQUE INDEX IF NOT EXISTS lrclib_track_pkey ON lrclib_track (id);
CREATE INDEX IF NOT EXISTS lrclib_track_signature_idx
    ON lrclib_track (lrclib_signature(name, artist_name), duration);
CREATE INDEX IF NOT EXISTS lrclib_track_words_idx ON lrclib_track USING gin
    (lrclib_words(name || ' ' || artist_name || ' ' || album_name)) WITH (fastupdate = off);

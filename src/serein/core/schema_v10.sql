-- Source state is separate from authored document lifecycle and legacy raw DDL.
CREATE TABLE source_lifecycle_sources (
    raw_id INTEGER PRIMARY KEY CHECK (raw_id > 0),
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    lifecycle TEXT NOT NULL CHECK (lifecycle IN ('hidden', 'superseded', 'tombstoned')),
    replacement_raw_id INTEGER,
    replacement_source_event_id TEXT,
    tombstone_id TEXT UNIQUE,
    occurred_at TEXT NOT NULL,
    UNIQUE (source, source_event_id),
    CHECK ((lifecycle = 'superseded') = (replacement_raw_id IS NOT NULL)),
    CHECK ((replacement_raw_id IS NULL) = (replacement_source_event_id IS NULL)),
    CHECK ((lifecycle = 'tombstoned') = (tombstone_id IS NOT NULL))
);

CREATE TABLE source_lifecycle_documents (
    document_id TEXT NOT NULL,
    raw_id INTEGER NOT NULL REFERENCES source_lifecycle_sources(raw_id),
    PRIMARY KEY (document_id, raw_id)
);

CREATE INDEX source_lifecycle_documents_by_raw ON source_lifecycle_documents(raw_id);

CREATE TABLE source_lifecycle_operations (
    operation_key TEXT PRIMARY KEY,
    request_sha256 TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('hide', 'supersede', 'privacy_delete')),
    raw_id INTEGER NOT NULL REFERENCES source_lifecycle_sources(raw_id),
    receipt_json TEXT NOT NULL,
    occurred_at TEXT NOT NULL
);

CREATE VIEW lifecycle_active_raw_events AS
SELECT r.* FROM raw_events r WHERE NOT EXISTS (
    SELECT 1 FROM source_lifecycle_sources s
    WHERE s.source = r.source AND s.source_event_id = r.source_event_id
);

CREATE VIEW lifecycle_raw_audit AS
SELECT r.*, COALESCE(s.lifecycle, 'active') AS lifecycle
FROM raw_events r LEFT JOIN source_lifecycle_sources s
    ON s.source = r.source AND s.source_event_id = r.source_event_id
WHERE s.lifecycle IS NULL OR s.lifecycle != 'tombstoned';

PRAGMA user_version = 10;

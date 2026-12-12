-- Restore state is identified by the authority's stable IDs, independent of local raw row numbers.
CREATE TABLE source_restore_cursor (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    lineage TEXT NOT NULL,
    ledger_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    applied_seq INTEGER NOT NULL CHECK (applied_seq >= 0),
    applied_hash TEXT NOT NULL CHECK (length(applied_hash) = 64 AND applied_hash NOT GLOB '*[^0-9a-f]*'),
    state TEXT NOT NULL CHECK (state IN ('recovering', 'ready')),
    updated_at TEXT NOT NULL
);

CREATE TABLE source_restore_receipts (
    seq INTEGER PRIMARY KEY CHECK (seq > 0),
    ledger_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    record_hash TEXT NOT NULL UNIQUE CHECK (length(record_hash) = 64 AND record_hash NOT GLOB '*[^0-9a-f]*'),
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    request_fingerprint TEXT NOT NULL CHECK (length(request_fingerprint) = 64 AND request_fingerprint NOT GLOB '*[^0-9a-f]*'),
    action TEXT NOT NULL CHECK (action IN ('hide', 'supersede', 'privacy_delete')),
    result TEXT NOT NULL CHECK (result IN ('hidden', 'superseded', 'tombstoned')),
    affected_count INTEGER NOT NULL CHECK (affected_count >= 0),
    occurred_at TEXT NOT NULL,
    UNIQUE (source, operation_id)
);

CREATE TABLE source_restore_guards (
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    lifecycle TEXT NOT NULL CHECK (lifecycle IN ('hidden', 'superseded', 'tombstoned')),
    replacement_source TEXT,
    replacement_source_event_id TEXT,
    tombstone_id TEXT UNIQUE,
    ledger_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    seq INTEGER NOT NULL REFERENCES source_restore_receipts(seq) DEFERRABLE INITIALLY DEFERRED,
    record_hash TEXT NOT NULL CHECK (length(record_hash) = 64 AND record_hash NOT GLOB '*[^0-9a-f]*'),
    PRIMARY KEY (source, source_event_id),
    CHECK ((lifecycle = 'superseded') = (replacement_source IS NOT NULL)),
    CHECK ((replacement_source IS NULL) = (replacement_source_event_id IS NULL)),
    CHECK ((lifecycle = 'tombstoned') = (tombstone_id IS NOT NULL))
) WITHOUT ROWID;

CREATE TABLE source_restore_documents (
    document_id TEXT NOT NULL,
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    PRIMARY KEY (document_id, source, source_event_id),
    FOREIGN KEY (source, source_event_id) REFERENCES source_restore_guards(source, source_event_id)
) WITHOUT ROWID;

CREATE INDEX source_restore_documents_by_source ON source_restore_documents(source, source_event_id);

-- Historical replacement edges survive lifecycle changes at either endpoint.
CREATE TABLE source_lifecycle_replacements (
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    replacement_source TEXT NOT NULL,
    replacement_source_event_id TEXT NOT NULL,
    PRIMARY KEY (source, source_event_id),
    CHECK ((source, source_event_id) != (replacement_source, replacement_source_event_id))
) WITHOUT ROWID;

-- Retiring a route must preserve enough identity to erase its producer later.
CREATE TABLE source_lifecycle_pipeline_proofs (
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('complete', 'batch', 'job')),
    dependency_id TEXT NOT NULL,
    PRIMARY KEY (source, source_event_id, kind, dependency_id),
    CHECK ((kind = 'complete') = (dependency_id = ''))
) WITHOUT ROWID;

DROP VIEW lifecycle_active_raw_events;
CREATE VIEW lifecycle_active_raw_events AS
SELECT r.* FROM raw_events r
WHERE NOT EXISTS (
    SELECT 1 FROM source_lifecycle_sources s WHERE (s.source, s.source_event_id) = (r.source, r.source_event_id)
) AND NOT EXISTS (
    SELECT 1 FROM source_restore_guards g WHERE (g.source, g.source_event_id) = (r.source, r.source_event_id)
);

DROP VIEW lifecycle_raw_audit;
CREATE VIEW lifecycle_raw_audit AS
SELECT r.*, CASE
    WHEN g.lifecycle = 'superseded' OR s.lifecycle = 'superseded' THEN 'superseded'
    WHEN g.lifecycle = 'hidden' OR s.lifecycle = 'hidden' THEN 'hidden'
    ELSE 'active'
END AS lifecycle
FROM raw_events r
LEFT JOIN source_lifecycle_sources s ON (s.source, s.source_event_id) = (r.source, r.source_event_id)
LEFT JOIN source_restore_guards g ON (g.source, g.source_event_id) = (r.source, r.source_event_id)
WHERE COALESCE(s.lifecycle, '') != 'tombstoned' AND COALESCE(g.lifecycle, '') != 'tombstoned';

PRAGMA user_version = 11;

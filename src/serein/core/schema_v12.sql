-- Multi-epoch restore receipts, epoch transition history, and managed index generations.
CREATE TABLE source_restore_receipts_v12 (
    seq INTEGER NOT NULL CHECK (seq > 0),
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
    PRIMARY KEY (epoch, seq),
    UNIQUE (source, operation_id)
) WITHOUT ROWID;

INSERT INTO source_restore_receipts_v12 (
    seq, ledger_id, epoch, record_hash, source, source_event_id,
    operation_id, request_fingerprint, action, result, affected_count, occurred_at
)
SELECT
    seq, ledger_id, epoch, record_hash, source, source_event_id,
    operation_id, request_fingerprint, action, result, affected_count, occurred_at
FROM source_restore_receipts;

CREATE TABLE source_restore_guards_v12 (
    source TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    lifecycle TEXT NOT NULL CHECK (lifecycle IN ('hidden', 'superseded', 'tombstoned')),
    replacement_source TEXT,
    replacement_source_event_id TEXT,
    tombstone_id TEXT UNIQUE,
    ledger_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    seq INTEGER NOT NULL,
    record_hash TEXT NOT NULL CHECK (length(record_hash) = 64 AND record_hash NOT GLOB '*[^0-9a-f]*'),
    PRIMARY KEY (source, source_event_id),
    FOREIGN KEY (epoch, seq) REFERENCES source_restore_receipts(epoch, seq) DEFERRABLE INITIALLY DEFERRED,
    CHECK ((lifecycle = 'superseded') = (replacement_source IS NOT NULL)),
    CHECK ((replacement_source IS NULL) = (replacement_source_event_id IS NULL)),
    CHECK ((lifecycle = 'tombstoned') = (tombstone_id IS NOT NULL))
) WITHOUT ROWID;

INSERT INTO source_restore_guards_v12 (
    source, source_event_id, lifecycle, replacement_source, replacement_source_event_id,
    tombstone_id, ledger_id, epoch, seq, record_hash
)
SELECT
    source, source_event_id, lifecycle, replacement_source, replacement_source_event_id,
    tombstone_id, ledger_id, epoch, seq, record_hash
FROM source_restore_guards;

DROP VIEW lifecycle_active_raw_events;
DROP VIEW lifecycle_raw_audit;
DROP TRIGGER IF EXISTS raw_block_restored_insert;
DROP TRIGGER IF EXISTS raw_block_restored_update;

DROP TABLE source_restore_guards;
DROP TABLE source_restore_receipts;

ALTER TABLE source_restore_receipts_v12 RENAME TO source_restore_receipts;
ALTER TABLE source_restore_guards_v12 RENAME TO source_restore_guards;

CREATE VIEW lifecycle_active_raw_events AS
SELECT r.* FROM raw_events r
WHERE NOT EXISTS (
    SELECT 1 FROM source_lifecycle_sources s WHERE (s.source, s.source_event_id) = (r.source, r.source_event_id)
) AND NOT EXISTS (
    SELECT 1 FROM source_restore_guards g WHERE (g.source, g.source_event_id) = (r.source, r.source_event_id)
);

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

CREATE TABLE source_restore_epoch_transitions (
    from_epoch TEXT PRIMARY KEY,
    to_epoch TEXT NOT NULL UNIQUE,
    lineage TEXT NOT NULL,
    ledger_id TEXT NOT NULL,
    from_final_seq INTEGER NOT NULL CHECK (from_final_seq >= 0),
    from_final_hash TEXT NOT NULL CHECK (length(from_final_hash) = 64 AND from_final_hash NOT GLOB '*[^0-9a-f]*'),
    certificate_sha256 TEXT NOT NULL UNIQUE CHECK (length(certificate_sha256) = 64 AND certificate_sha256 NOT GLOB '*[^0-9a-f]*'),
    key_id TEXT NOT NULL,
    transitioned_at TEXT NOT NULL,
    CHECK (from_epoch != to_epoch),
    CHECK ((from_final_seq = 0) = (from_final_hash = '0000000000000000000000000000000000000000000000000000000000000000'))
) WITHOUT ROWID;

CREATE TABLE source_restore_index_generations (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    generation_id TEXT NOT NULL,
    lineage TEXT NOT NULL,
    ledger_id TEXT NOT NULL,
    epoch TEXT NOT NULL,
    applied_seq INTEGER NOT NULL CHECK (applied_seq >= 0),
    applied_hash TEXT NOT NULL CHECK (length(applied_hash) = 64 AND applied_hash NOT GLOB '*[^0-9a-f]*'),
    manifest_sha256 TEXT NOT NULL CHECK (length(manifest_sha256) = 64 AND manifest_sha256 NOT GLOB '*[^0-9a-f]*'),
    index_filename TEXT NOT NULL,
    index_sha256 TEXT NOT NULL CHECK (length(index_sha256) = 64 AND index_sha256 NOT GLOB '*[^0-9a-f]*'),
    index_size_bytes INTEGER NOT NULL CHECK (index_size_bytes >= 0),
    rebuilt_at TEXT NOT NULL
);

PRAGMA user_version = 12;

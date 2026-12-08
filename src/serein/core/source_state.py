"""Canonical source gates shared by ingest, pipeline and recall."""

import json


TOMBSTONE_TRIGGER_SQL = """
CREATE TRIGGER IF NOT EXISTS raw_block_tombstone BEFORE INSERT ON raw_events
WHEN EXISTS (
    SELECT 1 FROM source_lifecycle_sources
    WHERE source=NEW.source AND source_event_id=NEW.source_event_id AND lifecycle='tombstoned'
) BEGIN
    SELECT RAISE(ABORT, 'source_tombstoned');
END;
""".strip()


def source_state_available(conn):
    return conn.execute(
        "SELECT 1 FROM main.sqlite_master WHERE name='source_lifecycle_sources'"
    ).fetchone() is not None


def ensure_tombstone_trigger(conn):
    if (source_state_available(conn)
            and conn.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='raw_events'").fetchone()):
        conn.execute(TOMBSTONE_TRIGGER_SQL)


def active_raw_table(conn):
    return "lifecycle_active_raw_events" if source_state_available(conn) else "raw_events"


def audit_raw_table(conn):
    return "lifecycle_raw_audit" if source_state_available(conn) else "raw_events"


def active_document_clause(conn, column="id"):
    if source_state_available(conn):
        return f"NOT EXISTS (SELECT 1 FROM source_lifecycle_documents _sld WHERE _sld.document_id={column})"
    return "1=1"


def inactive_document_ids(conn):
    if source_state_available(conn):
        return {row[0] for row in conn.execute("SELECT DISTINCT document_id FROM source_lifecycle_documents")}
    return set()


def is_document_active(conn, document_id):
    return document_lifecycle(conn, document_id) == "active"


def raw_lifecycle(conn, source, source_event_id):
    if source_event_id and source_state_available(conn):
        row = conn.execute(
            "SELECT lifecycle FROM source_lifecycle_sources WHERE source=? AND source_event_id=?",
            (source, source_event_id),
        ).fetchone()
        if row:
            return row[0]
    return "active"


def source_identity(source_key, metadata):
    try:
        parts = json.loads(source_key)
    except (TypeError, ValueError):
        parts = None
    if isinstance(parts, list) and len(parts) == 3 and all(isinstance(p, str) for p in parts):
        return parts[0], parts[2]
    if not isinstance(metadata, dict):
        return "", ""
    return (metadata.get("source_system") or metadata.get("source", ""),
            metadata.get("message_id") or metadata.get("source_event_id") or metadata.get("source_message_id", ""))


def document_lifecycle(conn, document_id):
    if source_state_available(conn):
        row = conn.execute(
            "SELECT s.lifecycle FROM source_lifecycle_documents d "
            "JOIN source_lifecycle_sources s USING(raw_id) WHERE d.document_id=? "
            "ORDER BY s.lifecycle='tombstoned' DESC, s.lifecycle='superseded' DESC LIMIT 1",
            (document_id,),
        ).fetchone()
        if row:
            return row[0]
    return "active"


def generation(conn):
    if source_state_available(conn):
        return conn.execute("SELECT COALESCE(max(rowid),0) FROM source_lifecycle_operations").fetchone()[0]
    return 0


def current_generation(database):
    from .store import Store
    with Store(database, read_only=True) as store:
        return generation(store.conn)

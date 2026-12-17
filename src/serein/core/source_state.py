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


TOMBSTONE_UPDATE_TRIGGER_SQL = """
CREATE TRIGGER IF NOT EXISTS raw_block_tombstone_update BEFORE UPDATE ON raw_events
WHEN EXISTS (
    SELECT 1 FROM source_lifecycle_sources s WHERE s.lifecycle='tombstoned'
    AND ((s.source, s.source_event_id) = (NEW.source, NEW.source_event_id)
         OR (s.source, s.source_event_id) = (OLD.source, OLD.source_event_id))
) BEGIN
    SELECT RAISE(ABORT, 'source_tombstoned');
END;
""".strip()

RAW_LIFECYCLE_TRIGGERS = {
    "raw_block_tombstone": TOMBSTONE_TRIGGER_SQL,
    "raw_block_tombstone_update": TOMBSTONE_UPDATE_TRIGGER_SQL,
}

RESTORE_GUARD_TRIGGERS = {
    "raw_block_restored_insert": """
CREATE TRIGGER IF NOT EXISTS raw_block_restored_insert BEFORE INSERT ON raw_events
WHEN EXISTS (
    SELECT 1 FROM source_restore_guards g
    WHERE (g.source, g.source_event_id) = (NEW.source, NEW.source_event_id)
) BEGIN
    SELECT RAISE(ABORT, 'source_restore_guarded');
END;
""".strip(),
    "raw_block_restored_update": """
CREATE TRIGGER IF NOT EXISTS raw_block_restored_update BEFORE UPDATE ON raw_events
WHEN EXISTS (
    SELECT 1 FROM source_restore_guards g
    WHERE (g.source, g.source_event_id) = (NEW.source, NEW.source_event_id)
       OR (g.source, g.source_event_id) = (OLD.source, OLD.source_event_id)
) BEGIN
    SELECT RAISE(ABORT, 'source_restore_guarded');
END;
""".strip(),
}
STATE_ORDER = {"active": 0, "hidden": 1, "superseded": 2, "tombstoned": 3}


def restore_state_available(conn):
    return conn.execute(
        "SELECT 1 FROM main.sqlite_master WHERE name='source_restore_guards' AND type='table'"
    ).fetchone() is not None


def source_state_available(conn):
    return conn.execute(
        "SELECT 1 FROM main.sqlite_master WHERE name='source_lifecycle_sources'"
    ).fetchone() is not None


def ensure_tombstone_trigger(conn):
    if (source_state_available(conn)
            and conn.execute("SELECT 1 FROM main.sqlite_master WHERE type='table' AND name='raw_events'").fetchone()):
        for sql in RAW_LIFECYCLE_TRIGGERS.values():
            conn.execute(sql)
        if restore_state_available(conn):
            for sql in RESTORE_GUARD_TRIGGERS.values():
                conn.execute(sql)


def active_raw_table(conn):
    return "lifecycle_active_raw_events" if source_state_available(conn) else "raw_events"


def audit_raw_table(conn):
    return "lifecycle_raw_audit" if source_state_available(conn) else "raw_events"


def active_document_clause(conn, column="id"):
    if not source_state_available(conn):
        return "1=1"
    clause = f"NOT EXISTS (SELECT 1 FROM source_lifecycle_documents _sld WHERE _sld.document_id={column})"
    if restore_state_available(conn):
        clause += f" AND NOT EXISTS (SELECT 1 FROM source_restore_documents _srd WHERE _srd.document_id={column})"
    return f"({clause})"


def inactive_document_ids(conn):
    if not source_state_available(conn):
        return set()
    query = "SELECT DISTINCT document_id FROM source_lifecycle_documents"
    if restore_state_available(conn):
        query += " UNION SELECT document_id FROM source_restore_documents"
    return {row[0] for row in conn.execute(query)}


def is_document_active(conn, document_id):
    return document_lifecycle(conn, document_id) == "active"


def restored_raw_lifecycle(conn, source, source_event_id):
    if source_event_id and restore_state_available(conn):
        row = conn.execute(
            "SELECT lifecycle FROM source_restore_guards WHERE source=? AND source_event_id=?",
            (source, source_event_id),
        ).fetchone()
        if row:
            return row[0]
    return "active"


def raw_lifecycle(conn, source, source_event_id):
    restored = restored_raw_lifecycle(conn, source, source_event_id)
    if source_event_id and restored != "tombstoned" and source_state_available(conn):
        row = conn.execute(
            "SELECT lifecycle FROM source_lifecycle_sources WHERE source=? AND source_event_id=?",
            (source, source_event_id),
        ).fetchone()
        if row:
            return max(restored, row[0], key=STATE_ORDER.__getitem__)
    return restored


class ReplacementError(ValueError):
    """A stable source replacement would contradict the stored history."""


_MAX_REPLACEMENT_DEPTH = 256


def source_replacement(conn, identity):
    rows = conn.execute(
        "SELECT replacement_source,replacement_source_event_id FROM source_lifecycle_replacements "
        "WHERE source=? AND source_event_id=? "
        "UNION SELECT source,replacement_source_event_id FROM source_lifecycle_sources "
        "WHERE source=? AND source_event_id=? AND lifecycle='superseded' "
        "UNION SELECT replacement_source,replacement_source_event_id FROM source_restore_guards "
        "WHERE source=? AND source_event_id=? AND lifecycle='superseded'",
        identity * 3,
    ).fetchall()
    if len(rows) > 1:
        raise ReplacementError("replacement_conflict")
    return tuple(rows[0]) if rows else None


def check_replacement(identity, replacement, current, *, edge_of, is_active):
    if current is not None and current != replacement:
        raise ReplacementError("replacement_conflict")
    # Walk history only to detect a cycle. Availability is checked at the
    # direct target when establishing a new edge. No body is read here.
    visited = {identity}
    target = replacement
    for _ in range(_MAX_REPLACEMENT_DEPTH):
        if target in visited:
            raise ReplacementError("replacement_cycle")
        visited.add(target)
        target = edge_of(target)
        if target is None:
            break
    else:
        raise ReplacementError("replacement_depth_exceeded")
    if current is None and not is_active(replacement):
        raise ReplacementError("replacement_unavailable")


def remember_replacement(conn, identity, replacement):
    conn.execute(
        "INSERT INTO source_lifecycle_replacements VALUES (?,?,?,?) "
        "ON CONFLICT(source,source_event_id) DO NOTHING", (*identity, *replacement),
    )


def raw_ingest_block(conn, source, source_event_id):
    if raw_lifecycle(conn, source, source_event_id) == "tombstoned":
        return "tombstoned"
    if restored_raw_lifecycle(conn, source, source_event_id) != "active":
        return "held"
    return None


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
    if not source_state_available(conn):
        return "active"
    query = ("SELECT s.lifecycle FROM source_lifecycle_documents d "
             "JOIN source_lifecycle_sources s USING(raw_id) WHERE d.document_id=?")
    parameters = (document_id,)
    if restore_state_available(conn):
        query += (" UNION ALL SELECT g.lifecycle FROM source_restore_documents d "
                  "JOIN source_restore_guards g USING(source, source_event_id) WHERE d.document_id=?")
        parameters += (document_id,)
    return max((row[0] for row in conn.execute(query, parameters)), default="active", key=STATE_ORDER.__getitem__)


def generation(conn):
    if not source_state_available(conn):
        return 0
    applied = conn.execute("SELECT COALESCE(max(rowid),0) FROM source_lifecycle_operations").fetchone()[0]
    if restore_state_available(conn):
        applied += conn.execute("SELECT count(*) FROM source_restore_receipts").fetchone()[0]
        if conn.execute(
            "SELECT 1 FROM main.sqlite_master WHERE name='source_restore_epoch_transitions' AND type='table'"
        ).fetchone():
            applied += conn.execute("SELECT count(*) FROM source_restore_epoch_transitions").fetchone()[0]
    return applied


def current_generation(database):
    from .store import Store
    with Store(database, read_only=True) as store:
        return generation(store.conn)

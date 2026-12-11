"""Receive the frozen cheng-lichuan-gateway-v4 raw projection v1."""

from contextlib import closing
from datetime import datetime
import json
import re

from ..core.source_state import raw_lifecycle
from ..core.store import digest, encode


CLIENT = "cheng-lichuan-gateway-v4"
VERSION = 1
_HASH_PREFIX = "v4:raw:1:"
_ENVELOPE_FIELDS = {"client", "source", "session_id", "events"}
_ROW_FIELDS = {"source_event_id", "conversation_id", "role", "created_at", "text"}
_PROJECTION_METADATA = {"seq", "turn_id", "projection_version"}
_PROJECTION_FIELDS = _ROW_FIELDS | _PROJECTION_METADATA
_SOURCE = re.compile(r"v4:[a-z0-9][a-z0-9_-]{0,63}")
_MESSAGE_ID = re.compile(r"msg_[0-9a-f]{32}")
_CONVERSATION_ID = re.compile(r"conv_[0-9a-f]{32}")
_TURN_ID = re.compile(r"turn_[0-9a-f]{32}")
_DIGEST = re.compile(r"[0-9a-f]{64}")


class InvalidProjection(ValueError):
    def __init__(self):
        super().__init__("invalid_projection")


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _projection_digest(fields):
    # V4 hashes sorted compact JSON with Unicode preserved and UTF-8 encoding.
    # The projection's validated field types exclude floats and other non-JSON values.
    return digest(encode(fields))


def _reply(event_id, status, *, projection_digest=None, raw_id=None):
    item = {"source_event_id": event_id, "status": status}
    if projection_digest is not None:
        item["projection_digest"] = projection_digest
    if raw_id is not None:
        item["raw_id"] = raw_id
    confirmed = status in ("inserted", "duplicate")
    return (200 if confirmed else 409), {"ok": confirmed, "items": [item]}


def _parse(body, idempotency_keys):
    source, events = body.get("source"), body.get("events")
    if not _matches(_SOURCE, source) or not isinstance(events, list) or len(events) != 1:
        raise InvalidProjection()
    event = events[0]
    if not isinstance(event, dict) or not _matches(_MESSAGE_ID, event.get("source_event_id")):
        raise InvalidProjection()
    event_id = event["source_event_id"]
    if idempotency_keys != [f"serein:raw_ingest:{source}:{event_id}"]:
        raise InvalidProjection()

    # The client's explicit marker opts in. Unsupported versions and additional
    # metadata must never be ingested as if they were the same projection.
    version = event.get("projection_version")
    if (body.keys() != _ENVELOPE_FIELDS or event.keys() != _PROJECTION_FIELDS | {"projection_digest"}
            or type(version) is not int or version != VERSION):
        return source, event_id, None

    session, seq = body["session_id"], event["seq"]
    text, created_at = event["text"], event["created_at"]
    if (not _matches(_CONVERSATION_ID, session) or event["conversation_id"] != session
            or not _matches(_TURN_ID, event["turn_id"]) or type(seq) is not int or not 0 < seq < 2**63
            or event["role"] not in ("user", "assistant")
            or not isinstance(text, str) or not text or text.isspace()
            or not isinstance(created_at, str) or len(created_at) > 80
            or not _matches(_DIGEST, event["projection_digest"])):
        raise InvalidProjection()
    fields = {key: event[key] for key in _PROJECTION_FIELDS}
    try:
        if datetime.fromisoformat(created_at).utcoffset() is None:
            raise InvalidProjection()
        computed = _projection_digest(fields)
    except (ValueError, OverflowError):
        raise InvalidProjection() from None
    return source, event_id, (session, fields, computed, event["projection_digest"])


def _saved_digest(row):
    if row["id"] <= 0 or row["client"] != CLIENT or row["session_id"] != row["conversation_id"]:
        return None
    stored_hash = row["event_hash"]
    if not isinstance(stored_hash, str) or not stored_hash.startswith(_HASH_PREFIX):
        return None
    try:
        metadata = json.loads(row["metadata_json"])
        if (not isinstance(metadata, dict) or metadata.keys() != _PROJECTION_METADATA
                or row["metadata_json"] != encode(metadata)):
            return None
        fields = {**metadata, **{key: row[key] for key in _ROW_FIELDS}}
        computed = _projection_digest(fields)
    except (ValueError, TypeError, RecursionError):
        return None
    return computed if stored_hash == _HASH_PREFIX + computed else None


def ingest(archive, body, idempotency_keys):
    source, event_id, projection = _parse(body, idempotency_keys)
    if projection is None:
        return _reply(event_id, "conflict")

    session, fields, computed, supplied = projection
    # The write lock covers the lifecycle check, stable identity lookup and raw/FTS insert.
    # Exiting the connection context commits before the HTTP response can be sent.
    with closing(archive._connect()) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        state = raw_lifecycle(conn, source, event_id)
        if state != "active":
            return _reply(event_id, "tombstoned" if state == "tombstoned" else "held")

        row = conn.execute(
            "SELECT * FROM raw_events WHERE source = ? AND source_event_id = ?", (source, event_id),
        ).fetchone()
        if row is not None:
            saved = _saved_digest(row)
            if saved == computed == supplied:
                return _reply(event_id, "duplicate", projection_digest=saved, raw_id=row["id"])
            return _reply(event_id, "conflict", projection_digest=saved)
        if computed != supplied:
            return _reply(event_id, "conflict", projection_digest=computed)

        # A legacy insert uses a different hash namespace and cannot prove a V4 receipt.
        # Persist the otherwise missing projection fields without copying the original text.
        event = {key: fields[key] for key in _ROW_FIELDS}
        event.update(source=source, session_id=session, client=CLIENT, ingested_at=archive._now_iso(),
                     event_hash=_HASH_PREFIX + computed,
                     metadata_json=encode({key: fields[key] for key in _PROJECTION_METADATA}))
        status, raw_id = archive._insert_event_on_connection(conn, event, strict_fts=True)
        if status != "inserted":
            return _reply(event_id, "tombstoned" if status == "tombstoned" else "conflict")
        return _reply(event_id, "inserted", projection_digest=computed, raw_id=raw_id)

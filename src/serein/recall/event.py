"""Event evidence and time rules; no Scene cue or emotional weighting."""

from datetime import date
import json

from ..core.source_state import raw_lifecycle, source_identity
from .scene import domain_rejection


def memory_date(document):
    metadata = document["metadata"]
    value = metadata.get("local_date") or metadata.get("date")
    if not isinstance(value, str):
        return None
    try:
        return date.fromisoformat(value[:10]).isoformat()
    except ValueError:
        return None


def _duplicate_key(reader, document):
    body = document['body_md'].strip()
    if not body:
        return None
    conn = reader.store.conn
    sources = set()
    for row in conn.execute(
        'SELECT b.source_id,s.source_key,s.metadata_json FROM evidence_bindings b '
        'LEFT JOIN sources s ON s.id=b.source_id WHERE b.document_id=? AND b.active=1',
        (document['id'],),
    ):
        # An unavailable active binding would make the comparison incomplete.
        if row['source_key'] is None:
            return None
        try:
            identity = source_identity(row['source_key'], json.loads(row['metadata_json']))
        except (TypeError, ValueError):
            return None
        if not all(isinstance(part, str) for part in identity) or raw_lifecycle(conn, *identity) != 'active':
            return None
        sources.add(row['source_id'])
    return (frozenset(sources), body) if sources else None


def automatic_duplicate_keys(reader, query, policy):
    """Seed this selection only with readable Events in the caller's cooldown window."""
    if not (policy.dedupe_same_source_events and query.user_utterance and query.mode == 'surface'):
        return None
    seen = set()
    refs = {ref for ref in query.delivered_ids if isinstance(ref, str) and ref.startswith('event:')}
    for ref in refs:
        if ref in query.exclude_ids or ref.removeprefix('event:') in query.exclude_ids:
            continue
        obj = reader.read(ref, with_evidence=False)
        if not obj['readable'] or not obj['surface_state']['can_surface']:
            continue
        document = obj['document']
        if domain_rejection(document, query, policy):
            continue
        key = _duplicate_key(reader, document)
        if key is not None:
            seen.add(key)
    return seen


def is_selected_duplicate(reader, obj, seen):
    if seen is None or obj['kind'] != 'event':
        return False
    key = _duplicate_key(reader, obj['document'])
    if key is None:
        return False
    if key in seen:
        return True
    seen.add(key)
    return False


def annotate(hit):
    document = hit["object"]["document"]
    return {**hit, "time": {"event_date": memory_date(document), "recorded_at": document["created_at"],
                            "note": "Original event date is distinct from record creation; relative prose dates are historical."}}

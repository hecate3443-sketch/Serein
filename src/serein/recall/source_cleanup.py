"""Clear configured retrieval copies using the canonical write transaction."""

import json
from pathlib import Path

from .index import APPLICATION_ID, REMOVED_TABLE
from .passage_layouts import layout_path


def _paths(store, settings):
    from ..configured_models import model_index
    from ..deployment import read_from_store, task_model_from_settings

    paths = {}

    def add(path, kind, *, optional=False):
        path = Path(path).resolve()
        try:
            path.stat()
        except FileNotFoundError:
            if optional:
                return
            raise
        if not path.is_file() or path == store.path.resolve() or paths.get(path, kind) != kind:
            raise ValueError("configured lifecycle index path is invalid")
        paths[path] = kind

    def search(path, *, optional=False):
        add(path, "search", optional=optional)
        directory = Path(path).parent
        add(directory / "fact_event_lexical_shadow.sqlite", "lexical", optional=True)
        add(directory / "memory_cue_passage_embeddings.sqlite", "cues", optional=True)

    def scope(profile):
        if profile:
            profile = Path(profile)
            data = json.loads(profile.read_text(encoding="utf-8"))
            if data.get("entity_database"):
                add(profile.parent / data["entity_database"], "scope")

    saved = read_from_store(store)
    if settings.index:
        search(settings.index)
    scope({**settings.recall, **saved["recall"]}.get("germany_policy_file"))
    model = task_model_from_settings(saved, "embedding")
    if model:
        root = model_index(settings, model)
        search(root / "index.sqlite", optional=not (root / "ready.json").exists())
        add(root / "scope.sqlite", "scope", optional=not (root / "ready.json").exists())
        if (root / "policy.json").is_file():
            scope(root / "policy.json")
    add(layout_path(store.path), "layouts", optional=True)
    return paths


def _rows(conn, schema, table, columns):
    return conn.execute(f"SELECT {columns} FROM {schema}.{table}")


def _delete(conn, schema, table, column, keys):
    conn.executemany(f"DELETE FROM {schema}.{table} WHERE {column}=?", ((key,) for key in keys))


def _purge_search(conn, schema, tables, deps, entity_keys):
    required = {"documents", "terms", "vectors", "settings"}
    if (not required <= tables
            or conn.execute(f"PRAGMA {schema}.application_id").fetchone()[0] != APPLICATION_ID
            or conn.execute(f"PRAGMA {schema}.user_version").fetchone()[0] != 1
            or not conn.execute(f"SELECT 1 FROM {schema}.settings WHERE key='build_counts'").fetchone()):
        raise ValueError("configured search index is invalid")

    if "entity_observations" in tables:
        table = f"{schema}.entity_observations"
        for row in _rows(conn, schema, "entity_observations", "rowid,document_id,entity_key,text,supports_json"):
            if (row["document_id"] in deps.documents or deps.refers(json.loads(row["supports_json"]))
                    or deps.refers(row["text"], literal=True)):
                entity_keys.add(row["entity_key"])
                conn.execute(f"DELETE FROM {table} WHERE rowid=?", (row["rowid"],))
    if "entity_terms" in tables:
        candidate_keys = set(entity_keys)
        candidate_keys.update(row["entity_key"] for row in
                              _rows(conn, schema, "entity_terms", "entity_key,text")
                              if deps.refers(row["text"], literal=True))
        if "entity_observations" in tables:
            candidate_keys.difference_update(row[0] for row in _rows(
                conn, schema, "entity_observations", "DISTINCT entity_key"))
        _delete(conn, schema, "entity_terms", "entity_key", candidate_keys)

    for table, column in (("terms", "id"), ("vectors", "id"), ("passages", "document_id"),
                          ("passage_owners", "document_id"), ("documents", "id")):
        if table in tables:
            _delete(conn, schema, table, column, deps.documents)
    if "dream_vectors" in tables and (deps.works or deps.documents):
        _delete(conn, schema, "dream_vectors", "id", deps.works | deps.documents)
    if deps.documents:
        conn.execute(f"INSERT INTO {schema}.terms(terms) VALUES ('rebuild')")
        conn.execute(f"CREATE TABLE IF NOT EXISTS {schema}.{REMOVED_TABLE}(id TEXT PRIMARY KEY)")
        conn.executemany(f"INSERT OR IGNORE INTO {schema}.{REMOVED_TABLE} VALUES (?)",
                         ((key,) for key in deps.documents))


def _purge_scope(conn, schema, tables, deps, entity_keys):
    if not {"observed_entities", "scope_anchors"} <= tables:
        raise ValueError("configured scope index is invalid")
    for row in _rows(conn, schema, "observed_entities",
                     "rowid,owner_id,entity_key,entity_text,supports_json"):
        if (row["owner_id"] in deps.documents or deps.refers(json.loads(row["supports_json"]))
                or deps.refers(row["entity_text"], literal=True)):
            entity_keys.add(row["entity_key"])
            _delete(conn, schema, "observed_entities", "rowid", [row["rowid"]])
    affected_pairs = set()
    if "arc_observed_entities" in tables:
        for row in _rows(conn, schema, "arc_observed_entities",
                         "rowid,arc_key,entity_key,entity_text,members_json"):
            if (row["arc_key"] in deps.arcs or deps.refers(json.loads(row["members_json"]))
                    or deps.refers(row["entity_text"], literal=True)):
                affected_pairs.add((row["arc_key"], row["entity_key"]))
                _delete(conn, schema, "arc_observed_entities", "rowid", [row["rowid"]])
    for row in _rows(conn, schema, "scope_anchors", "rowid,arc_key,entity_key,entity_text"):
        if ((row["arc_key"], row["entity_key"]) in affected_pairs or row["arc_key"] in deps.arcs
                or deps.refers(row["entity_text"], literal=True)):
            entity_keys.add(row["entity_key"])
            _delete(conn, schema, "scope_anchors", "rowid", [row["rowid"]])
    if "observed_entity_owner_state" in tables:
        _delete(conn, schema, "observed_entity_owner_state", "owner_id", deps.documents)
    if "owner_arc_link_candidates" in tables:
        for row in _rows(conn, schema, "owner_arc_link_candidates", "rowid,owner_id,arc_key,signals_json"):
            if (row["owner_id"] in deps.documents or row["arc_key"] in deps.arcs
                    or deps.refers(json.loads(row["signals_json"]), literal=True)):
                _delete(conn, schema, "owner_arc_link_candidates", "rowid", [row["rowid"]])


def purge_indexes(store, settings, deps):
    """SQLite rollback journals give the attached files one commit boundary."""
    conn = store.conn
    attached = []
    for number, (path, kind) in enumerate(_paths(store, settings).items()):
        schema = f"lifecycle_cache_{number}"
        conn.execute(f"ATTACH DATABASE ? AS {schema}", (path.as_uri() + "?mode=rw",))
        if (conn.execute(f"PRAGMA {schema}.journal_mode").fetchone()[0] not in {"delete", "truncate"}
                or conn.execute(f"PRAGMA {schema}.synchronous").fetchone()[0] < 2):
            raise ValueError("configured cache cannot participate in a durable atomic delete")
        conn.execute(f"PRAGMA {schema}.secure_delete=ON")
        tables = {row[0] for row in conn.execute(f"SELECT name FROM {schema}.sqlite_master WHERE type='table'")}
        attached.append((kind, schema, tables))

    entity_keys = set()
    for kind, schema, tables in sorted(attached, key=lambda entry: entry[0] != "scope"):
        if kind == "scope":
            _purge_scope(conn, schema, tables, deps, entity_keys)
        elif kind == "search":
            _purge_search(conn, schema, tables, deps, entity_keys)
        elif kind == "lexical":
            if not {"lexical_terms", "lexical_documents", "lexical_stats"} <= tables:
                raise ValueError("configured lexical index is invalid")
            _delete(conn, schema, "lexical_terms", "item_id", deps.documents)
            _delete(conn, schema, "lexical_documents", "item_id", deps.documents)
            conn.execute(f"DELETE FROM {schema}.lexical_stats")
            conn.execute(f"INSERT INTO {schema}.lexical_stats SELECT term,count(*) FROM {schema}.lexical_terms GROUP BY term")
        elif kind == "cues":
            if "memory_cue_passage_embeddings" not in tables:
                raise ValueError("configured cue index is invalid")
            for table in ("memory_cue_passage_embeddings", "memory_cue_passage_scene_state",
                          "memory_cue_passage_attempts"):
                if table in tables:
                    _delete(conn, schema, table, "scene_id", deps.documents)
        elif kind == "layouts":
            _delete(conn, schema, "layouts", "document_id", deps.documents)

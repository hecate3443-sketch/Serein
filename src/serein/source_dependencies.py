"""Find and remove the active SQLite copies of one canonical original.

The caller owns the write transaction. Optional feature tables are never created
by a lifecycle request.
"""

from collections import defaultdict
import json
import re

from .core.store import encode


RETIRED_BATCH = "superseded_source_lifecycle"
RAW_REFERENCE_FIELDS = {
    "raw_id", "raw_ids", "source_message_id", "source_message_ids", "source_ids",
    "recent_source_message_ids", "read_source_ids", "stable_source_message_ids",
    "owned_source_message_ids", "parked_context_source_ids",
}


# A numeric ID is meaningful only in these published older pipeline shapes.
_MESSAGE_PATHS = {
    (field, "*") for field in ("messages", "routing_messages", "recent", "parked", "context_messages", "recent_turns")
} | {
    ("component", field, "*") for field in ("messages", "context_messages")
} | {
    ("components", "*", field, "*") for field in ("messages", "context_messages")
}
_REFERENCE_PATHS = {
    (), ("routing_frame",), ("event",), ("events", "*"), ("component",), ("components", "*"),
    ("component", "context_receipt"), ("component", "memberships", "*"), ("memberships", "*"),
    ("source_bindings", "*"), ("event", "source_bindings", "*"), ("materials", "*"),
}
_PIPELINE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@-]{0,255}")
_PROOFS = "source_lifecycle_pipeline_proofs"
_BODY_BATCHES = (
    ("pipeline_batches", "id", "WHERE input_json != '{}' OR result_json IS NOT NULL"),
    ("pipeline_jobs", "batch_id", ""),
    ("pipeline_pending_materials", "batch_id", ""),
    ("pipeline_media", "batch_id", ""),
)
_BODY_JOBS = ("pipeline_attempts", "pipeline_job_failures")
_PAYLOADS_BY_OWNER = (
    ("batches", _BODY_BATCHES),
    ("jobs", tuple((table, "job_id", "") for table in _BODY_JOBS)),
    ("routes", (
        ("pipeline_routes", "raw_id", "WHERE route_json!='{}'"),
        ("pipeline_route_provenance", "raw_id", "WHERE route_json!='{}'"),
    )),
    ("tracks", (("pipeline_tracks", "id", "WHERE card_json!='{}'"),)),
    ("documents", (
        ("pipeline_event_details", "event_id", "WHERE details_json!='{}'"),
        ("pipeline_arc_links", "event_id", ""),
    )),
)


class DependenciesUnproven(ValueError):
    """A retired source has no complete, reconstructible pipeline lineage."""


def _tables(conn):
    return {row[0] for row in conn.execute("SELECT name FROM main.sqlite_master WHERE type='table'")}


def _job_batch_ids(job_id, batch_ids):
    if not isinstance(job_id, str):
        raise DependenciesUnproven("pipeline_dependencies_unproven")
    # A batch ID may itself contain colons. Each exact prefix ending at a
    # colon is a candidate until an explicit pipeline_jobs batch_id is known.
    return {job_id[:index] for index, char in enumerate(job_id)
            if char == ":" and job_id[:index] in batch_ids}


def unproven_legacy_pipeline(conn, *, identity=None, dependencies=None):
    target = "AND (s.source,s.source_event_id)=(?,?) " if identity is not None else ""
    legacy = conn.execute(
        "SELECT 1 FROM source_lifecycle_sources s WHERE NOT EXISTS ("
        "SELECT 1 FROM source_lifecycle_pipeline_proofs p WHERE p.source=s.source "
        f"AND p.source_event_id=s.source_event_id AND p.kind='complete') {target}LIMIT 1",
        identity or (),
    ).fetchone()
    if not legacy:
        return False
    # An older retire operation could remove members from other producers as
    # well, so a batch's status or surviving edges alone do not prove coverage.
    tables = _tables(conn) if dependencies is None else dependencies.tables
    for owner, group in _PAYLOADS_BY_OWNER:
        covered = () if dependencies is None else getattr(dependencies, owner)
        if any(row[0] not in covered for table, column, where in group if table in tables
               for row in conn.execute(f"SELECT DISTINCT {column} FROM main.{table} {where}")):
            return True
    return False


def _json(value):
    return json.loads(value) if value is not None else None


def _values(value):
    return value if isinstance(value, list) else [value]


def _identity_fields(value, pipeline):
    sources = [value[key] for key in ("source", "source_system") if value.get(key) not in (None, "")]
    events = [value[key] for key in ("source_event_id", "message_id") if value.get(key) not in (None, "")]
    legacy_event = value.get("source_message_id")
    if not events and legacy_event not in (None, "") and (
            not pipeline or isinstance(legacy_event, str) and not legacy_event.isdecimal()):
        events.append(legacy_event)
    return sources, events


def _pipeline_members(value, path=(), sources=()):
    """Find stable identities and legacy local IDs in a frozen batch or job."""
    if isinstance(value, dict):
        local_sources, events = _identity_fields(value, pipeline=True)
        sources = local_sources or sources
        stable = {(source, event) for source in sources for event in events
                  if isinstance(source, str) and isinstance(event, str)}
        if stable:
            yield from stable
        else:
            keys = ({"id", "raw_id"} if path in _MESSAGE_PATHS else
                    value.keys() & RAW_REFERENCE_FIELDS if path in _REFERENCE_PATHS else ())
            for key in keys:
                for item in _values(value.get(key)):
                    if type(item) is int or isinstance(item, str) and item.isascii() and item.isdecimal():
                        yield str(item)
        for key, item in value.items():
            yield from _pipeline_members(item, (*path, key), sources)
    elif isinstance(value, list):
        if len(value) == 3 and all(isinstance(item, str) for item in value) and value[0].startswith("v4:"):
            yield value[0], value[2]
        else:
            for item in value:
                yield from _pipeline_members(item, (*path, "*"), sources)


class Dependencies:
    def __init__(self, conn, raw, *, identity=None):
        self.conn = conn
        self.raw = raw
        self.raw_id = raw["id"] if raw is not None else None
        self.identity = identity if identity is not None else (raw["source"], raw["source_event_id"])
        self.tables = _tables(conn)
        self.sources = set()
        self.documents = {row[0] for row in conn.execute(
            "SELECT document_id FROM source_lifecycle_documents JOIN source_lifecycle_sources USING(raw_id) "
            "WHERE source=? AND source_event_id=? UNION "
            "SELECT document_id FROM source_restore_documents WHERE source=? AND source_event_id=?", self.identity * 2)}
        saved = conn.execute(
            f"SELECT kind,dependency_id FROM {_PROOFS} WHERE source=? AND source_event_id=?", self.identity
        ).fetchall()
        self.tracks = set()
        self.batches = {key for kind, key in saved if kind == "batch"}
        self.jobs = {key for kind, key in saved if kind == "job"}
        self.shared_memberships = set()
        self.shared_batches = set()
        self.shared_routes = set()
        self.ambiguous_jobs = set()
        self.ambiguous_batch_members = False
        self.routes = {self.raw_id} if raw else set()
        self.images = set()
        self.arcs = set()
        self.works = set()

    def rows(self, table, columns="*"):
        if table in self.tables:
            yield from self.conn.execute(f"SELECT {columns} FROM main.{table}")

    def _remove(self, table, column, keys):
        if table in self.tables:
            self.conn.executemany(f"DELETE FROM main.{table} WHERE {column}=?", ((key,) for key in keys))

    def _local_id(self, value):
        return self.raw_id is not None and type(value) in (int, str) and str(value) == str(self.raw_id)

    def _metadata_identity(self, value, pipeline=False):
        source, event = self.identity
        sources, events = _identity_fields(value, pipeline)
        if any(item != source for item in sources) or any(item != event for item in events):
            return None
        return bool(sources), bool(events)

    def refers(self, value, *, pipeline=False, literal=False, routing=True, raw_metadata=False):
        return self._refers(value, pipeline, literal, routing, raw_metadata, (), (False, False))

    def _refers(self, value, pipeline, literal, routing, raw_metadata, path, matched):
        if isinstance(value, dict):
            explicit = self._metadata_identity(value, pipeline)
            if explicit is None:
                return False
            matched = matched[0] or explicit[0], matched[1] or explicit[1]
            if all(matched):
                return True
            if (raw_metadata and path == () and self._local_id(value.get("raw_id"))
                    or pipeline and path in _MESSAGE_PATHS
                    and any(self._local_id(value.get(key)) for key in ("id", "raw_id"))
                    or pipeline and path in _REFERENCE_PATHS
                    and any(self._local_id(item) for key in value.keys() & RAW_REFERENCE_FIELDS
                            for item in _values(value[key]))):
                return True
            return any(self._refers(item, pipeline, literal, routing, raw_metadata, (*path, key), matched)
                       for key, item in value.items())
        if isinstance(value, list):
            if len(value) == 3 and all(isinstance(item, str) for item in value):
                if value[0].startswith("v4:"):
                    return (value[0], value[2]) == self.identity
            return any(self._refers(item, pipeline, literal, routing, raw_metadata, (*path, "*"), matched)
                       for item in value)
        if not isinstance(value, str):
            return False
        identifier = value.split(":", 1)[1] if value.startswith(("event:", "scene:", "narrative:", "source:")) else value
        if (value in self.documents or value in self.works
                or identifier in self.documents or identifier in self.sources):
            return True
        if routing and (value in self.tracks or value in self.batches or value in self.jobs):
            return True
        if value.startswith(("[", "{")):
            try:
                nested = json.loads(value)
            except ValueError:
                pass
            else:
                # Serialized text may contain stable references but does not
                # acquire permission to match arbitrary numeric IDs.
                return self._refers(nested, False, literal, routing, False, (*path, "<json>"), matched)
        return literal and self.raw is not None and len(self.raw["text"]) >= 16 and self.raw["text"] in value

    def _source_matches(self, source_key, metadata):
        try:
            parts = json.loads(source_key)
        except (TypeError, ValueError):
            parts = None
        if isinstance(parts, list) and len(parts) == 3 and all(isinstance(part, str) for part in parts):
            return (parts[0], parts[2]) == self.identity
        if not isinstance(metadata, dict):
            return False
        parts = self._metadata_identity(metadata)
        return parts is not None and (all(parts) or self._local_id(metadata.get("raw_id")))

    def _document_edges(self):
        for row in self.rows("event_replacements", "predecessor_id,successor_id"):
            yield row["predecessor_id"], row["successor_id"]
        for row in self.rows("fact_event_replacement_edges", "predecessor_id,successor_id"):
            yield row["predecessor_id"], row["successor_id"]
        for row in self.rows("narrative_materials", "document_id,target_id,disposition"):
            if row["disposition"] in ("linked", "appended"):
                yield row["target_id"], row["document_id"]

    def discover(self):
        for row in self.rows("sources", "id,source_key,metadata_json"):
            meta = _json(row["metadata_json"])
            if self._source_matches(row["source_key"], meta):
                self.sources.add(row["id"])
        for row in self.rows("evidence_bindings", "document_id,source_id,metadata_json"):
            if row["source_id"] in self.sources or self.refers(_json(row["metadata_json"]), raw_metadata=True):
                self.documents.add(row["document_id"])
        for row in self.rows("fact_event_sources", "item_id,source_system,message_id"):
            if (row["source_system"], row["message_id"]) == self.identity:
                self.documents.add(row["item_id"])

        revisions = [(row["document_id"], _json(row["metadata_json"]))
                     for row in self.rows("revisions", "document_id,metadata_json")]
        details = [(row["event_id"], _json(row["details_json"]))
                   for row in self.rows("pipeline_event_details")]
        batches = [(row["id"], _json(row["input_json"]), _json(row["result_json"]))
                   for row in self.rows("pipeline_batches")]
        jobs = [(row["id"], row["batch_id"], _json(row["request_json"]), _json(row["output_json"]))
                for row in self.rows("pipeline_jobs")]
        attempts = [(row["job_id"], row["output_text"], row["error"])
                    for row in self.rows("pipeline_attempts", "job_id,output_text,error")]
        attempts.extend((row["job_id"], None, row["error"])
                        for row in self.rows("pipeline_job_failures", "job_id,error"))
        processing = [(row["raw_id"], row["operation_id"])
                      for row in self.rows("raw_processing", "raw_id,operation_id")]
        pending = [(row["batch_id"], _json(row["source_ids_json"]))
                   for row in self.rows("pipeline_pending_materials", "batch_id,source_ids_json")]
        tracks = [(row["id"], _json(row["card_json"])) for row in self.rows("pipeline_tracks")]
        routes = {row["raw_id"]: _json(row["route_json"]) for row in self.rows("pipeline_routes")}
        provenance = [(row["raw_id"], row["batch_id"], _json(row["route_json"]))
                      for row in self.rows("pipeline_route_provenance")]
        edges = list(self._document_edges())
        origins = [(row["item_id"], row["origin_id"]) for row in self.rows("fact_events", "item_id,origin_id")]

        media = list(self.rows("pipeline_media", "batch_id,source_message_id,sha256"))
        memberships = list(self.conn.execute(
            f"SELECT source,source_event_id,dependency_id FROM {_PROOFS} WHERE kind='batch'"))
        batch_ids = ({batch for batch, *_ in batches} | {batch for _, batch, *_ in jobs}
                     | {batch for _, batch, _ in provenance} | {batch for batch, _ in pending}
                     | {row["batch_id"] for row in media} | {batch for _, _, batch in memberships})
        mirrored = {job: batch for job, batch, *_ in jobs}
        parents = {job: {mirrored[job]} if job in mirrored else _job_batch_ids(job, batch_ids)
                   for job, _, _ in attempts}
        self.batches.update(batch for raw_id, batch in processing if self._local_id(raw_id) and batch in batch_ids)
        for row in media:
            if self._local_id(row["source_message_id"]):
                self.batches.add(row["batch_id"])
                self.images.add(row["sha256"])
        for row in self.rows("pipeline_image_holds", "raw_id,sha256"):
            if self._local_id(row["raw_id"]):
                self.images.add(row["sha256"])
        for batch, ids in pending:
            if any(self._local_id(item) for item in ids):
                self.batches.add(batch)

        while True:
            before = (len(self.documents), len(self.batches), len(self.tracks), len(self.routes), len(self.jobs))
            self.documents.update(key for key, meta in revisions
                                  if self.refers(meta, routing=False, raw_metadata=True))
            self.documents.update(key for key, detail in details if self.refers(detail, pipeline=True))
            self.documents.update(successor for predecessor, successor in edges if predecessor in self.documents)
            self.batches.update(batch for batch, *payloads in batches if any(
                self.refers(payload, pipeline=True, literal=True) for payload in payloads))
            self.batches.update(batch for job, batch, *payloads in jobs if job in self.jobs or any(
                self.refers(payload, pipeline=True, literal=True) for payload in payloads))
            self.jobs.update(job for job, batch, *_ in jobs if batch in self.batches)
            self.jobs.update(job for job, output, error in attempts if (
                parents[job] & self.batches or self.refers(output, literal=True) or self.refers(error, literal=True)))
            self.batches.update(next(iter(parents[job])) for job in parents.keys() & self.jobs
                                if len(parents[job]) == 1)
            for raw_id, batch, route in provenance:
                if self._local_id(raw_id) or self.refers(route, pipeline=True):
                    self.batches.add(batch)
                    self.routes.add(raw_id)
            self.routes.update(raw_id for raw_id, route in routes.items() if self.refers(route, pipeline=True))
            target_route = routes.get(self.raw_id)
            if target_route is None:
                target_route = next((route for raw_id, _, route in provenance if raw_id == self.raw_id), {})
            if isinstance(target_route, dict):
                self.tracks.update(filter(None, [target_route.get("primary_track_id"),
                                                  *target_route.get("context_track_ids", [])]))
            self.tracks.update(key for key, card in tracks if self.refers(card, pipeline=True, literal=True))
            for key, origin in origins:
                if origin and origin.startswith("assistant_bridge:"):
                    producer = origin.removeprefix("assistant_bridge:").rpartition(":")[0]
                    if producer in self.batches:
                        self.documents.add(key)
            after = (len(self.documents), len(self.batches), len(self.tracks), len(self.routes), len(self.jobs))
            if after == before:
                break

        self.ambiguous_jobs = {job for job in self.jobs & parents.keys() if len(parents[job]) > 1}
        self._record_batch_members(batches, jobs, attempts, parents, provenance, processing,
                                   pending, media, memberships)
        for row in self.rows("historical_works", "id,metadata_json"):
            if self.refers(_json(row["metadata_json"]), routing=False):
                self.works.add(row["id"])

        for key, metadata in revisions:
            if key in self.documents and isinstance(metadata, dict):
                registry = metadata.get("legacy_registry", metadata)
                if isinstance(registry, dict) and isinstance(registry.get("arc_key"), str):
                    self.arcs.add(registry["arc_key"])

    def _record_batch_members(self, batches, jobs, attempts, parents, provenance, processing,
                              pending, media, memberships):
        local = {str(row["id"]): (row["source"], row["source_event_id"])
                 for row in self.rows("raw_events", "id,source,source_event_id")}
        self.shared_routes = {raw_id for raw_id in self.routes
                              if local.get(str(raw_id), self.identity) != self.identity}
        self.routes.difference_update(self.shared_routes)
        if not self.batches:
            return
        members = defaultdict(set)
        for batch, *payloads in batches:
            if batch in self.batches:
                members[batch].update(member for payload in payloads for member in _pipeline_members(payload))
        for _, batch, *payloads in jobs:
            if batch in self.batches:
                members[batch].update(member for payload in payloads for member in _pipeline_members(payload))
        for job, output, error in attempts:
            for batch in parents[job] & self.batches:
                for payload in (output, error):
                    if isinstance(payload, str) and payload.startswith(("[", "{")):
                        try:
                            value = json.loads(payload)
                        except ValueError:
                            continue
                        members[batch].update(_pipeline_members(value))
        for raw_id, batch, payload in provenance:
            if batch in self.batches:
                members[batch].update(_pipeline_members(payload))
                members[batch].add(str(raw_id))
        for raw_id, batch in processing:
            if batch in self.batches:
                members[batch].add(str(raw_id))
        for batch, ids in pending:
            if batch in self.batches:
                members[batch].update(str(raw_id) for raw_id in ids)
        for row in media:
            if row["batch_id"] in self.batches:
                members[row["batch_id"]].add(str(row["source_message_id"]))
        stable_batches = {batch for batch, values in members.items() if self.identity in values}
        for source, event, batch in memberships:
            if batch in self.batches:
                members[batch].add((source, event))

        historical_ids = {}
        for batch, values in members.items():
            missing = {value for value in values if isinstance(value, str) and value not in local}
            historical_id = None
            # A live target already has an exact local ID. Only a missing
            # target with stable payload evidence can account for one orphan.
            if self.raw is None and batch in stable_batches and len(missing) == 1:
                historical_id = next(iter(missing))
            for value in values:
                if value == self.identity or self._local_id(value) or value == historical_id:
                    continue
                member = local.get(value) if isinstance(value, str) else value
                self.shared_batches.add(batch)
                if member is not None and member[1]:
                    self.shared_memberships.add((*member, "batch", batch))
            if missing:
                if historical_id is None or batch in self.shared_batches:
                    self.ambiguous_batch_members = True
                else:
                    historical_ids[batch] = historical_id
        if len(set(historical_ids.values())) > 1:
            self.ambiguous_batch_members = True
        self.routes.update(raw_id for raw_id, batch, _ in provenance if historical_ids.get(batch) == str(raw_id))

    def require_pipeline_proof(self, *, erase=False):
        if self.ambiguous_batch_members or (
            erase and (self.shared_routes or self.ambiguous_jobs or self._has_pipeline_payloads(self.shared_batches))
        ):
            raise DependenciesUnproven("pipeline_dependencies_shared")
        if unproven_legacy_pipeline(self.conn, identity=self.identity, dependencies=self):
            raise DependenciesUnproven("pipeline_dependencies_unproven")

    def _has_pipeline_payloads(self, batches, jobs=()):
        if not batches and not jobs:
            return False
        if any(row[0] in batches for table, column, where in _BODY_BATCHES if table in self.tables
               for row in self.conn.execute(f"SELECT DISTINCT {column} FROM main.{table} {where}")):
            return True
        mirrored = {row["id"]: row["batch_id"] for row in self.rows("pipeline_jobs", "id,batch_id")}
        return any(job in jobs or (mirrored[job] in batches if job in mirrored else _job_batch_ids(job, batches))
                   for table in _BODY_JOBS for (job,) in self.rows(table, "DISTINCT job_id"))

    def persist_pipeline_proof(self, *, erase=False):
        self.require_pipeline_proof(erase=erase)
        entries = [(*self.identity, "complete", ""), *self.shared_memberships]
        entries.extend((*self.identity, kind, key) for kind, keys in (("batch", self.batches), ("job", self.jobs))
                       for key in keys)
        if any(kind != "complete" and (not isinstance(key, str) or not _PIPELINE_ID.fullmatch(key))
               for _, _, kind, key in entries):
            raise DependenciesUnproven("pipeline_dependencies_unproven")
        self.conn.executemany(f"INSERT OR IGNORE INTO {_PROOFS} VALUES (?,?,?,?)", entries)

    def retire_pipeline(self, *, erase):
        self._remove("pipeline_routes", "raw_id", self.routes)
        self._remove("pipeline_route_provenance", "raw_id", self.routes)
        self._remove("pipeline_tracks", "id", self.tracks)
        self._remove("pipeline_track_events", "track_id", self.tracks)
        self._remove("pipeline_track_events", "event_id", self.documents)
        self._remove("pipeline_arc_links", "event_id", self.documents)

        if self.batches and "pipeline_batches" in self.tables:
            payload = ",input_json='{}',result_json=NULL" if erase else ""
            self.conn.executemany(
                f"UPDATE pipeline_batches SET status=?{payload} WHERE id=?",
                ((RETIRED_BATCH, key) for key in self.batches),
            )
        self._remove("pipeline_image_holds", "raw_id", [self.raw_id] if self.raw else ())
        if erase:
            self._remove("pipeline_attempts", "job_id", self.jobs)
            self._remove("pipeline_job_failures", "job_id", self.jobs)
            self._remove("pipeline_jobs", "id", self.jobs)
            self._remove("pipeline_pending_materials", "batch_id", self.batches)
            self._remove("pipeline_media", "batch_id", self.batches)
            self._remove("pipeline_media", "source_message_id", [self.raw_id])
            self._remove("pipeline_event_details", "event_id", self.documents)
            self._remove("raw_processing", "raw_id", [self.raw_id])
            still_held = {row[0] for row in self.rows("pipeline_image_holds", "sha256")}
            self._remove("pipeline_image_failures", "sha256", self.images - still_held)
            if self._has_pipeline_payloads(self.batches, self.jobs):
                raise DependenciesUnproven("pipeline_cleanup_incomplete")
        elif "pipeline_pending_materials" in self.tables:
            self.conn.executemany("UPDATE pipeline_pending_materials SET status=? WHERE batch_id=?",
                                  ((RETIRED_BATCH, key) for key in self.batches))
        affected = (("pipeline_batches", "id"), ("pipeline_pending_materials", "batch_id"))
        if any(row[0] in self.batches for table, key in affected if table in self.tables
               for row in self.conn.execute(f"SELECT {key} FROM main.{table} WHERE status!=?", (RETIRED_BATCH,))):
            raise DependenciesUnproven("pipeline_cleanup_incomplete")
        if any(row[0] in self.routes for table in ("pipeline_routes", "pipeline_route_provenance")
               for row in self.rows(table, "raw_id")):
            raise DependenciesUnproven("pipeline_cleanup_incomplete")

    def _erase_evidence(self):
        bindings = {row["id"] for row in self.rows("evidence_bindings", "id,document_id,source_id")
                    if row["document_id"] in self.documents or row["source_id"] in self.sources}
        self._remove("scene_evidence_ids", "binding_id", bindings)
        self._remove("evidence_actions", "binding_id", bindings)
        self._remove("evidence_bindings", "id", bindings)
        self._remove("sources", "id", self.sources)

    def _erase_projected_documents(self, timestamp):
        for table, columns in (
            ("fact_relation_proposals", ("new_fact_id", "candidate_fact_id")),
            ("fact_event_replacement_edges", ("predecessor_id", "successor_id")),
            ("fact_event_sources", ("item_id",)),
            ("fact_event_arc_links", ("event_id",)),
            ("event_replacements", ("predecessor_id", "successor_id")),
            ("event_arc_links", ("event_id",)),
            ("scene_edges", ("source_scene_id", "target_scene_id")),
            ("scene_edge_proposals", ("anchor_scene_id", "candidate_scene_id", "source_scene_id", "target_scene_id")),
            ("scene_relations", ("source_scene_id", "target_scene_id")),
            ("scene_proposals", ("source_scene_id", "target_scene_id")),
            ("narrative_materials", ("document_id", "target_id")),
            ("narrative_proposals", ("narrative_id",)),
        ):
            for column in columns:
                self._remove(table, column, self.documents)
        for table in ("event_arc_links", "fact_event_arc_links"):
            self._remove(table, "arc_key", self.arcs)
        self._remove("fact_events", "item_id", self.documents)
        self._remove("event_projection_pending", "item_id", self.documents)
        self._remove("personal_records", "document_id", self.documents)
        self._remove("revisions", "document_id", self.documents)
        self._remove("historical_work_events", "work_id", self.works)
        self._remove("dream_vectors", "id", self.works)
        self._remove("historical_works", "id", self.works)
        for key in sorted(self.documents | self.works):
            self.conn.execute("UPDATE documents SET lifecycle='deleted',manual_surface=0,updated_at=? WHERE id=?",
                              (timestamp, key))
            self.conn.execute(
                "INSERT INTO deletions(document_id,deleted_at,metadata_json) VALUES (?,?,'{}') "
                "ON CONFLICT(document_id) DO UPDATE SET metadata_json='{}'", (key, timestamp),
            )
        for table, column in (("scene_jobs", "scene_id"), ("index_outbox", "document_id"),
                              ("tagging_outbox", "document_id"), ("import_tag_jobs", "document_id")):
            self._remove(table, column, self.documents)

    def _erase_payloads(self):
        # These receipts and cache entries can hold complete documents, quotes,
        # prompts, model outputs or observations. Match parsed links first.
        json_columns = {
            "write_receipts": ("result_json",),
            "fact_event_settlement_operations": ("result_json",),
            "event_settlement_receipts": ("result_json",),
            "memory_candidates": ("request_json", "result_json"),
            "personal_records": ("payload_json",),
            "injection_debug": ("payload_json",),
            "host_deliveries": ("payload",),
            "narrative_proposals": ("metadata_json",),
            "pipeline_arc_links": ("candidate_json", "decision_json"),
            "narrative_materials": ("metadata_json",),
            "detached_import_records": ("metadata_json",),
        }
        for table, columns in json_columns.items():
            doomed = []
            for row in self.rows(table, "rowid AS record_rowid," + ",".join(columns)):
                if any(self.refers(_json(row[col]), literal=True, pipeline=table == "memory_candidates")
                       for col in columns):
                    doomed.append(row["record_rowid"])
            self._remove(table, "rowid", doomed)
        # chat_resume_contexts stores rendered plain-text continuation snapshots
        # without structured document/raw IDs. Every prior row is already
        # invalidated by source_generation on commit (chat_resume.retained), so
        # clearing the table atomically guarantees no derived or short-raw residue.
        if "chat_resume_contexts" in self.tables:
            self.conn.execute("DELETE FROM main.chat_resume_contexts")
        for row in self.rows("background_state", "name,value_json"):
            name = row["name"]
            value = _json(row["value_json"])
            if name == "gateway_recall_cooldown":
                records = value["records"]
                kept = [entry for entry in records if not self.refers(entry[0])]
                if kept != records:
                    self.conn.execute("UPDATE background_state SET value_json=? WHERE name=?",
                                      (encode({**value, "records": kept}), name))
            elif name == "deployment_settings":
                if self.refers(value.get("identity", {}), literal=True):
                    raise ValueError("source retained by an authored identity")
            elif ((self.raw is not None and name == f"work:image:{self.raw_id}")
                  or (name.startswith("responses-turn:") and self._local_id(value))
                  or (name.startswith("scene-job:") and name.removeprefix("scene-job:") in self.documents)
                  or self.refers(value, literal=True)):
                self._remove("background_state", "name", [name])
        self._remove("fact_event_settlement_operations", "operation_id", self.batches)
        self._remove("event_settlement_receipts", "operation_id", self.batches)

    def check_retained_containers(self):
        # Import packages are shared source archives. A single message cannot
        # silently erase the package and the other canonical originals it owns.
        metadata = _json(self.raw["metadata_json"]) if self.raw else None
        upload = metadata.get("import_upload_id") if isinstance(metadata, dict) else None
        if upload and "file_imports" in self.tables and self.conn.execute(
            "SELECT 1 FROM file_imports WHERE id=?", (upload,),
        ).fetchone():
            raise ValueError("source retained by a shared import")
        for table, column in (("file_import_entries", "entry_json"), ("file_imports", "payload_json"),
                              ("narrative_uploads", "metadata_json"), ("diary_entries", "metadata_json")):
            if any(self.refers(_json(row[0]), literal=True) for row in self.rows(table, column)):
                raise ValueError("source retained by a shared archive")
        for row in self.rows("raw_events", "id,metadata_json,image_transcription_json"):
            if row["id"] != self.raw_id and any(self.refers(_json(row[key]), literal=True)
                                                for key in ("metadata_json", "image_transcription_json")):
                raise ValueError("source retained by another canonical original")
        # A previous exact import snapshot can include the original bytes.
        text = self.raw["text"] if self.raw else ""
        if len(text) >= 16 and self.conn.execute(
            "SELECT 1 FROM import_records WHERE instr(content,?) > 0 LIMIT 1", (text.encode("utf-8"),),
        ).fetchone():
            raise ValueError("source retained by an imported original")

    def erase(self, timestamp):
        self.check_retained_containers()
        self.retire_pipeline(erase=True)
        self._erase_evidence()
        self._erase_projected_documents(timestamp)
        self._erase_payloads()
        if self.raw is not None:
            self.conn.execute("DELETE FROM raw_events WHERE id=? AND source=? AND source_event_id=?",
                              (self.raw_id, *self.identity))
        if "raw_events_fts" in self.tables:
            # Rebuild also clears stale postings from older archives that
            # treated indexing as best effort.
            self.conn.execute("INSERT INTO raw_events_fts(raw_events_fts) VALUES ('rebuild')")

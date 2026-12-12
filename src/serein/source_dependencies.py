"""Find and remove the active SQLite copies of one canonical original.

The caller owns the write transaction. Optional feature tables are never created
by a lifecycle request.
"""

import json

from .core.source_state import source_identity
from .core.store import encode


RETIRED_BATCH = "superseded_source_lifecycle"
RAW_REFERENCE_FIELDS = {
    "raw_id", "raw_ids", "source_message_id", "source_message_ids", "source_ids",
    "recent_source_message_ids", "read_source_ids", "stable_source_message_ids",
    "owned_source_message_ids", "parked_context_source_ids",
}


def _json(value):
    return json.loads(value) if value is not None else None


def _values(value):
    return value if isinstance(value, list) else [value]


class Dependencies:
    def __init__(self, conn, raw, *, identity=None):
        self.conn = conn
        self.raw = raw
        self.raw_id = raw["id"] if raw is not None else None
        self.stable = identity is not None
        self.identity = identity if self.stable else (raw["source"], raw["source_event_id"])
        self.source_key = encode([raw["source"], raw["session_id"], raw["source_event_id"]]) if raw else None
        self.tables = {row[0] for row in conn.execute("SELECT name FROM main.sqlite_master WHERE type='table'")}
        self.sources = set()
        if self.stable:
            rows = conn.execute(
                "SELECT document_id FROM source_lifecycle_documents JOIN source_lifecycle_sources USING(raw_id) "
                "WHERE source=? AND source_event_id=? UNION "
                "SELECT document_id FROM source_restore_documents WHERE source=? AND source_event_id=?",
                self.identity * 2,
            )
        else:
            rows = conn.execute("SELECT document_id FROM source_lifecycle_documents WHERE raw_id=?", (self.raw_id,))
        self.documents = {row[0] for row in rows}
        self.tracks = set()
        self.batches = set()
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

    def refers(self, value, *, pipeline=False, literal=False, routing=True):
        if isinstance(value, dict):
            identity = source_identity("", value)
            if identity == self.identity:
                return True
            local_reference = not self.stable or not all(identity)
            if local_reference and self._local_id(value.get("raw_id")):
                return True
            if local_reference and pipeline and (self._local_id(value.get("id")) or any(
                any(self._local_id(item) for item in _values(value[key]))
                for key in value.keys() & RAW_REFERENCE_FIELDS
            )):
                return True
            return any(self.refers(item, pipeline=pipeline, literal=literal, routing=routing)
                       for item in value.values())
        if isinstance(value, list):
            if len(value) == 3 and (value[0], value[2]) == self.identity:
                return True
            return any(self.refers(item, pipeline=pipeline, literal=literal, routing=routing) for item in value)
        if not isinstance(value, str):
            return False
        if self.raw_id is not None and value in {self.source_key, f"raw:{self.raw_id}"}:
            return True
        identifier = value.split(":", 1)[1] if value.startswith(("event:", "scene:", "narrative:", "source:")) else value
        if (value in self.documents or value in self.works
                or identifier in self.documents or identifier in self.sources):
            return True
        if routing and (value in self.tracks or value in self.batches):
            return True
        # Some existing audit/delivery caches store rendered text without a
        # source reference. A distinctive full quotation can identify a copy.
        if value.startswith(("[", "{")):
            try:
                nested = json.loads(value)
            except ValueError:
                pass
            else:
                return self.refers(nested, pipeline=pipeline, literal=literal, routing=routing)
        return literal and self.raw is not None and len(self.raw["text"]) >= 16 and self.raw["text"] in value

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
            identity = source_identity(row["source_key"], meta)
            if identity == self.identity or ((not self.stable or not all(identity))
                                             and isinstance(meta, dict) and self._local_id(meta.get("raw_id"))):
                self.sources.add(row["id"])
        for row in self.rows("evidence_bindings", "document_id,source_id,metadata_json"):
            if row["source_id"] in self.sources or self.refers(_json(row["metadata_json"])):
                self.documents.add(row["document_id"])
        for row in self.rows("fact_event_sources", "item_id,source_system,message_id"):
            if (row["source_system"], row["message_id"]) == self.identity:
                self.documents.add(row["item_id"])

        revisions = [(row["document_id"], _json(row["metadata_json"]))
                     for row in self.rows("revisions", "document_id,metadata_json")]
        details = [(row["event_id"], _json(row["details_json"]))
                   for row in self.rows("pipeline_event_details")]
        batches = [(row["id"], [_json(row["input_json"]), _json(row["result_json"])])
                   for row in self.rows("pipeline_batches")]
        jobs = [(row["batch_id"], [_json(row["request_json"]), _json(row["output_json"])])
                for row in self.rows("pipeline_jobs")]
        pending = [(row["batch_id"], _json(row["source_ids_json"]))
                   for row in self.rows("pipeline_pending_materials", "batch_id,source_ids_json")]
        tracks = [(row["id"], _json(row["card_json"])) for row in self.rows("pipeline_tracks")]
        routes = {row["raw_id"]: _json(row["route_json"]) for row in self.rows("pipeline_routes")}
        provenance = [(row["raw_id"], row["batch_id"], _json(row["route_json"]))
                      for row in self.rows("pipeline_route_provenance")]
        edges = list(self._document_edges())
        origins = [(row["item_id"], row["origin_id"]) for row in self.rows("fact_events", "item_id,origin_id")]

        for row in self.rows("pipeline_media", "batch_id,source_message_id,sha256"):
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
            before = (len(self.documents), len(self.batches), len(self.tracks), len(self.routes))
            self.documents.update(key for key, meta in revisions if self.refers(meta, routing=False))
            self.documents.update(key for key, detail in details if self.refers(detail, pipeline=True))
            self.documents.update(successor for predecessor, successor in edges if predecessor in self.documents)
            self.batches.update(batch for batch, payload in batches + jobs
                                if self.refers(payload, pipeline=True, literal=True))
            for raw_id, batch, route in provenance:
                if self._local_id(raw_id):
                    self.batches.add(batch)
                if batch in self.batches or self.refers(route, pipeline=True):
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
            after = (len(self.documents), len(self.batches), len(self.tracks), len(self.routes))
            if after == before:
                break

        for row in self.rows("historical_works", "id,metadata_json"):
            if self.refers(_json(row["metadata_json"]), routing=False):
                self.works.add(row["id"])

        for key, metadata in revisions:
            if key in self.documents and isinstance(metadata, dict):
                registry = metadata.get("legacy_registry", metadata)
                if isinstance(registry, dict) and isinstance(registry.get("arc_key"), str):
                    self.arcs.add(registry["arc_key"])

    def retire_pipeline(self, *, erase):
        self._remove("pipeline_routes", "raw_id", self.routes)
        self._remove("pipeline_route_provenance", "raw_id", self.routes)
        self._remove("pipeline_tracks", "id", self.tracks)
        self._remove("pipeline_track_events", "track_id", self.tracks)
        self._remove("pipeline_track_events", "event_id", self.documents)
        self._remove("pipeline_arc_links", "event_id", self.documents)

        if self.batches:
            payload = ",input_json='{}',result_json=NULL" if erase else ""
            self.conn.executemany(
                f"UPDATE pipeline_batches SET status=?{payload} WHERE id=?",
                ((RETIRED_BATCH, key) for key in self.batches),
            )
        self._remove("pipeline_image_holds", "raw_id", [self.raw_id] if self.raw else ())
        if erase:
            jobs = {row["id"] for row in self.rows("pipeline_jobs", "id,batch_id")
                    if row["batch_id"] in self.batches}
            for row in self.rows("pipeline_attempts", "job_id,output_text,error"):
                if (any(row["job_id"].startswith(batch + ":") for batch in self.batches)
                        or self.refers(row["output_text"], literal=True)
                        or self.refers(row["error"], literal=True)):
                    jobs.add(row["job_id"])
            self._remove("pipeline_attempts", "job_id", jobs)
            self._remove("pipeline_job_failures", "job_id", jobs)
            self._remove("pipeline_jobs", "batch_id", self.batches)
            self._remove("pipeline_pending_materials", "batch_id", self.batches)
            self._remove("pipeline_media", "batch_id", self.batches)
            self._remove("pipeline_media", "source_message_id", [self.raw_id])
            self._remove("pipeline_event_details", "event_id", self.documents)
            self._remove("raw_processing", "raw_id", [self.raw_id])
            still_held = {row[0] for row in self.rows("pipeline_image_holds", "sha256")}
            self._remove("pipeline_image_failures", "sha256", self.images - still_held)
        elif "pipeline_pending_materials" in self.tables:
            self.conn.executemany("UPDATE pipeline_pending_materials SET status=? WHERE batch_id=?",
                                  ((RETIRED_BATCH, key) for key in self.batches))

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

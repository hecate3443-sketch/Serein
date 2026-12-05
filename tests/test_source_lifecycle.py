"""Offline acceptance for the V4 source receiver and its active-store boundary."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from io import BytesIO
import hashlib
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch
from zipfile import ZipFile

from fastapi.testclient import TestClient

from serein import source_lifecycle
from serein.api import mcp
from serein.application import Services
from serein.api.http import create_app
from serein.bootstrap import initialize
from serein.compat.events import Events
from serein.compat.germany.observed_entities import ObservedEntityShadowIndex
from serein.compat.raw_archive import raw_archive
from serein.compat.scenes import Scenes
from serein.config import Settings, load_settings
from serein.core.reader import Reader
from serein.core.store import Store, encode
from serein.extensions import pipeline
from serein.recall import entities, passages
from serein.recall.index import Search, refresh_index
from serein.recall.passage_layouts import layout_path, open_layouts
from serein.recall.rendering import render


URL = "/v1/host/source-lifecycle"
AUTH = {"Authorization": "Bearer synthetic-lifecycle-auth"}
CANARY = "synthetic-lifecycle-raw-canary-48aff3"
DERIVED = "synthetic-lifecycle-derived-canary-1bdcdf"
UNAFFECTED = "unrelated verbatim memory 108cef"
FIRST = "v4:synthetic"


class IdleMCP:
    def streamable_http_app(self):
        return None


class SourceLifecycleTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.settings = Settings(self.root / "main.db", self.root / "search.db",
                                 writable=True, source_lifecycle=True)
        self.assertEqual(initialize(self.settings)["schema"], 10)
        self.archive = raw_archive(self.settings)
        self.target = self.ingest("original", CANARY, metadata={"copy": f"{DERIVED} raw metadata"})
        self.replacement = self.ingest("replacement", "The replacement stays available.")
        self.other = self.ingest("independent", UNAFFECTED, source="v4:elsewhere")

    def client(self, enabled=True):
        # This endpoint shares the live app's Bearer dependency. Stub the
        # unrelated MCP transport and run requests through the in-process ASGI client.
        with patch.object(mcp, "create_server", return_value=IdleMCP()):
            app = create_app(replace(self.settings, source_lifecycle=enabled),
                             live=True, token="synthetic-lifecycle-auth")
        client = TestClient(app)
        self.addCleanup(client.close)
        return client

    def ingest(self, key, text, *, source=FIRST, metadata=None):
        result = self.archive.ingest([{"source_event_id": key, "source": source, "text": text,
                                       "role": "user", "session_id": "window", "metadata": metadata or {}}])
        self.assertEqual(result["items"][0]["status"], "inserted")
        return result["items"][0]["id"]

    def command(self, action="hide", **overrides):
        payload = {"version": 1, "operation_id": "synthetic-operation-1", "action": action,
                   "source": FIRST, "source_event_id": "original", "raw_id": self.target}
        if action == "supersede":
            payload.update(replacement_source_event_id="replacement", replacement_raw_id=self.replacement)
        return {**payload, **overrides}

    def post(self, client, action="hide", **overrides):
        return client.post(URL, json=self.command(action, **overrides), headers=AUTH)

    def create_scene(self, key, body, originals):
        with Store(self.settings.database) as store:
            store.create(key, "scene", body, body, metadata={"scene_cues": [body]})
            for source, event, text in originals:
                sid = store.add_source(encode([source, "window", event]), text,
                                       metadata={"source_system": source, "message_id": event})
                store.bind(key, sid, metadata={"snapshot": text})
        refresh_index(self.settings.database, self.settings.index, [key])

    def test_default_off_and_live_auth(self):
        config = self.root / "test.toml"
        config.write_text('[storage]\ndatabase="test.db"\n[runtime]\nwritable=true\n', encoding="utf-8")
        self.assertFalse(load_settings(config).source_lifecycle)
        with config.open("a", encoding="utf-8") as file:
            file.write("source_lifecycle=true\n")
        self.assertTrue(load_settings(config).source_lifecycle)
        self.assertEqual(self.post(self.client(enabled=False)).status_code, 404)
        self.assertEqual(self.client().post(URL, json=self.command()).status_code, 401)
        self.assertFalse(self.settings.database.with_suffix(".db.pipeline-execution.lock").exists())

    def test_strict_shape_and_exact_target(self):
        client = self.client()
        invalid = [
            self.command(reason=CANARY), self.command(version=True), self.command(version=2),
            self.command(raw_id=True), self.command(raw_id=0), self.command(raw_id=1.0),
            self.command(raw_id=2**63), self.command(raw_id="1"), self.command(action=[]),
            self.command(action="restore"), self.command(operation_id="free text"),
            self.command(source="other:synthetic"),
            self.command(replacement_raw_id=self.replacement),
        ]
        missing = self.command("supersede")
        missing.pop("replacement_raw_id")
        invalid.append(missing)
        for body in invalid:
            response = client.post(URL, json=body, headers=AUTH)
            self.assertEqual(response.status_code, 400, response.text)
            self.assertEqual(response.json(), {"detail": "invalid_request"})
        duplicate = '{"raw_id":0,' + encode(self.command())[1:]
        self.assertEqual(client.post(URL, content=duplicate.encode(), headers=AUTH).status_code, 400)
        self.assertEqual(client.post(URL, content=b" " * 4097, headers=AUTH).status_code, 413)
        self.assertEqual(self.post(client, raw_id=self.replacement).status_code, 404)
        self.assertEqual(self.post(client, source_event_id="replacement").status_code, 404)

    def test_supersede_replacement_identity(self):
        client = self.client()
        self.assertEqual(self.post(client, "supersede", replacement_raw_id=1000).status_code, 409)
        self.assertEqual(self.post(client, "supersede", replacement_raw_id=self.other,
                                   replacement_source_event_id="independent").status_code, 409)
        self.assertEqual(self.post(client, "supersede", replacement_raw_id=self.target,
                                   replacement_source_event_id="original").status_code, 409)
        deleted = self.post(client, "privacy_delete", raw_id=self.replacement, source_event_id="replacement",
                            operation_id="synthetic-remove-replacement")
        self.assertEqual(deleted.status_code, 200, deleted.text)
        self.assertEqual(self.post(client, "supersede").status_code, 409)

    def test_concurrent_delivery_and_lost_response(self):
        client = self.client()
        start = Barrier(2)

        def send():
            start.wait(timeout=10)
            return self.post(client)

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = [future.result() for future in [pool.submit(send), pool.submit(send)]]
        self.assertEqual(first.status_code, 200, first.text)
        self.assertEqual(second.status_code, 200, second.text)
        # Neither caller needs to know which request committed.
        recovered = self.post(client)
        self.assertEqual(first.content, second.content)
        self.assertEqual(first.content, recovered.content)
        payload = first.json()
        receipt = payload.pop("receipt_digest")
        self.assertEqual(len(receipt), 64)
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        self.assertEqual(receipt, hashlib.sha256(b"serein-source-lifecycle-v1\x00" + canonical.encode()).hexdigest())
        self.assertEqual(payload, {"action": "hide", "status": "recorded", "operation_id": "synthetic-operation-1",
                                   "target": {"source": FIRST, "source_event_id": "original", "raw_id": self.target},
                                   "replacement": None, "affected_document_ids": [], "tombstone_id": None,
                                   "scope": "active_store"})
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM source_lifecycle_operations").fetchone()[0], 1)
        self.assertEqual(self.post(client, "privacy_delete").status_code, 409)

    def check_logical_invalidation(self, action):
        self.create_scene("scene_original", CANARY, [(FIRST, "original", CANARY)])
        self.create_scene("scene_other", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        pipeline.initialize(self.settings.database)
        self.ingest("reply", "A replacement reply.", source=FIRST)
        self.archive.ingest([{"source_event_id": "test-answer", "source": FIRST, "text": "Answer",
                              "role": "assistant", "session_id": "window"}])
        with Store(self.settings.database) as store:
            store.conn.execute("INSERT INTO pipeline_batches(id,scope,input_json) VALUES (?,?,?)",
                               ("blocked-batch", "window", encode({"messages": [{"id": self.target, "content": CANARY}]})))
        client = self.client()
        response = self.post(client, action)
        self.assertEqual(response.status_code, 200, response.text)
        payload = response.json()
        self.assertEqual(payload["affected_document_ids"], ["scene_original"])
        self.assertIsNone(payload["tombstone_id"])
        expected = "hidden" if action == "hide" else "superseded"
        if action == "supersede":
            self.assertEqual(payload["replacement"], {"source": FIRST, "source_event_id": "replacement",
                                                       "raw_id": self.replacement})
        archive_search = self.archive.search(CANARY)
        self.assertEqual(archive_search["items"][0]["lifecycle"], expected)
        self.assertEqual(archive_search["items"][0]["text"], CANARY)
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT text FROM raw_events WHERE id=?",
                                               (self.target,)).fetchone()[0], CANARY)
            claimed = list(pipeline.pending_session_messages(store.conn, FIRST, "window", ""))
            self.assertNotIn(self.target, {row["id"] for row in claimed})
            self.assertIn(self.replacement, {row["id"] for row in claimed})
            status = store.conn.execute("SELECT status FROM pipeline_batches WHERE id='blocked-batch'").fetchone()
            self.assertEqual(status[0], "superseded_source_lifecycle")
        with Search(self.settings.database, self.settings.index) as search:
            self.assertIsNotNone(search.conn.execute("SELECT id FROM documents WHERE id='scene_original'").fetchone())
            for mode in ("surface", "lookup"):
                self.assertEqual(search.search(CANARY, mode=mode)["items"], [])
            self.assertEqual(search.search(UNAFFECTED)["items"][0]["id"], "scene_other")

    def test_hide_audit_pipeline_and_stale_index(self):
        self.check_logical_invalidation("hide")

    def test_supersede_keeps_replacement_active(self):
        self.check_logical_invalidation("supersede")

    def seed_privacy_copies(self):
        event = Events(self.settings.database).settle("synthetic-settlement", [{
            "type": "event", "title": "Synthetic event", "body": DERIVED, "recallable": True,
            "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "original",
                             "role": "user", "created_at": "2026-10-01T04:00:00Z",
                             "content": CANARY, "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]
        originals = [(FIRST, "original", CANARY), ("v4:elsewhere", "independent", UNAFFECTED)]
        self.create_scene("scene_mixed", CANARY, originals)
        self.create_scene("scene_independent", UNAFFECTED, [originals[1]])
        self.create_scene("scene_neighbor", "A different synthetic scene.", [])
        pipeline.initialize(self.settings.database)
        with Store(self.settings.database) as store:
            conn = store.conn
            store.revise("scene_mixed", expected_revision=1, body_md=DERIVED, title=DERIVED)
            store.create("narrative_mixed", "narrative", DERIVED, DERIVED)
            conn.execute("INSERT INTO narrative_materials VALUES (?,?,?,?,?,?,?)",
                         ("narrative_mixed", 1, "material", "event", event, "linked", encode({"snapshot": CANARY})))
            conn.execute("INSERT INTO scene_relations VALUES (?,?,?,?,?,?,?)",
                         ("relation-mixed", "test", "scene_mixed", "scene_neighbor", "active", 1, encode({"reason": DERIVED})))
            conn.execute("INSERT INTO write_receipts VALUES (?,?,?,?)",
                         ("synthetic-write", "hash", encode({"id": "scene_mixed", "body": DERIVED}), "2026-10-01"))
            conn.execute("INSERT INTO pipeline_batches VALUES (?,?,?,?,?)",
                         ("batch-mixed", "scope-test", encode({"messages": [{"id": self.target, "content": CANARY}]}),
                          "pending", encode({"draft": DERIVED})))
            conn.execute("INSERT INTO pipeline_jobs VALUES (?,?,?,?,?)",
                         ("batch-mixed:curator", "batch-mixed", "event_curator", encode({"prompt": CANARY}), encode({"draft": DERIVED})))
            conn.execute("INSERT INTO pipeline_attempts(job_id,attempt,created_at,output_text,error) VALUES (?,?,?,?,?)",
                         ("batch-mixed:curator", 1, "2026-10-01", DERIVED, CANARY))
            conn.execute("INSERT INTO pipeline_route_provenance VALUES (?,?,?)",
                         (self.target, "batch-mixed", encode({"primary_track_id": "track-mixed", "rationale": CANARY})))
            conn.execute("INSERT INTO pipeline_tracks VALUES (?,?,?)",
                         ("track-mixed", "scope-test", encode({"throughline": DERIVED})))
            conn.execute("INSERT INTO raw_processing VALUES (?,?,?)", (self.target, "batch-mixed", "settled"))
            conn.execute("INSERT INTO pipeline_event_details VALUES (?,?)", (event, encode({"writer": DERIVED})))
            conn.execute("INSERT INTO injection_debug(session_id,round_id,created_at,payload_json) VALUES (?,?,?,?)",
                         ("window", 1, "2026-10-01", encode({"selected_refs": ["scene:scene_mixed"], "summary": DERIVED})))
            conn.execute("INSERT INTO injection_debug(session_id,round_id,created_at,payload_json) VALUES (?,?,?,?)",
                         ("other", 1, "2026-10-01", encode({"query": UNAFFECTED})))
        refresh_index(self.settings.database, self.settings.index, ["scene_mixed", event, "narrative_mixed"])
        with closing(sqlite3.connect(self.settings.index)) as conn, conn:
            passages.ensure_tables(conn)
            entities.ensure_tables(conn)
            conn.execute("INSERT INTO passages VALUES (?,?,?,?,?,?,?,?,?)",
                         ("scene_mixed", 1, "stamp", 0, len(DERIVED), DERIVED, "[1.0]", 1, "test"))
            conn.execute("INSERT INTO vectors VALUES (?,?,?)", ("scene_mixed", "[1.0]", 1))
            conn.execute("INSERT INTO vectors VALUES (?,?,?)", ("scene_independent", "[0.0,1.0]", 2))
            conn.execute("INSERT INTO entity_terms VALUES (?,?,?)", ("private-term", DERIVED, 1))
            conn.execute("INSERT INTO entity_observations VALUES (?,?,?,?,?,?,?)",
                         ("scene_mixed", "private-term", DERIVED, "stamp", "evidence", "[]", "test"))
        with closing(open_layouts(self.settings.database)) as conn, conn:
            conn.execute("INSERT INTO layouts VALUES (?,?,?,?)", ("scene_mixed", "hash", 250, "[]"))
        return event

    def test_privacy_clears_sqlite_fts_and_configured_index_and_exports(self):
        event = self.seed_privacy_copies()
        client = self.client()
        with self.assertLogs("serein.api.source_lifecycle", level="INFO") as logs:
            result = self.post(client, "privacy_delete")
        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual(result.json()["affected_document_ids"], sorted([event, "scene_mixed", "narrative_mixed"]))
        self.assertTrue(result.json()["tombstone_id"].startswith("tombstone_"))
        self.assertEqual(result.content, self.post(client, "privacy_delete").content)
        retry = client.post("/api/ingest-raw", headers=AUTH, json={
            "events": [{"source": FIRST, "source_event_id": "original", "role": "user", "text": CANARY}],
        })
        self.assertEqual(retry.json()["items"][0]["status"], "tombstoned")
        raw = self.archive.search(CANARY)
        self.assertEqual(raw["count"], 0)
        self.assertEqual(self.archive.get_event(self.other)["text"], UNAFFECTED)
        for token in (CANARY, DERIVED, "synthetic-operation-1"):
            self.assertNotIn(token, "\n".join(logs.output))
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNone(store.conn.execute("SELECT * FROM raw_events WHERE id=?", (self.target,)).fetchone())
            self.assertFalse(store.conn.execute("SELECT rowid FROM raw_events_fts WHERE raw_events_fts MATCH ?",
                                                (f'"{CANARY}"',)).fetchall())
            self.assertEqual(store.conn.execute("SELECT count(*) FROM sources WHERE content=?", (UNAFFECTED,)).fetchone()[0], 1)
            self.assertEqual(store.conn.execute("SELECT count(*) FROM pipeline_attempts").fetchone()[0], 0)
            self.assertEqual(store.conn.execute("SELECT count(*) FROM scene_relations").fetchone()[0], 0)
            self.assertEqual(store.conn.execute("SELECT count(*) FROM injection_debug").fetchone()[0], 1)
        for key in (event, "scene_mixed", "narrative_mixed"):
            obj = client.get(f"/v1/memories/{key}?revision=1", headers=AUTH).json()
            self.assertFalse(obj["readable"])
        with Search(self.settings.database, self.settings.index) as search:
            self.assertIsNone(search.conn.execute("SELECT id FROM vectors WHERE id='scene_mixed'").fetchone())
            vector = search.conn.execute("SELECT embedding FROM vectors WHERE id='scene_independent'").fetchone()
            self.assertEqual(vector[0], "[0.0,1.0]")
            self.assertEqual(search.search(UNAFFECTED)["items"][0]["object"]["document"]["body_md"], UNAFFECTED)
        markdown = client.get("/v1/export/markdown", headers=AUTH)
        with ZipFile(BytesIO(markdown.content)) as archive:
            exported = b"".join(archive.read(name) for name in archive.namelist())
        snapshot = client.get("/v1/export/backup", headers=AUTH)
        self.assertEqual(snapshot.status_code, 200, snapshot.text if snapshot.status_code != 200 else "")
        copies = (self.settings.database.read_bytes(), self.settings.index.read_bytes(),
                  layout_path(self.settings.database).read_bytes(), exported, snapshot.content)
        for copy in copies:
            for token in (CANARY, DERIVED):
                self.assertNotIn(token.encode(), copy)
        self.assertIn(UNAFFECTED.encode(), exported)

    def test_hook_and_canonical_check_with_stale_retrieval_rows(self):
        self.create_scene("scene_hook", CANARY, [(FIRST, "original", CANARY)])
        client = self.client()

        def synthetic_recall(_services, query, **options):
            # Replace provider queries with local lexical retrieval. The normal
            # canonical gate and Hook card renderer still process the result.
            with Search(self.settings.database, self.settings.index) as search:
                hits = search.search(query, mode="surface", limit=options["limit"])["items"]
                return {**render(hits, reader=search.reader),
                        "selected_refs": [f"{hit['kind']}:{hit['id']}" for hit in hits]}

        with patch.object(Services, "recall", synthetic_recall):
            before = client.post("/api/hook/recall", json={"query": CANARY}, headers=AUTH).json()
            self.assertEqual(before["recalled_ids"], ["scene:scene_hook"])
            self.assertEqual(self.post(client, "privacy_delete").status_code, 200)
            with closing(sqlite3.connect(self.settings.index)) as conn, conn:
                conn.execute("INSERT INTO documents VALUES (?,?,?)", ("scene_hook", "scene", "old"))
                conn.execute("INSERT INTO terms VALUES (?,?,?)", ("scene_hook", CANARY, CANARY))
            after = client.post("/api/hook/recall", json={"query": CANARY}, headers=AUTH).json()
        self.assertEqual(after["recalled_ids"], [])
        self.assertNotIn(CANARY, after["additional_context"])
        self.assertFalse(client.get("/v1/memories/scene_hook", headers=AUTH).json()["readable"])

    def test_configured_scope_cache_is_purged_and_other_rows_survive(self):
        self.create_scene("scene_scope", CANARY, [(FIRST, "original", CANARY)])
        scope_db = self.root / "scope.sqlite"
        policy = self.root / "scope-policy.json"
        policy.write_text(encode({"entity_database": scope_db.name}), encoding="utf-8")
        self.settings = replace(self.settings, recall={"germany_policy_file": str(policy)})
        scope = ObservedEntityShadowIndex({})
        scope.db_path = str(scope_db)
        scope._init_db()
        with closing(sqlite3.connect(scope_db)) as conn, conn:
            for key, term in (("scene_scope", CANARY), ("scene_other", UNAFFECTED)):
                conn.execute("INSERT INTO observed_entities VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                             ("scene", key, term, term, 1, 1, "test", 1, "[]", "[]", "[]", "2026-10-01"))
                conn.execute("INSERT INTO arc_observed_entities VALUES (?,?,?,?,?,?,?)",
                             ("arc", term, term, 1, 1, encode([{"owner_kind": "scene", "owner_id": key}]), "2026-10-01"))
                conn.execute("INSERT INTO scope_anchors VALUES (?,?,?,?,?,?,?,?)",
                             (term, term, "arc", "observed", 1, 1, 1, "2026-10-01"))
        result = self.post(self.client(), "privacy_delete")
        self.assertEqual(result.status_code, 200, result.text)
        with closing(sqlite3.connect(scope_db)) as conn:
            self.assertEqual(conn.execute("SELECT entity_text FROM scope_anchors").fetchall(), [(UNAFFECTED,)])
        self.assertNotIn(CANARY.encode(), scope_db.read_bytes())

    def test_known_uncleanable_copy_fails_without_partial_delete(self):
        self.create_scene("scene_bound", CANARY, [(FIRST, "original", CANARY)])
        with Store(self.settings.database) as store:
            store.save_import_record("synthetic", "shared-original", CANARY.encode())
        result = self.post(self.client(), "privacy_delete")
        self.assertEqual(result.status_code, 503, result.text)
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM source_lifecycle_operations").fetchone()[0], 0)
        self.assertEqual(self.archive.get_event(self.target)["text"], CANARY)

    def test_write_or_commit_failure_rolls_back_all_stores(self):
        event = self.seed_privacy_copies()
        client = self.client()
        with Store(self.settings.database) as store:
            store.conn.execute("CREATE TRIGGER fail_after_source BEFORE DELETE ON revisions BEGIN "
                               "SELECT RAISE(ABORT, 'synthetic protected revision'); END")
        self.assertEqual(self.post(client, "privacy_delete").status_code, 503)
        with Store(self.settings.database) as store:
            store.conn.execute("DROP TRIGGER fail_after_source")

        class RejectCommit(Store):
            def __init__(self, path):
                super().__init__(path)
                self.conn.set_authorizer(lambda action, arg, *_:
                    sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_TRANSACTION and arg == "COMMIT"
                    else sqlite3.SQLITE_OK)

        with patch.object(source_lifecycle, "Store", RejectCommit):
            failed = self.post(client, "privacy_delete")
        self.assertEqual(failed.json(), {"detail": "cleanup_unavailable"})
        self.assertEqual(failed.status_code, 503)
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM source_lifecycle_operations").fetchone()[0], 0)
            self.assertEqual(store.conn.execute("SELECT count(*) FROM source_lifecycle_sources").fetchone()[0], 0)
            self.assertEqual(store.read(event)["body_md"], DERIVED)
            self.assertEqual(store.conn.execute("SELECT output_json FROM pipeline_jobs").fetchone()[0], encode({"draft": DERIVED}))
        self.assertTrue(self.archive.get_event(self.target))
        with Search(self.settings.database, self.settings.index) as search:
            self.assertIsNotNone(search.conn.execute("SELECT id FROM vectors WHERE id='scene_mixed'").fetchone())
        self.assertEqual(self.post(client, "privacy_delete").status_code, 200)

    def test_v9_upgrade_and_legacy_read_only(self):
        database = self.root / "old.db"
        import serein.core.store as store_module
        here = Path(store_module.__file__).parent
        with closing(sqlite3.connect(database)) as conn:
            for number in range(1, 10):
                filename = "schema.sql" if number == 1 else f"schema_v{number}.sql"
                conn.executescript((here / filename).read_text(encoding="utf-8"))
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 9)
        old = replace(self.settings, database=database, index=None)
        raw = raw_archive(old)
        self.assertEqual(raw.ingest([{"source": FIRST, "source_event_id": "old-1", "role": "user",
                                      "text": UNAFFECTED}])["inserted"], 1)
        with Store(database, read_only=True) as store:
            self.assertEqual(store.conn.execute("PRAGMA user_version").fetchone()[0], 9)
        with Store(database) as store:
            self.assertEqual(store.conn.execute("PRAGMA user_version").fetchone()[0], 10)
            self.assertEqual(store.conn.execute("SELECT text FROM lifecycle_active_raw_events").fetchone()[0], UNAFFECTED)
        with Store(database, read_only=True) as store:
            self.assertEqual(store.conn.execute("PRAGMA user_version").fetchone()[0], 10)

    def test_ordinary_scene_restore_and_event_replacement(self):
        scenes = Scenes(self.settings.database)
        receipt = scenes.write(UNAFFECTED, ["plain cue"], title="synthetic scene")
        key = receipt.split("[scene_id:", 1)[1].split("]", 1)[0]
        for lifecycle in ("archived", "active"):
            current = scenes.read(key)
            scenes.edit(key, current["metadata"]["updated_at"], status=lifecycle,
                        restore_surface=(lifecycle == "active"))
        self.assertEqual(scenes.read(key)["metadata"]["scene_status"], "active")
        event_store = Events(self.settings.database)
        inserted = event_store.write_many([{
            "type": "event", "title": "event", "body": UNAFFECTED, "recallable": True,
            "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent",
                             "role": "user", "created_at": "2026-10-01T04:00:00Z",
                             "content": UNAFFECTED, "binding_method": "archive_pipeline"}],
        }])
        event = inserted["items"][0]["item_id"]
        with Reader(self.settings.database) as reader:
            stamp = reader.read(event)["document"]["updated_at"]
        new = event_store.edit(event, stamp, content="An explicit Event revision.")
        self.assertEqual(new["status"], "superseded")
        event_store.delete(new["event_id"])
        with Reader(self.settings.database) as reader:
            self.assertFalse(reader.read(new["event_id"])["readable"])

    def test_privacy_delete_clears_resume_contexts_derived_and_short_raw(self):
        from serein import chat_resume
        from serein.application import Application
        from serein.deployment import save_settings

        short_secret = "PIN=739104"  # < 16 chars
        short_id = self.ingest("short-secret", short_secret)
        self.create_scene("scene_derived_resume", DERIVED, [(FIRST, "original", CANARY)])
        save_settings(self.settings.database, {
            "features": {"resume": True},
            "resume": {"recent_scenes": True, "recent_originals": True, "pending_originals": False},
        })
        app_obj = Application(self.settings)
        ctx_text, item_count = chat_resume.load_context(app_obj.services, "resume-win")
        self.assertIn(DERIVED, ctx_text)
        self.assertIn(short_secret, ctx_text)
        chat_resume.remember(app_obj.services, "resume-win", {
            "source_count": 1, "source_digest": "digest-1",
            "context": ctx_text, "items": item_count, "source_generation": 0,
        })
        client = self.client()

        class RejectCommit(Store):
            def __init__(self, path):
                super().__init__(path)
                self.conn.set_authorizer(lambda action, arg, *_:
                    sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_TRANSACTION and arg == "COMMIT"
                    else sqlite3.SQLITE_OK)

        with patch.object(source_lifecycle, "Store", RejectCommit):
            failed = self.post(client, "privacy_delete", operation_id="op-resume-fail")
        self.assertEqual(failed.status_code, 503)
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM chat_resume_contexts").fetchone()[0], 1)
            self.assertEqual(store.conn.execute("SELECT count(*) FROM source_lifecycle_sources").fetchone()[0], 0)

        deleted_long = self.post(client, "privacy_delete", operation_id="op-resume-long")
        self.assertEqual(deleted_long.status_code, 200, deleted_long.text)
        # Seed a fresh resume context with only the short raw message before deleting it too.
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM chat_resume_contexts").fetchone()[0], 0)
            gen = store.conn.execute("SELECT COALESCE(max(rowid),0) FROM source_lifecycle_operations").fetchone()[0]
        ctx_short, count_short = chat_resume.load_context(app_obj.services, "resume-win-2")
        self.assertIn(short_secret, ctx_short)
        chat_resume.remember(app_obj.services, "resume-win-2", {
            "source_count": 1, "source_digest": "digest-2",
            "context": ctx_short, "items": count_short, "source_generation": gen,
        })
        deleted_short = self.post(client, "privacy_delete", source_event_id="short-secret",
                                  raw_id=short_id, operation_id="op-resume-short")
        self.assertEqual(deleted_short.status_code, 200, deleted_short.text)
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM chat_resume_contexts").fetchone()[0], 0)
        snapshot = client.get("/v1/export/backup", headers=AUTH)
        self.assertEqual(snapshot.status_code, 200)
        for blob in (self.settings.database.read_bytes(), snapshot.content):
            for secret in (CANARY, DERIVED, short_secret):
                self.assertNotIn(secret.encode(), blob)

    def test_v9_upgrade_installs_tombstone_trigger_and_blocks_legacy_import(self):
        import shutil
        import serein.core.store as store_module
        from serein.legacy_migration import originals as legacy_originals

        # Fresh v10 DB must have the DB-level tombstone trigger installed.
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNotNone(store.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='raw_block_tombstone'"
            ).fetchone())

        here = Path(store_module.__file__).parent
        # Verify mid-migration failure rolls back cleanly to v9.
        fail_db = self.root / "v9-fail.db"
        with closing(sqlite3.connect(fail_db)) as conn:
            for number in range(1, 10):
                filename = "schema.sql" if number == 1 else f"schema_v{number}.sql"
                conn.executescript((here / filename).read_text(encoding="utf-8"))
            conn.execute("CREATE TABLE source_lifecycle_operations(x INT)")
        with self.assertRaises(sqlite3.OperationalError):
            Store(fail_db)
        with closing(sqlite3.connect(fail_db)) as conn:
            self.assertEqual(conn.execute("PRAGMA user_version").fetchone()[0], 9)
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM sqlite_master WHERE name='source_lifecycle_sources'"
            ).fetchone())

        # Real v9 DB with pre-existing raw_events upgraded directly to v10.
        v9_db = self.root / "v9-real.db"
        with closing(sqlite3.connect(v9_db)) as conn:
            for number in range(1, 10):
                filename = "schema.sql" if number == 1 else f"schema_v{number}.sql"
                conn.executescript((here / filename).read_text(encoding="utf-8"))
        v9_settings = replace(self.settings, database=v9_db, index=None)
        v9_raw = raw_archive(v9_settings)
        old_id = v9_raw.ingest([{"source": FIRST, "source_event_id": "v9-secret",
                                 "role": "user", "text": CANARY}])["items"][0]["id"]
        legacy_source = self.root / "legacy-raw.sqlite"
        shutil.copy2(v9_db, legacy_source)
        # Add a second valid message to the legacy backup alongside the tombstoned one.
        legacy_archive = raw_archive(replace(v9_settings, database=legacy_source))
        legacy_archive.ingest([{"source": FIRST, "source_event_id": "v9-valid",
                                "role": "user", "text": UNAFFECTED}])

        with Store(v9_db) as store:
            self.assertEqual(store.conn.execute("PRAGMA user_version").fetchone()[0], 10)
            self.assertIsNotNone(store.conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='trigger' AND name='raw_block_tombstone'"
            ).fetchone())

        rec, _ = source_lifecycle.record(v9_settings, {
            "version": 1, "operation_id": "op-v9-del", "action": "privacy_delete",
            "source": FIRST, "source_event_id": "v9-secret", "raw_id": old_id,
        })
        self.assertEqual(json.loads(rec)["status"], "recorded")

        # Direct SQL INSERT bypassing application checks must be blocked by trigger.
        with Store(v9_db) as store:
            with self.assertRaises(sqlite3.IntegrityError) as ctx:
                store.conn.execute(
                    "INSERT INTO raw_events(source,source_event_id,event_hash,role,text,created_at,ingested_at) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (FIRST, "v9-secret", "direct-hash", "user", CANARY, "2026-10-01", "2026-10-01"),
                )
            self.assertIn("source_tombstoned", str(ctx.exception))

        # Legacy migration batch with both tombstoned and valid rows skips tombstoned and imports valid.
        sha = hashlib.sha256()
        count = 0
        for row in legacy_originals.read_rows(legacy_source):
            sha.update(encode(row).encode("utf-8"))
            count += 1
        imported = legacy_originals.import_originals(v9_db, {
            "path": str(legacy_source), "fingerprint": sha.hexdigest(), "summary": {"messages": count},
        })
        self.assertEqual(imported["inserted"], 1)
        self.assertEqual([h["reason"] for h in imported["held"]], ["source_tombstoned"])
        with Store(v9_db, read_only=True) as store:
            rows = store.conn.execute("SELECT source_event_id FROM raw_events").fetchall()
            self.assertEqual([r[0] for r in rows], ["v9-valid"])

    def _check_no_crashes_after_logical_action(self, action):
        from serein.compat.background import SceneReader

        self.create_scene("scene_aff", CANARY, [(FIRST, "original", CANARY)])
        self.create_scene("scene_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        with Store(self.settings.database) as store:
            store.create("narr_aff", "narrative", "Affected Narr", "# Affected Narr\n\n" + DERIVED,
                         metadata={"legacy_registry": {"arc_key": "arc:aff", "narrative_id": "narr_aff"}})
            store.conn.execute("INSERT INTO narrative_materials VALUES (?,?,?,?,?,?,?)",
                               ("narr_aff", 1, "m", "scene", "scene_aff", "linked", "{}"))
        refresh_index(self.settings.database, self.settings.index, ["scene_aff", "scene_ok", "narr_aff"])
        client = self.client()
        self.assertEqual(self.post(client, action, operation_id=f"op-crash-{action}").status_code, 200)

        with Search(self.settings.database, self.settings.index) as search:
            hits = search.search(UNAFFECTED)["items"]
            self.assertEqual([h["id"] for h in hits], ["scene_ok"])
            rendered = render(hits, reader=search.reader)
            self.assertEqual([c["id"] for c in rendered["cards"]], ["scene:scene_ok"])

        proj = client.post("/api/serein/memory-projection", json={}, headers=AUTH)
        self.assertEqual(proj.status_code, 200, proj.text)
        self.assertEqual([s["source_id"] for s in proj.json()["scenes"]], ["scene_ok"])

        for include_archive in ("false", "true"):
            light = client.get(f"/api/buckets/light?include_archive={include_archive}", headers=AUTH)
            self.assertEqual(light.status_code, 200, light.text)
            self.assertEqual([b["id"] for b in light.json()["buckets"]], ["scene_ok"])

        for include_archive in (False, True):
            coro = SceneReader(self.settings.database).list_all(include_archive=include_archive)
            try:
                coro.send(None)
            except StopIteration as done:
                listed = done.value
            self.assertEqual([s["id"] for s in listed], ["scene_ok"])

    def test_hide_and_supersede_do_not_crash_render_scenes_or_background(self):
        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self._check_no_crashes_after_logical_action(action)

    def _check_typed_surface_after_logical_action(self, action):
        import sys
        import types
        from types import SimpleNamespace
        from serein.recall.policy import RecallPolicy
        from serein.recall.query import Query

        # Use real jieba when installed; otherwise minimal in-memory stub only for module import.
        patched_modules = {}
        if "jieba" not in sys.modules:
            try:
                import jieba  # noqa: F401
            except ImportError:
                stub = types.ModuleType("jieba")
                stub.cut = lambda s, **kw: str(s).split()
                stub.lcut = lambda s, **kw: str(s).split()
                stub.lcut_for_search = lambda s, **kw: str(s).split()
                stub.setLogLevel = lambda *a, **kw: None
                patched_modules["jieba"] = stub
                patched_modules["jieba.posseg"] = types.ModuleType("jieba.posseg")

        with patch.dict(sys.modules, patched_modules):
            from serein.recall import typed_surface
            from serein.recall.surface_gate import SurfaceGate

            # scene_aff binds both target raw and independent raw; event_covered binds only independent raw.
            # While scene_aff is active, it covers event_covered. Once scene_aff is hidden/superseded,
            # event_covered must recover and backfill the limit=1 slot.
            self.create_scene("scene_aff", "Hidden Scene Body " + DERIVED,
                              [(FIRST, "original", CANARY), ("v4:elsewhere", "independent", UNAFFECTED)])
            event_covered = Events(self.settings.database).settle("settle-covered", [{
                "type": "event", "title": "Covered Active Event", "body": UNAFFECTED, "recallable": True,
                "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent",
                                 "role": "user", "created_at": "2026-10-01T04:00:00Z",
                                 "content": UNAFFECTED, "binding_method": "archive_pipeline"}],
            }])["items"][0]["item_id"]
            with Store(self.settings.database) as store:
                store.create("narr_aff", "narrative", "Affected Arc", "# Affected Arc\n\nBody",
                             metadata={"legacy_registry": {"arc_key": "arc:aff", "narrative_id": "narr_aff"}})
                store.conn.execute("INSERT INTO narrative_materials VALUES (?,?,?,?,?,?,?)",
                                   ("narr_aff", 1, "m", "scene", "scene_aff", "linked", "{}"))
            refresh_index(self.settings.database, self.settings.index, ["scene_aff", event_covered, "narr_aff"])

            profile = {"model": "synthetic-embed", "provider_host": "localhost",
                       "document_instruction": "", "query_instruction": "", "max_chars": 4000}
            with closing(sqlite3.connect(self.settings.index)) as conn, conn:
                conn.execute("INSERT OR REPLACE INTO settings VALUES ('embedding_profile', ?)", (encode(profile),))
                conn.execute("INSERT OR REPLACE INTO settings VALUES ('embedding_dimension', '2')")
                conn.execute("INSERT OR REPLACE INTO vectors VALUES ('scene_aff', '[1.0,0.0]', 2)")
                conn.execute("INSERT OR REPLACE INTO vectors VALUES (?, '[0.95,0.3122]', 2)", (event_covered,))

            seen_reranker_inputs = []

            def fake_reranker(query_text, documents):
                seen_reranker_inputs.append([dict(doc) for doc in documents])
                return {doc["ref"]: 0.99 if doc["ref"] == "scene:scene_aff" else 0.91 for doc in documents}

            engine = SimpleNamespace(settings=self.settings, policy=RecallPolicy(direct_threshold=0.5, max_cards=1),
                                     reranker=fake_reranker)
            gate = SurfaceGate()
            decision = {"route": "recall", "action": "recall", "score": 0.9, "margin": 0.3,
                        "scores": [{"name": "recall", "action": "recall", "score": 0.9}]}
            embedding = {"profile": profile, "query": "synthetic query", "embedding": [1.0, 0.0]}
            query = Query("synthetic query", None, "direct", "surface", (), (), True)

            # Before hide/supersede: scene_aff wins and covers event_covered.
            before = typed_surface.run(engine, query, {"query": query.text}, gate, decision, embedding,
                                       cutoff=-1.0, limit=1, use_passages=False, with_evidence=False,
                                       body_char_limit=1200, delivered_menu_keys=(), recall_ablation="normal")
            self.assertEqual(before["selected_refs"], ["scene:scene_aff"])
            self.assertEqual(before["candidate_retrieval"]["snapshot_suppressed"].get("covered_by_scene"), 1)

            # Apply hide or supersede.
            client = self.client()
            self.assertEqual(self.post(client, action, operation_id=f"op-ts-{action}").status_code, 200)

            seen_reranker_inputs.clear()
            with Search(self.settings.database, self.settings.index) as search:
                snap = typed_surface.Snapshot(search, query, engine.policy, embedding, -1.0, False, self.settings)
                members = typed_surface.scope_members(search.reader)
            self.assertNotIn("scene_aff", snap.objects)
            self.assertNotIn("scene_aff", snap.catalog)
            self.assertIn(event_covered, snap.objects)
            self.assertEqual(members, {})

            after = typed_surface.run(engine, query, {"query": query.text}, gate, decision, embedding,
                                      cutoff=-1.0, limit=1, use_passages=False, with_evidence=False,
                                      body_char_limit=1200, delivered_menu_keys=(), recall_ablation="normal")
            # External reranker must NEVER receive hidden/superseded body or title.
            self.assertTrue(seen_reranker_inputs)
            sent_refs = [doc["ref"] for batch in seen_reranker_inputs for doc in batch]
            sent_blob = json.dumps(seen_reranker_inputs, ensure_ascii=False)
            self.assertNotIn("scene:scene_aff", sent_refs)
            self.assertNotIn(DERIVED, sent_blob)
            self.assertNotIn("Hidden Scene Body", sent_blob)
            # Debug outputs must never mention scene_aff; active event_covered recovers and backfills quota=1.
            self.assertNotIn("scene:scene_aff", after["pre_cooldown_selected_refs"])
            self.assertNotIn("scene:scene_aff", [c["ref"] for c in after["candidate_scores"]])
            self.assertNotIn("scene:scene_aff", [c["ref"] for c in after["candidates"]])
            self.assertEqual(after["selected_refs"], [f"event:{event_covered}"])

    def test_typed_surface_excludes_hidden_and_superseded_before_reranker_and_quota(self):
        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self._check_typed_surface_after_logical_action(action)

    def _check_resume_and_compat_reads_after_logical_action(self, action):
        from serein.compat.narratives import narrative_transaction
        from serein.compat.window_shadows import WindowShadows, continuity_shadow, latest_shadow
        from serein.deployment import save_settings

        ev_aff = Events(self.settings.database).settle(f"settle-aff-{action}", [{
            "type": "event", "title": "Affected Event", "body": DERIVED, "recallable": True,
            "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "original",
                             "role": "user", "created_at": "2026-10-01T04:00:00Z",
                             "content": CANARY, "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]
        ev_ok = Events(self.settings.database).settle(f"settle-ok-{action}", [{
            "type": "event", "title": "Active Event", "body": UNAFFECTED, "recallable": True,
            "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent",
                             "role": "user", "created_at": "2026-10-01T05:00:00Z",
                             "content": UNAFFECTED, "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]
        self.create_scene("scene_aff", DERIVED, [(FIRST, "original", CANARY)])
        self.create_scene("scene_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        with Store(self.settings.database) as store:
            store.create("narr_aff", "narrative", "Affected Roll", "# Affected Roll\n\n## 第一人称叙事\n\n" + DERIVED,
                         metadata={"legacy_registry": {"narrative_id": "narr_aff", "title": "Affected Roll",
                                                       "arc_key": "arc:aff", "revision": 1, "lifecycle": "active"}})
            store.conn.execute("INSERT INTO narrative_materials VALUES (?,?,?,?,?,?,?)",
                               ("narr_aff", 1, "m", "event", ev_aff, "linked", "{}"))
            store.create("narr_ok", "narrative", "Active Roll", "# Active Roll\n\n## 第一人称叙事\n\n" + UNAFFECTED,
                         metadata={"legacy_registry": {"narrative_id": "narr_ok", "title": "Active Roll",
                                                       "arc_key": "arc:ok", "revision": 1, "lifecycle": "active"}})
        shadows = WindowShadows(self.settings.database)
        shadows.write("w_ok", "Older Shadow", user_view="kept user view", self_view="kept self view",
                      recent_events=UNAFFECTED, scene_ids=["scene_ok"])
        shadows.write("w_aff", "Affected Shadow", user_view=DERIVED, recent_events=DERIVED,
                      scene_ids=["scene_aff"])
        save_settings(self.settings.database, {
            "features": {"window_shadows": True, "resume": True},
            "resume": {"latest_shadow": True, "recent_events": True, "recent_scenes": True,
                       "recent_originals": True, "pending_originals": True},
        })

        client = self.client()
        resp = self.post(client, action, operation_id=f"op-compat-{action}")
        self.assertEqual(resp.status_code, 200, resp.text)
        self.assertIn("shadow:w_aff", resp.json()["affected_document_ids"])

        # 1. window_shadows helpers & /api/window-shadows
        with Store(self.settings.database, read_only=True) as store:
            latest = latest_shadow(store)
            self.assertEqual(latest["id"], "shadow:w_ok")
            body_text, _ = continuity_shadow(store, latest)
            self.assertNotIn(DERIVED, body_text)
        self.assertEqual(shadows.read("w_aff")["status"], "not_found")
        self.assertEqual(shadows.read()["window_id"], "w_ok")
        ws_list = client.get("/api/window-shadows", headers=AUTH)
        self.assertEqual(ws_list.status_code, 200)
        self.assertEqual([w["window_id"] for w in ws_list.json()["windows"]], ["w_ok"])
        self.assertEqual(client.get("/api/window-shadows?window_id=w_aff", headers=AUTH).status_code, 404)

        # 2. /v1/extensions/resume
        resume = client.post("/v1/extensions/resume", json={"window_id": "new-win"}, headers=AUTH)
        self.assertEqual(resume.status_code, 200, resume.text)
        resume_blob = resume.text
        self.assertNotIn(CANARY, resume_blob)
        self.assertNotIn(DERIVED, resume_blob)
        self.assertNotIn("shadow:w_aff", resume_blob)

        # 3. /v1/settings/resume-candidates (both purpose=resume and purpose=link)
        for purpose in ("resume", "link"):
            for kind in ("scene", "event"):
                cand = client.get(f"/v1/settings/resume-candidates?purpose={purpose}&kind={kind}", headers=AUTH)
                self.assertEqual(cand.status_code, 200, cand.text)
                ids = [item["id"] for item in cand.json()["items"]]
                self.assertNotIn("scene_aff", ids)
                self.assertNotIn(ev_aff, ids)
                self.assertNotIn(DERIVED, cand.text)

        # 4. Narratives._registry & /api/narrative-rolls
        with narrative_transaction(self.settings.database) as rolls:
            self.assertEqual([r["narrative_id"] for r in rolls._registry()["rolls"]], ["narr_ok"])
        rolls_resp = client.get("/api/narrative-rolls", headers=AUTH)
        self.assertEqual(rolls_resp.status_code, 200, rolls_resp.text)
        self.assertNotIn("narr_aff", rolls_resp.text)
        self.assertNotIn(DERIVED, rolls_resp.text)

        # 5. /api/fact-events, read-many, find-by-source-keys
        for status in ("active", "all"):
            fe_list = client.get(f"/api/fact-events?status={status}", headers=AUTH)
            self.assertEqual(fe_list.status_code, 200)
            self.assertEqual([i["item_id"] for i in fe_list.json()["items"]], [ev_ok])
        fe_many = client.post("/api/fact-events/read-many",
                              json={"item_ids": [ev_aff, ev_ok], "resolve_active_successors": True}, headers=AUTH)
        self.assertEqual(fe_many.status_code, 200)
        self.assertEqual([i["item_id"] for i in fe_many.json()["items"]], [ev_ok])
        self.assertIn(ev_aff, fe_many.json()["missing_item_ids"])
        fe_keys = client.post("/api/fact-events/find-by-source-keys", json={
            "source_keys": [{"source_system": FIRST, "session_id": "window", "message_id": "original"}],
        }, headers=AUTH)
        self.assertEqual(fe_keys.status_code, 200)
        self.assertEqual(fe_keys.json()["items"], [])

    def test_hide_and_supersede_excluded_from_resume_shadows_settings_narratives_and_events(self):
        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self._check_resume_and_compat_reads_after_logical_action(action)

    def test_privacy_delete_no_side_effects_on_reject_and_restores_wal_and_monitors(self):
        from serein.recall import lifecycle as recall_lifecycle
        self.addCleanup(recall_lifecycle.close_monitors, self.settings.database)

        self.create_scene("scene_wal", DERIVED, [(FIRST, "original", CANARY)])
        with closing(sqlite3.connect(self.settings.database)) as conn:
            self.assertEqual(conn.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower(), "wal")

        def journal_mode():
            with closing(sqlite3.connect(self.settings.database)) as conn:
                return conn.execute("PRAGMA journal_mode").fetchone()[0].lower()

        def monitor_entries():
            db = self.settings.database.resolve()
            return [k for k in recall_lifecycle._states if k[0] == db]

        recall_lifecycle.reconcile_deleted(self.settings)
        self.assertTrue(monitor_entries())
        client = self.client()

        # 1. 404 target_not_found must not switch WAL or close monitors.
        self.assertEqual(self.post(client, "privacy_delete", raw_id=999999, operation_id="op-wal-404").status_code, 404)
        self.assertEqual(journal_mode(), "wal")
        self.assertTrue(monitor_entries())

        # 2. 409 operation_conflict must not switch WAL or close monitors.
        self.assertEqual(self.post(client, "hide", operation_id="op-wal-conflict").status_code, 200)
        self.assertEqual(self.post(client, "privacy_delete", operation_id="op-wal-conflict").status_code, 409)
        self.assertEqual(journal_mode(), "wal")
        self.assertTrue(monitor_entries())

        # 3. 503 protected settings.source must not switch WAL or close monitors.
        protected = replace(self.settings, source={"system": FIRST, "database": "other", "session_ids": ["window"]})
        with self.assertRaises(source_lifecycle.LifecycleError) as ctx:
            source_lifecycle.record(protected, self.command("privacy_delete", operation_id="op-wal-503-src"))
        self.assertEqual(ctx.exception.status, 503)
        self.assertEqual(journal_mode(), "wal")
        self.assertTrue(monitor_entries())

        # 4. 503 retained container must not switch WAL or close monitors.
        with Store(self.settings.database) as store:
            store.save_import_record("synthetic", "retained-wal", CANARY.encode())
        self.assertEqual(self.post(client, "privacy_delete", operation_id="op-wal-503-imp").status_code, 503)
        self.assertEqual(journal_mode(), "wal")
        self.assertTrue(monitor_entries())
        with Store(self.settings.database) as store:
            store.conn.execute("PRAGMA secure_delete=ON")
            store.conn.execute("DELETE FROM import_records WHERE origin='synthetic' AND path='retained-wal'")

        # 5. Mid-transaction failure after switching to DELETE must roll back AND restore WAL + monitor usability.
        class RejectCommit(Store):
            def __init__(self, path):
                super().__init__(path)
                self.conn.set_authorizer(lambda action, arg, *_:
                    sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_TRANSACTION and arg == "COMMIT"
                    else sqlite3.SQLITE_OK)

        with patch.object(source_lifecycle, "Store", RejectCommit):
            self.assertEqual(self.post(client, "privacy_delete", operation_id="op-wal-fail").status_code, 503)
        self.assertEqual(journal_mode(), "wal")
        self.assertIsNotNone(recall_lifecycle.reconcile_deleted(self.settings))
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNotNone(store.conn.execute("SELECT 1 FROM raw_events WHERE id=?", (self.target,)).fetchone())

        # 6. Successful privacy_delete from WAL removes bytes, restores WAL, and keeps reconcile_deleted working.
        ok = self.post(client, "privacy_delete", operation_id="op-wal-ok")
        self.assertEqual(ok.status_code, 200, ok.text)
        self.assertEqual(journal_mode(), "wal")
        self.assertIsNotNone(recall_lifecycle.reconcile_deleted(self.settings))
        snapshot = client.get("/v1/export/backup", headers=AUTH)
        self.assertEqual(snapshot.status_code, 200)
        for blob in (self.settings.database.read_bytes(), snapshot.content):
            for secret in (CANARY, DERIVED):
                self.assertNotIn(secret.encode(), blob)

    def test_operation_id_scoped_per_source(self):
        client = self.client()
        first = self.post(client, "hide", operation_id="shared-op-id")
        self.assertEqual(first.status_code, 200, first.text)
        second = self.post(client, "hide", source="v4:elsewhere", source_event_id="independent",
                           raw_id=self.other, operation_id="shared-op-id")
        self.assertEqual(second.status_code, 200, second.text)
        self.assertNotEqual(first.content, second.content)
        self.assertEqual(first.json()["target"]["source"], FIRST)
        self.assertEqual(second.json()["target"]["source"], "v4:elsewhere")
        # Replay each source independently returns byte-identical receipts.
        self.assertEqual(self.post(client, "hide", operation_id="shared-op-id").content, first.content)
        self.assertEqual(self.post(client, "hide", source="v4:elsewhere", source_event_id="independent",
                                   raw_id=self.other, operation_id="shared-op-id").content, second.content)
        # Same source + same operation_id + different payload still returns 409.
        self.assertEqual(self.post(client, "privacy_delete", operation_id="shared-op-id").status_code, 409)

    def _check_dreams_mcp_arcs_and_proposals_after_logical_action(self, action):
        from datetime import datetime, timedelta, timezone
        from serein import chat_features
        from serein.compat.dreams import Dreams
        from serein.compat.events import project_events
        from serein.compat.germany.dream_engine import DreamRecord
        from serein.compat.window_shadows import WindowShadows
        from serein.compat.work_reads import read_works
        from serein.deployment import read_settings, save_settings
        from serein.extensions.optional import tools_for

        secret_dream = "synthetic-hidden-dream-body-" + action
        secret_shadow = "synthetic-hidden-shadow-body-" + action
        active_dream = "synthetic-active-dream-body-" + action
        active_shadow = "synthetic-active-shadow-body-" + action

        self.ingest("independent-2", "second unrelated message", source="v4:elsewhere")
        ev_store = Events(self.settings.database)
        ev_aff = ev_store.settle(f"settle-gap-aff-{action}", [{
            "type": "event", "title": "Affected Gap Event", "body": DERIVED, "recallable": True,
            "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "original",
                             "role": "user", "created_at": "2026-10-01T04:00:00Z",
                             "content": CANARY, "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]
        ev_ok_1 = ev_store.settle(f"settle-gap-ok1-{action}", [{
            "type": "event", "title": "Active Gap Event 1", "body": UNAFFECTED, "recallable": True,
            "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent",
                             "role": "user", "created_at": "2026-10-01T05:00:00Z",
                             "content": UNAFFECTED, "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]
        ev_ok_2 = ev_store.settle(f"settle-gap-ok2-{action}", [{
            "type": "event", "title": "Active Gap Event 2", "body": "second active event body", "recallable": True,
            "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent-2",
                             "role": "user", "created_at": "2026-10-01T06:00:00Z",
                             "content": "second unrelated message", "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]

        self.create_scene("scene_gap_aff", DERIVED, [(FIRST, "original", CANARY)])
        self.create_scene("scene_gap_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])

        now_utc = datetime(2026, 10, 2, 10, 0, 0, tzinfo=timezone.utc)
        older_ts = (now_utc - timedelta(hours=3)).isoformat(timespec="seconds")
        newer_ts = (now_utc - timedelta(hours=1)).isoformat(timespec="seconds")

        with Store(self.settings.database) as store:
            store.create("narr_gap_ok", "narrative", "Active Arc Roll", "# Active Arc Roll\n\n## 第一人称叙事\n\n" + UNAFFECTED,
                         metadata={"legacy_registry": {"narrative_id": "narr_gap_ok", "title": "Active Arc Roll",
                                                       "arc_key": "arc:gap-ok", "revision": 1, "lifecycle": "active"}})
            store.conn.execute("INSERT INTO fact_event_arc_links VALUES (?,?,?,?)", ("arc:gap-ok", ev_aff, "fp-aff", newer_ts))
            store.conn.execute("INSERT INTO fact_event_arc_links VALUES (?,?,?,?)", ("arc:gap-ok", ev_ok_1, "fp-ok1", older_ts))
            project_events(store.conn)

            # Inactive proposals have newer created_at than active proposal so limit=1 verifies pre-limit filtering.
            store.conn.execute(
                "INSERT INTO fact_relation_proposals(proposal_id,new_fact_id,candidate_fact_id,relation,confidence,reason,status,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                ("prop-aff-new", ev_aff, ev_ok_1, "update", 0.9, "aff new", "pending", newer_ts, newer_ts),
            )
            store.conn.execute(
                "INSERT INTO fact_relation_proposals(proposal_id,new_fact_id,candidate_fact_id,relation,confidence,reason,status,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                ("prop-aff-cand", ev_ok_1, ev_aff, "update", 0.9, "aff cand", "pending", newer_ts, newer_ts),
            )
            store.conn.execute(
                "INSERT INTO fact_relation_proposals(proposal_id,new_fact_id,candidate_fact_id,relation,confidence,reason,status,created_at,updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?)",
                ("prop-active", ev_ok_1, ev_ok_2, "update", 0.85, "active pair", "pending", older_ts, older_ts),
            )

            dream_ok_meta = {"dream_id": "dream_gap_ok", "generated_at": older_ts, "local_date": older_ts[:10],
                             "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_gap_ok"]}
            dream_aff_meta = {"dream_id": "dream_gap_aff", "generated_at": newer_ts, "local_date": newer_ts[:10],
                              "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_gap_aff"]}
            Dreams.save_record(store, dream_ok_meta, active_dream)
            Dreams.log_event(store, "generated", {"dream_id": "dream_gap_ok", "generated_at": older_ts,
                                                  "local_date": older_ts[:10], "ai_name": "Serein"})
            Dreams.save_record(store, dream_aff_meta, secret_dream)
            Dreams.log_event(store, "generated", {"dream_id": "dream_gap_aff", "generated_at": newer_ts,
                                                  "local_date": newer_ts[:10], "ai_name": "Serein"})

        shadows = WindowShadows(self.settings.database)
        shadows.write("w_gap_ok", "Active Shadow", user_view="active user view", self_view="active self view",
                      recent_events=active_shadow, scene_ids=["scene_gap_ok"])
        shadows.write("w_gap_aff", "Affected Shadow", user_view=secret_shadow, recent_events=secret_shadow,
                      scene_ids=["scene_gap_aff"])
        # Ensure w_gap_aff is strictly newer than w_gap_ok so position=1 tests filtering before LIMIT/OFFSET.
        with Store(self.settings.database) as store:
            store.conn.execute("UPDATE historical_works SET metadata_json=json_set(metadata_json,'$.created_at',?) WHERE id='shadow:w_gap_ok'", (older_ts,))
            store.conn.execute("UPDATE historical_works SET metadata_json=json_set(metadata_json,'$.created_at',?) WHERE id='shadow:w_gap_aff'", (newer_ts,))

        save_settings(self.settings.database, {
            "features": {"window_shadows": True, "dream_read": True, "dream_morning": True},
        })

        client = self.client()
        resp = self.post(client, action, operation_id=f"op-gap-{action}")
        self.assertEqual(resp.status_code, 200, resp.text)
        affected = resp.json()["affected_document_ids"]
        self.assertIn("dream_gap_aff", affected)
        self.assertIn("shadow:w_gap_aff", affected)
        self.assertIn(ev_aff, affected)

        # 1. GET /api/dreams & /api/dreams/{dream_id}: limit=1 returns active dream, excludes inactive event rows.
        dreams_list = client.get("/api/dreams?limit=1", headers=AUTH)
        self.assertEqual(dreams_list.status_code, 200, dreams_list.text)
        self.assertEqual([r["dream_id"] for r in dreams_list.json()["records"]], ["dream_gap_ok"])
        self.assertNotIn("dream_gap_aff", dreams_list.text)
        self.assertEqual(client.get("/api/dreams/dream_gap_aff", headers=AUTH).status_code, 404)
        dream_detail = client.get("/api/dreams/dream_gap_ok", headers=AUTH)
        self.assertEqual(dream_detail.status_code, 200)
        self.assertEqual(dream_detail.json()["body"], active_dream)

        # 2. MCP read_works (window_shadow_read / dream_read): position=1 skips newer inactive works.
        mcp_tools = tools_for(self.settings)
        shadow_text = mcp_tools["window_shadow_read"](1)
        self.assertIn(active_shadow, shadow_text)
        self.assertNotIn(secret_shadow, shadow_text)
        self.assertIn("status: not_found", read_works(self.settings.database, "shadow", 2))
        dream_text = mcp_tools["dream_read"](1)
        self.assertIn(active_dream, dream_text)
        self.assertNotIn(secret_dream, dream_text)
        self.assertIn("status: not_found", read_works(self.settings.database, "dream", 2))

        # 3. chat_features.morning_dream & delivered: skips newer inactive dream, never marks inactive surfaced.
        state = read_settings(self.settings.database)
        md_text, md_receipt = chat_features.morning_dream(self.settings.database, state, at=now_utc)
        self.assertEqual(md_receipt.get("dream_id"), "dream_gap_ok")
        self.assertIn(active_dream, md_text)
        self.assertNotIn(secret_dream, md_text)
        chat_features.delivered(self.settings.database, "w-test",
                                {"dream_morning_day": "2026-10-02", "dream_id": "dream_gap_aff", "round": 1})
        with Store(self.settings.database, read_only=True) as store:
            aff_meta = json.loads(store.conn.execute(
                "SELECT metadata_json FROM historical_works WHERE id='dream_gap_aff'"
            ).fetchone()[0])
            self.assertFalse(aff_meta.get("surfaced"))
            surfaced_ev = store.conn.execute(
                "SELECT count(*) FROM historical_work_events WHERE work_id='dream_gap_aff' AND event='surfaced'"
            ).fetchone()[0]
            self.assertEqual(surfaced_ev, 0)

        # 4. Dreams.list_records & claim_surface: excludes inactive dream and leaves zero side effects on claim.
        dreams_engine = Dreams(self.settings)
        listed = dreams_engine.list_records()
        self.assertEqual([r.dream_id for r in listed], ["dream_gap_ok"])
        stale_record = DreamRecord(dream_aff_meta, secret_dream, Path("dream_gap_aff"))
        with Store(self.settings.database, read_only=True) as store:
            ev_count_before = store.conn.execute("SELECT count(*) FROM historical_work_events").fetchone()[0]
        claimed_inactive = dreams_engine.claim_surface(stale_record, retain=True)
        self.assertEqual(claimed_inactive, {"status": "skipped", "reason": "record_missing"})
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM historical_work_events").fetchone()[0], ev_count_before)
            aff_meta = json.loads(store.conn.execute(
                "SELECT metadata_json FROM historical_works WHERE id='dream_gap_aff'"
            ).fetchone()[0])
            self.assertFalse(aff_meta.get("surfaced"))
        claimed_active = dreams_engine.claim_surface(listed[0], retain=True)
        self.assertEqual(claimed_active["status"], "injected")
        self.assertIn(active_dream, claimed_active["text"])

        # 5. Arc links, link counts, /api/narrative-arcs/cards, and _read_narrative_memory.
        self.assertEqual([l["event_id"] for l in ev_store.arc_event_links("arc:gap-ok")], [ev_ok_1])
        self.assertEqual(ev_store.arc_event_link_counts().get("arc:gap-ok"), 1)
        cards_resp = client.get("/api/narrative-arcs/cards", headers=AUTH)
        self.assertEqual(cards_resp.status_code, 200, cards_resp.text)
        ok_card = next(item for item in cards_resp.json()["items"] if item["arc_key"] == "arc:gap-ok")
        self.assertEqual(ok_card["automatic_linked_event_count"], 1)
        narr_read = client.post("/v1/tools/call", json={
            "name": "read_memory", "arguments": {"memory_type": "narrative", "memory_id": "narr_gap_ok"},
        }, headers=AUTH)
        self.assertEqual(narr_read.status_code, 200, narr_read.text)
        self.assertEqual(narr_read.json()["result"]["automatic_linked_event_ids"], [ev_ok_1])
        self.assertNotIn(ev_aff, narr_read.text)

        # 6. Relation proposals: excludes inactive on either side before LIMIT=1, preserves active-active.
        props_resp = client.get("/api/fact-events/relation-proposals?status=pending&limit=1", headers=AUTH)
        self.assertEqual(props_resp.status_code, 200, props_resp.text)
        props = props_resp.json()["items"]
        self.assertEqual([p["proposal_id"] for p in props], ["prop-active"])
        self.assertNotIn(DERIVED, props_resp.text)
        self.assertNotIn(ev_aff, props_resp.text)

    def test_hide_and_supersede_exclude_dreams_mcp_reads_morning_dream_arcs_and_proposals(self):
        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self._check_dreams_mcp_arcs_and_proposals_after_logical_action(action)

    def test_window_shadows_write_rejects_inactive_without_crash_or_mutation(self):
        from serein.compat.window_shadows import WindowShadows
        from serein.core.store import Conflict

        # 1. Empty table -> create first shadow, edit active shadow, and preserve expected_revision conflict.
        shadows = WindowShadows(self.settings.database)
        first = shadows.write("w_first", "First Title", user_view="v1", recent_events="e1")
        self.assertEqual(first["status"], "saved")
        self.assertEqual(first["revision"], 1)
        edited = shadows.write("w_first", "Second Title", user_view="v2", recent_events="e2", expected_revision=1)
        self.assertEqual(edited["status"], "saved")
        self.assertEqual(edited["revision"], 2)
        with self.assertRaises(Conflict):
            shadows.write("w_first", "Stale", user_view="v3", expected_revision=1)

        # 2. Sole inactive shadow (no other active shadow) AND inactive shadow alongside an active shadow.
        for action in ("hide", "supersede"):
            for with_other_active in (False, True):
                with self.subTest(action=action, with_other_active=with_other_active):
                    self.setUp()
                    self.create_scene("scene_ws_aff", DERIVED, [(FIRST, "original", CANARY)])
                    ws = WindowShadows(self.settings.database)
                    if with_other_active:
                        self.create_scene("scene_ws_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
                        ws.write("w_active", "Active Shadow", user_view="keep", recent_events=UNAFFECTED,
                                 scene_ids=["scene_ws_ok"])
                    ws.write("w_target", "Target Shadow", user_view="orig view", recent_events=DERIVED,
                             scene_ids=["scene_ws_aff"])

                    client = self.client()
                    self.assertEqual(self.post(client, action, operation_id=f"op-ws-{action}-{with_other_active}").status_code, 200)

                    with Store(self.settings.database, read_only=True) as store:
                        before_row = dict(store.conn.execute(
                            "SELECT title,body_md,revision,metadata_json FROM historical_works WHERE id='shadow:w_target'"
                        ).fetchone())
                        before_events = store.conn.execute("SELECT count(*) FROM historical_work_events").fetchone()[0]

                    with self.assertRaises(Conflict):
                        ws.write("w_target", "Mutated Title", user_view="mutated view", expected_revision=1)

                    with Store(self.settings.database, read_only=True) as store:
                        after_row = dict(store.conn.execute(
                            "SELECT title,body_md,revision,metadata_json FROM historical_works WHERE id='shadow:w_target'"
                        ).fetchone())
                        after_events = store.conn.execute("SELECT count(*) FROM historical_work_events").fetchone()[0]
                    self.assertEqual(after_row, before_row)
                    self.assertEqual(after_events, before_events)

                    if with_other_active:
                        ok_edit = ws.write("w_active", "Active Shadow v2", user_view="updated keep",
                                           recent_events=UNAFFECTED, scene_ids=["scene_ws_ok"], expected_revision=1)
                        self.assertEqual(ok_edit["status"], "saved")
                        self.assertEqual(ok_edit["revision"], 2)

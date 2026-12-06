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

    def test_event_mailbox_excludes_inactive_across_http_mcp_and_writes(self):
        from serein.deployment import save_settings
        from serein.extensions.optional import tools_for

        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self.ingest("independent-2", "second active message", source="v4:elsewhere")
                ev = Events(self.settings.database)
                secret_a = f"mailbox-secret-approved-{action}"
                secret_p = f"mailbox-secret-pending-{action}"
                ev_aff_app = ev.settle(f"mb-aff-app-{action}", [{
                    "type": "event", "title": "Affected Approved", "body": secret_a, "recallable": True,
                    "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "original",
                                     "role": "user", "created_at": "2026-10-01T01:00:00Z",
                                     "content": CANARY, "binding_method": "archive_pipeline"}],
                }])["items"][0]["item_id"]
                ev_aff_pend = ev.settle(f"mb-aff-pend-{action}", [{
                    "type": "event", "title": "Affected Pending", "body": secret_p, "recallable": True,
                    "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "original",
                                     "role": "user", "created_at": "2026-10-01T02:00:00Z",
                                     "content": CANARY, "binding_method": "archive_pipeline"}],
                }])["items"][0]["item_id"]
                ev_ok_app = ev.settle(f"mb-ok-app-{action}", [{
                    "type": "event", "title": "Active Approved", "body": UNAFFECTED, "recallable": True,
                    "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent",
                                     "role": "user", "created_at": "2026-10-01T03:00:00Z",
                                     "content": UNAFFECTED, "binding_method": "archive_pipeline"}],
                }])["items"][0]["item_id"]
                ev_ok_pend = ev.settle(f"mb-ok-pend-{action}", [{
                    "type": "event", "title": "Active Pending", "body": "second active event body", "recallable": True,
                    "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent-2",
                                     "role": "user", "created_at": "2026-10-01T04:00:00Z",
                                     "content": "second active message", "binding_method": "archive_pipeline"}],
                }])["items"][0]["item_id"]
                # Make inactive Events sort strictly earlier by created_at so limit=1 tests pre-limit filtering.
                with Store(self.settings.database) as store:
                    store.conn.execute("UPDATE documents SET created_at='2026-10-01T00:01:00Z' WHERE id=?", (ev_aff_app,))
                    store.conn.execute("UPDATE documents SET created_at='2026-10-01T00:02:00Z' WHERE id=?", (ev_aff_pend,))
                    store.conn.execute("UPDATE documents SET created_at='2026-10-01T00:03:00Z' WHERE id=?", (ev_ok_app,))
                    store.conn.execute("UPDATE documents SET created_at='2026-10-01T00:04:00Z' WHERE id=?", (ev_ok_pend,))

                save_settings(self.settings.database, {"features": {"event_to_scene": True}})
                client = self.client()
                for op_suffix, eid in (("aff", ev_aff_app), ("ok", ev_ok_app)):
                    r = client.post(f"/api/event-mailbox/{eid}", json={
                        "operation_id": f"mb-sel-{op_suffix}-{action}", "action": "select",
                        "expected_revision": 1, "expected_queue_revision": 0,
                    }, headers=AUTH)
                    self.assertEqual(r.status_code, 200, r.text)

                self.assertEqual(self.post(client, action, operation_id=f"op-mb-{action}").status_code, 200)

                # HTTP list: pending/approved/all exclude inactive and backfill limit=1 with active Events.
                for status, expected_id in (("pending", ev_ok_pend), ("approved", ev_ok_app)):
                    res = client.get(f"/api/event-mailbox?status={status}&limit=1", headers=AUTH)
                    self.assertEqual(res.status_code, 200, res.text)
                    payload = res.json()
                    self.assertEqual([it["event_id"] for it in payload["items"]], [expected_id])
                    self.assertEqual(payload["counts"]["pending"], 1)
                    self.assertEqual(payload["counts"]["approved"], 1)
                    self.assertNotIn(secret_a, res.text)
                    self.assertNotIn(secret_p, res.text)

                # HTTP read: inactive returns 400 (unavailable) without leaking title/body/draft.
                for eid in (ev_aff_app, ev_aff_pend):
                    rd = client.get(f"/api/event-mailbox/{eid}", headers=AUTH)
                    self.assertEqual(rd.status_code, 400)
                    self.assertNotIn(secret_a, rd.text)
                    self.assertNotIn(secret_p, rd.text)

                # MCP list_event_mailbox & read_event_mailbox exclude inactive and backfill limit=1.
                tools = tools_for(self.settings)
                mcp_list = tools["list_event_mailbox"](limit=1)
                self.assertEqual([it["event_id"] for it in mcp_list["items"]], [ev_ok_app])
                self.assertNotIn(secret_a, json.dumps(mcp_list, ensure_ascii=False))
                with self.assertRaises(ValueError):
                    tools["read_event_mailbox"](ev_aff_app)
                self.assertEqual(tools["read_event_mailbox"](ev_ok_app)["event_id"], ev_ok_app)

                # HTTP write mutations on inactive Event are rejected with 409 and leave DB unchanged.
                with Store(self.settings.database, read_only=True) as store:
                    pr_before = [dict(r) for r in store.conn.execute("SELECT * FROM personal_records ORDER BY scope,key")]
                    wr_before = [dict(r) for r in store.conn.execute("SELECT * FROM write_receipts ORDER BY operation_id")]
                for act, eid, qrev, extra in (
                    ("select", ev_aff_pend, 0, {}),
                    ("draft", ev_aff_app, 1, {"title": "Mutated", "body_md": "Mutated"}),
                    ("restore", ev_aff_app, 1, {}),
                    ("remove", ev_aff_app, 1, {}),
                ):
                    w = client.post(f"/api/event-mailbox/{eid}", json={
                        "operation_id": f"mb-rej-{act}-{action}", "action": act,
                        "expected_revision": 1, "expected_queue_revision": qrev, **extra,
                    }, headers=AUTH)
                    self.assertEqual(w.status_code, 409, w.text)
                    self.assertNotIn(secret_a, w.text)
                    self.assertNotIn(secret_p, w.text)
                with Store(self.settings.database, read_only=True) as store:
                    self.assertEqual([dict(r) for r in store.conn.execute("SELECT * FROM personal_records ORDER BY scope,key")], pr_before)
                    self.assertEqual([dict(r) for r in store.conn.execute("SELECT * FROM write_receipts ORDER BY operation_id")], wr_before)

                # Active Event mutations still work normally.
                ok_draft = client.post(f"/api/event-mailbox/{ev_ok_app}", json={
                    "operation_id": f"mb-ok-draft-{action}", "action": "draft",
                    "expected_revision": 1, "expected_queue_revision": 1,
                    "title": "Updated Draft", "body_md": "Updated active draft body",
                }, headers=AUTH)
                self.assertEqual(ok_draft.status_code, 200, ok_draft.text)

    def test_scene_edges_and_proposals_exclude_inactive_and_block_writes(self):
        import asyncio
        from serein.compat.background import SceneReader, germany_config
        from serein.compat.germany.scene_linker import SceneEdgeProposalStore, SceneEdgeStore, SceneLinker, _scene_hash

        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self.ingest("independent-2", "second unrelated text", source="v4:elsewhere")
                secret_ev = f"secret-scene-edge-evidence-{action}"
                secret_reason = f"secret-scene-edge-reason-{action}"

                # Create authored Scenes: 2 affected (sc_aff1, sc_aff2) and 2 active (sc_ok1, sc_ok2).
                with Store(self.settings.database) as store, store.transaction():
                    for sid, title, body, ref in (
                        ("sc_aff1", "Aff Scene 1", secret_ev, (FIRST, "original", CANARY)),
                        ("sc_aff2", "Aff Scene 2", secret_ev + " two", (FIRST, "original", CANARY)),
                        ("sc_ok1", "OK Scene 1", UNAFFECTED, ("v4:elsewhere", "independent", UNAFFECTED)),
                        ("sc_ok2", "OK Scene 2", "second unrelated text", ("v4:elsewhere", "independent-2", "second unrelated text")),
                    ):
                        store.create(sid, "scene", title, body, metadata={
                            "object_kind": "scene", "memory_value_source": "authored_scene",
                            "active": True, "scene_status": "active", "date": "2026-10-01",
                            "scene_cues": ["cue1"], "canonical_domain": "general",
                        })
                        src_id = store.add_source(encode([ref[0], "window", ref[1]]), ref[2],
                                                  metadata={"source_system": ref[0], "session_id": "window", "message_id": ref[1]})
                        store.bind(sid, src_id, actor="test")

                scenes_api = Scenes(self.settings.database)
                hashes = {sid: _scene_hash(scenes_api.read(sid)) for sid in ("sc_aff1", "sc_aff2", "sc_ok1", "sc_ok2")}
                cfg = {"serein_database": str(self.settings.database)}
                prop_store = SceneEdgeProposalStore(cfg)
                edge_store = SceneEdgeStore(cfg, create=True)

                # Seed edges: source-inactive, target-inactive, both-inactive, and active-active.
                with closing(edge_store._connect()) as conn:
                    for eid, src, dst, sev, tev, rsn, ts in (
                        ("edge_src_aff", "sc_aff1", "sc_ok1", secret_ev, UNAFFECTED, secret_reason, "2026-10-02T05:00:00Z"),
                        ("edge_tgt_aff", "sc_ok1", "sc_aff1", UNAFFECTED, secret_ev, secret_reason, "2026-10-02T04:00:00Z"),
                        ("edge_both_aff", "sc_aff1", "sc_aff2", secret_ev, secret_ev + " two", secret_reason, "2026-10-02T03:00:00Z"),
                        ("edge_ok", "sc_ok1", "sc_ok2", UNAFFECTED, "second unrelated text", "active reason", "2026-10-02T01:00:00Z"),
                    ):
                        conn.execute(
                            """INSERT INTO scene_edges(edge_id,source_scene_id,target_scene_id,relation_type,directionality,
                               confidence,reason,source_evidence,target_evidence,source_hash,target_hash,proposal_id,
                               linker_version,active,accepted_at,lifecycle_status,updated_at)
                               VALUES (?,?,?,'continues','directed',0.9,?,?,?,?,?,?,'scene-linker-v2',1,?,'active',?)""",
                            (eid, src, dst, rsn, sev, tev, hashes[src], hashes[dst], "p_" + eid, ts, ts),
                        )
                    conn.commit()

                # Seed proposals covering source/target/both inactive + active-active across statuses;
                # give inactive proposals newer updated_at so limit=1 verifies pre-limit filtering.
                pid_src = "scene_edge_" + "1" * 24
                pid_tgt = "scene_edge_" + "2" * 24
                pid_both = "scene_edge_" + "3" * 24
                pid_sup = "scene_edge_" + "4" * 24
                pid_acc = "scene_edge_" + "5" * 24
                pid_ok = "scene_edge_" + "a" * 24
                with closing(prop_store._connect()) as conn:
                    for pid, anc, cand, src, dst, sev, tev, rsn, st_val, ts in (
                        (pid_src, "sc_aff1", "sc_ok1", "sc_aff1", "sc_ok1", secret_ev, UNAFFECTED, secret_reason, "pending", "2026-10-02T09:00:00Z"),
                        (pid_tgt, "sc_ok1", "sc_aff1", "sc_ok1", "sc_aff1", UNAFFECTED, secret_ev, secret_reason, "pending", "2026-10-02T08:00:00Z"),
                        (pid_both, "sc_aff1", "sc_aff2", "sc_aff1", "sc_aff2", secret_ev, secret_ev + " two", secret_reason, "pending", "2026-10-02T07:00:00Z"),
                        (pid_sup, "sc_aff1", "sc_ok2", "sc_aff1", "sc_ok2", secret_ev, "second unrelated text", secret_reason, "superseded", "2026-10-02T06:00:00Z"),
                        (pid_acc, "sc_ok2", "sc_aff1", "sc_ok2", "sc_aff1", "second unrelated text", secret_ev, secret_reason, "accepted", "2026-10-02T05:00:00Z"),
                        (pid_ok, "sc_ok1", "sc_ok2", "sc_ok1", "sc_ok2", UNAFFECTED, "second unrelated text", "active proposal reason", "pending", "2026-10-02T01:00:00Z"),
                    ):
                        conn.execute(
                            """INSERT INTO scene_edge_proposals(proposal_id,anchor_scene_id,candidate_scene_id,
                               source_scene_id,target_scene_id,relation_type,directionality,confidence,reason,
                               source_evidence,target_evidence,anchor_hash,candidate_hash,model,linker_version,
                               canonical_edge_id,proposal_origin,created_by,status,created_at,updated_at)
                               VALUES (?,?,?,?,?,'resolves','directed',0.85,?,?,?,?,?,'test','scene-linker-v2',
                               '','manual','dashboard',?,?,?)""",
                            (pid, anc, cand, src, dst, rsn, sev, tev, hashes[anc], hashes[cand], st_val, ts, ts),
                        )
                    conn.commit()

                client = self.client()
                self.assertEqual(self.post(client, action, operation_id=f"op-se-{action}").status_code, 200)

                # 1. SceneEdgeStore & GET /api/scene-edges exclude all 3 inactive edges, keep active-active.
                self.assertEqual([e["edge_id"] for e in edge_store.list_edges(include_inactive=True)], ["edge_ok"])
                edges_http = client.get("/api/scene-edges?include_inactive=true", headers=AUTH)
                self.assertEqual(edges_http.status_code, 200, edges_http.text)
                self.assertEqual([e["edge_id"] for e in edges_http.json()["edges"]], ["edge_ok"])
                self.assertNotIn(secret_ev, edges_http.text)
                self.assertNotIn(secret_reason, edges_http.text)

                # 2. SceneEdgeProposalStore & GET /api/scene-edge-proposals across all statuses + by ID + limit=1.
                for st_filter, expected_ids in (
                    ("pending", [pid_ok]),
                    ("all", [pid_ok]),
                    ("superseded", []),
                    ("accepted", []),
                ):
                    listed = prop_store.list(status=st_filter, limit=1)
                    self.assertEqual([p["proposal_id"] for p in listed], expected_ids)
                    resp = client.get(f"/api/scene-edge-proposals?status={st_filter}&limit=1", headers=AUTH)
                    self.assertEqual(resp.status_code, 200, resp.text)
                    self.assertEqual([p["proposal_id"] for p in resp.json()["proposals"]], expected_ids)
                    self.assertNotIn(secret_ev, resp.text)
                    self.assertNotIn(secret_reason, resp.text)
                for pid in (pid_src, pid_tgt, pid_both, pid_sup, pid_acc):
                    self.assertIsNone(prop_store.get(pid))
                    by_id = client.get(f"/api/scene-edge-proposals?proposal_id={pid}", headers=AUTH)
                    self.assertEqual(by_id.status_code, 200)
                    self.assertEqual(by_id.json()["proposals"], [])
                    self.assertNotIn(secret_ev, by_id.text)
                self.assertIsNotNone(prop_store.get(pid_ok))

                # 3. Nullable optional scene columns in SQLite are not falsely filtered as inactive.
                with closing(sqlite3.connect(":memory:")) as mc:
                    mc.row_factory = sqlite3.Row
                    mc.execute("CREATE TABLE source_lifecycle_sources(raw_id INT)")
                    mc.execute("CREATE TABLE source_lifecycle_documents(document_id TEXT, raw_id INT)")
                    mc.execute("INSERT INTO source_lifecycle_documents VALUES ('sc_aff1', 1)")
                    mc.execute("CREATE TABLE scene_edge_proposals(proposal_id TEXT, anchor_scene_id TEXT, candidate_scene_id TEXT, source_scene_id TEXT, target_scene_id TEXT)")
                    mc.execute("INSERT INTO scene_edge_proposals VALUES ('p_null','sc_ok1',NULL,'sc_ok1',NULL)")
                    mc.execute("INSERT INTO scene_edge_proposals VALUES ('p_bad','sc_aff1',NULL,'sc_aff1',NULL)")
                    clauses = " AND ".join(SceneEdgeProposalStore._active_proposal_clauses(mc))
                    ids = [r[0] for r in mc.execute(f"SELECT proposal_id FROM scene_edge_proposals WHERE {clauses}").fetchall()]
                    self.assertEqual(ids, ["p_null"])

                # 4. State changes on inactive proposals and edges are rejected with zero side effects.
                with Store(self.settings.database, read_only=True) as store:
                    edges_before = [dict(r) for r in store.conn.execute("SELECT * FROM scene_edges ORDER BY edge_id")]
                    props_before = [dict(r) for r in store.conn.execute("SELECT * FROM scene_edge_proposals ORDER BY proposal_id")]
                self.assertIsNone(prop_store.promote(pid_src, reviewed_by="tester"))
                self.assertIsNone(prop_store.set_status(pid_tgt, "rejected", expected_status="pending", reviewed_by="tester"))
                linker = SceneLinker(germany_config(self.settings))
                reader = SceneReader(self.settings.database)
                rev_acc = asyncio.run(linker.review_proposal(pid_src, "accept", "ACCEPT_SCENE_EDGE", reader))
                self.assertEqual(rev_acc["status"], "not_found")
                rev_rej = asyncio.run(linker.review_proposal(pid_tgt, "reject", "REJECT_SCENE_EDGE", reader))
                self.assertEqual(rev_rej["status"], "not_found")
                self.assertEqual(edge_store.deactivate_edge("edge_src_aff", scene_id="sc_ok1")["status"], "not_found")
                with Store(self.settings.database, read_only=True) as store:
                    self.assertEqual([dict(r) for r in store.conn.execute("SELECT * FROM scene_edges ORDER BY edge_id")], edges_before)
                    self.assertEqual([dict(r) for r in store.conn.execute("SELECT * FROM scene_edge_proposals ORDER BY proposal_id")], props_before)

                # 5. Active-active proposal acceptance still works normally.
                rev_ok = asyncio.run(linker.review_proposal(pid_ok, "accept", "ACCEPT_SCENE_EDGE", reader))
                self.assertEqual(rev_ok["status"], "accepted")

    def test_privacy_delete_purges_configured_index_dream_vectors_atomically(self):
        import asyncio
        from serein.compat.dream_vectors import DreamVectors
        from serein.compat.dreams import Dreams

        self.create_scene("scene_dv_aff", DERIVED, [(FIRST, "original", CANARY)])
        self.create_scene("scene_dv_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        with Store(self.settings.database) as store:
            Dreams.save_record(store, {
                "dream_id": "dream_dv_aff", "generated_at": "2026-10-02T09:00:00Z", "local_date": "2026-10-02",
                "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_dv_aff"], "recall_cues": ["aff cue"],
            }, "affected dream body")
            Dreams.save_record(store, {
                "dream_id": "dream_dv_ok", "generated_at": "2026-10-02T08:00:00Z", "local_date": "2026-10-02",
                "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_dv_ok"], "recall_cues": ["ok cue"],
            }, "active dream body")

        # 1. Missing dream_vectors table in settings.index does not fail hide or privacy_delete.
        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-dv-hide").status_code, 200)

        # Populate dream_vectors in settings.index and verify hide keeps physical row while get_embedding returns None.
        with closing(sqlite3.connect(self.settings.index)) as ic:
            ic.execute("PRAGMA journal_mode=DELETE")
            ic.execute("PRAGMA synchronous=FULL")
            ic.execute("CREATE TABLE IF NOT EXISTS dream_vectors(id TEXT PRIMARY KEY,stamp TEXT NOT NULL,vector_json TEXT NOT NULL)")
            ic.execute("INSERT INTO dream_vectors VALUES ('dream_dv_aff','stamp_aff','[0.12345,0.67891]')")
            ic.execute("INSERT INTO dream_vectors VALUES ('dream_dv_ok','stamp_ok','[0.98765,0.43210]')")
            ic.commit()
        dv = DreamVectors(self.settings)
        self.assertIsNone(asyncio.run(dv.get_embedding("dream_dv_aff")))

        # 2. Failure mid-transaction rolls back BOTH main DB and settings.index dream_vectors.
        with closing(sqlite3.connect(self.settings.index)) as ic:
            ic.execute("CREATE TRIGGER fail_dv_delete AFTER DELETE ON dream_vectors BEGIN SELECT RAISE(ABORT, 'inject_dv_fail'); END")
            ic.commit()
        failed = self.post(client, "privacy_delete", operation_id="op-dv-fail")
        self.assertEqual(failed.status_code, 503)
        with closing(sqlite3.connect(self.settings.index)) as ic:
            self.assertIsNotNone(ic.execute("SELECT 1 FROM dream_vectors WHERE id='dream_dv_aff'").fetchone())
            ic.execute("DROP TRIGGER fail_dv_delete")
            ic.commit()
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNotNone(store.conn.execute("SELECT 1 FROM raw_events WHERE id=?", (self.target,)).fetchone())

        # 3. Clean privacy_delete atomically deletes target dream_vectors row, keeps unrelated row, leaves no vector residue.
        ok = self.post(client, "privacy_delete", operation_id="op-dv-ok")
        self.assertEqual(ok.status_code, 200, ok.text)
        with closing(sqlite3.connect(self.settings.index)) as ic:
            rows = {r[0]: r[1] for r in ic.execute("SELECT id, vector_json FROM dream_vectors").fetchall()}
        self.assertNotIn("dream_dv_aff", rows)
        self.assertEqual(rows.get("dream_dv_ok"), "[0.98765,0.43210]")
        index_bytes = self.settings.index.read_bytes()
        self.assertNotIn(b"stamp_aff", index_bytes)
        self.assertNotIn(b"0.12345,0.67891", index_bytes)

        # 4. Direct privacy_delete (without prior hide) removes dream_dv_direct ID and vector bytes completely.
        self.setUp()
        self.create_scene("scene_dv_direct", DERIVED, [(FIRST, "original", CANARY)])
        with Store(self.settings.database) as store:
            Dreams.save_record(store, {
                "dream_id": "dream_dv_direct", "generated_at": "2026-10-02T09:00:00Z", "local_date": "2026-10-02",
                "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_dv_direct"], "recall_cues": ["aff cue"],
            }, "direct dream body")
        with closing(sqlite3.connect(self.settings.index)) as ic:
            ic.execute("PRAGMA journal_mode=DELETE")
            ic.execute("PRAGMA synchronous=FULL")
            ic.execute("CREATE TABLE IF NOT EXISTS dream_vectors(id TEXT PRIMARY KEY,stamp TEXT NOT NULL,vector_json TEXT NOT NULL)")
            ic.execute("INSERT INTO dream_vectors VALUES ('dream_dv_direct','stamp_direct','[0.55555,0.44444]')")
            ic.commit()
        c_dir = self.client()
        self.assertEqual(self.post(c_dir, "privacy_delete", operation_id="op-dv-direct").status_code, 200)
        with closing(sqlite3.connect(self.settings.index)) as ic:
            self.assertEqual(ic.execute("SELECT id FROM dream_vectors WHERE id='dream_dv_direct'").fetchall(), [])
        dir_bytes = self.settings.index.read_bytes()
        self.assertNotIn(b"dream_dv_direct", dir_bytes)
        self.assertNotIn(b"0.55555,0.44444", dir_bytes)

        # 5. Also verify privacy_delete works cleanly when settings.index has NO dream_vectors table at all.
        self.setUp()
        c2 = self.client()
        self.assertEqual(self.post(c2, "privacy_delete", operation_id="op-dv-notable").status_code, 200)

    def test_personal_list_and_writes_exclude_inactive_documents(self):
        from serein.core.personal import Personal
        from serein.core.store import Conflict

        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self.create_scene("scene_p_aff", DERIVED, [(FIRST, "original", CANARY)])
                self.create_scene("scene_p_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
                pers = Personal(self.settings.database)
                secret_note = f"secret-personal-note-{action}"
                # Give affected records alphabetically earlier keys so limit=1 tests pre-limit filtering.
                pers.save("annotation", "a_aff_note", {"content": secret_note, "author": "User", "role": "user", "createdAt": ""}, document_id="scene_p_aff")
                pers.save("annotation", "z_ok_note", {"content": "active note", "author": "User", "role": "user", "createdAt": ""}, document_id="scene_p_ok")
                pers.save("favorite", "scene_p_aff", {"favorite": True}, document_id="scene_p_aff")
                pers.save("favorite", "scene_p_ok", {"favorite": True}, document_id="scene_p_ok")
                # Global record with document_id=NULL.
                pers.save("preference", "pref_global", {"subject": "user", "polarity": "like", "content": "tea", "reason": "likes tea", "keywords": ["tea"]}, document_id=None)

                client = self.client()
                self.assertEqual(self.post(client, action, operation_id=f"op-pers-{action}").status_code, 200)

                # GET /api/personal: excludes inactive annotation/favorite before limit=1, keeps active & NULL-doc records.
                ann = client.get("/api/personal?scope=annotation&limit=1", headers=AUTH)
                self.assertEqual(ann.status_code, 200)
                self.assertEqual([it["key"] for it in ann.json()["items"]], ["z_ok_note"])
                self.assertNotIn(secret_note, ann.text)
                self.assertNotIn("scene_p_aff", ann.text)

                fav = client.get("/api/personal?scope=favorite&limit=1", headers=AUTH)
                self.assertEqual(fav.status_code, 200)
                self.assertEqual([it["document_id"] for it in fav.json()["items"]], ["scene_p_ok"])
                self.assertNotIn("scene_p_aff", fav.text)

                pref = client.get("/api/personal?scope=preference&limit=10", headers=AUTH)
                self.assertEqual(pref.status_code, 200)
                self.assertEqual([it["key"] for it in pref.json()["items"]], ["pref_global"])

                # Creating or updating personal marks on inactive document fails with Conflict (409), zero mutation.
                with Store(self.settings.database, read_only=True) as store:
                    before = [dict(r) for r in store.conn.execute("SELECT * FROM personal_records ORDER BY scope,key")]
                for payload in (
                    {"scope": "annotation", "key": "new_note", "value": {"content": "x", "author": "U", "role": "user", "createdAt": ""}, "document_id": "scene_p_aff"},
                    {"scope": "annotation", "key": "a_aff_note", "value": {"content": "edited", "author": "U", "role": "user", "createdAt": ""}, "document_id": "scene_p_aff", "expected_revision": 1},
                    {"scope": "favorite", "key": "scene_p_aff", "value": {"favorite": False}, "document_id": "scene_p_aff", "expected_revision": 1},
                ):
                    r = client.post("/api/personal", json=payload, headers=AUTH)
                    self.assertEqual(r.status_code, 409, r.text)
                with Store(self.settings.database, read_only=True) as store:
                    self.assertEqual([dict(r) for r in store.conn.execute("SELECT * FROM personal_records ORDER BY scope,key")], before)

                # Explicit delete (cleanup) of existing personal record works without exposing doc body.
                del_rec = pers.save("annotation", "a_aff_note", {"content": secret_note, "author": "User", "role": "user", "createdAt": ""},
                                    document_id="scene_p_aff", expected_revision=1, deleted=True)
                self.assertEqual(del_rec["value"], {})

                # Active document writes still work normally.
                ok_note = client.post("/api/personal", json={
                    "scope": "annotation", "key": "ok_note_2",
                    "value": {"content": "second active note", "author": "User", "role": "user", "createdAt": ""},
                    "document_id": "scene_p_ok",
                }, headers=AUTH)
                self.assertEqual(ok_note.status_code, 200, ok_note.text)

    def test_window_shadows_write_conflict_precedes_scene_validation(self):
        from serein.compat.window_shadows import WindowShadows
        from serein.core.store import Conflict

        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self.create_scene("scene_wsc_aff", DERIVED, [(FIRST, "original", CANARY)])
                self.create_scene("scene_wsc_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
                ws = WindowShadows(self.settings.database)
                ws.write("w_aff", "Target", user_view="uv", recent_events=DERIVED, scene_ids=["scene_wsc_aff"])
                ws.write("w_ok", "Active", user_view="ok", recent_events=UNAFFECTED, scene_ids=["scene_wsc_ok"])

                client = self.client()
                self.assertEqual(self.post(client, action, operation_id=f"op-wsc-{action}").status_code, 200)

                with Store(self.settings.database, read_only=True) as store:
                    before = [dict(r) for r in store.conn.execute("SELECT * FROM historical_works ORDER BY id")]

                # Inactive shadow + old inactive scene_ids -> Conflict (not ValueError).
                with self.assertRaises(Conflict):
                    ws.write("w_aff", "Target", user_view="uv", recent_events=DERIVED, scene_ids=["scene_wsc_aff"], expected_revision=1)
                # Inactive shadow + no scene_ids -> Conflict.
                with self.assertRaises(Conflict):
                    ws.write("w_aff", "Target", user_view="uv", recent_events="new", expected_revision=1)
                # Active or new shadow + inactive scene_ids -> preserves ValueError.
                with self.assertRaises(ValueError):
                    ws.write("w_ok", "Active", user_view="ok2", recent_events=UNAFFECTED, scene_ids=["scene_wsc_aff"], expected_revision=1)
                with self.assertRaises(ValueError):
                    ws.write("w_new", "New", user_view="n", recent_events="e", scene_ids=["scene_wsc_aff"])

                with Store(self.settings.database, read_only=True) as store:
                    self.assertEqual([dict(r) for r in store.conn.execute("SELECT * FROM historical_works ORDER BY id")], before)

                # Active shadow + valid scene_ids still succeeds.
                saved = ws.write("w_ok", "Active v2", user_view="ok2", recent_events=UNAFFECTED, scene_ids=["scene_wsc_ok"], expected_revision=1)
                self.assertEqual(saved["status"], "saved")
                self.assertEqual(saved["revision"], 2)

    def test_chat_features_delivered_preserves_morning_quota_for_inactive_or_missing_dream(self):
        from datetime import datetime, timedelta, timezone
        from serein import chat_features
        from serein.compat.dreams import Dreams
        from serein.deployment import read_settings, save_settings

        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self.create_scene("scene_md_aff", DERIVED, [(FIRST, "original", CANARY)])
                self.create_scene("scene_md_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
                now_utc = datetime(2026, 10, 2, 10, 0, 0, tzinfo=timezone.utc)
                older_ts = (now_utc - timedelta(hours=3)).isoformat(timespec="seconds")
                newer_ts = (now_utc - timedelta(hours=1)).isoformat(timespec="seconds")
                with Store(self.settings.database) as store:
                    Dreams.save_record(store, {
                        "dream_id": "dream_md_aff", "generated_at": newer_ts, "local_date": "2026-10-02",
                        "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_md_aff"],
                    }, "secret dream")
                    Dreams.save_record(store, {
                        "dream_id": "dream_md_ok", "generated_at": older_ts, "local_date": "2026-10-02",
                        "ai_name": "Serein", "surfaced": False, "source_bucket_ids": ["scene_md_ok"],
                    }, "active dream body")
                save_settings(self.settings.database, {"features": {"dream_morning": True}})
                client = self.client()
                self.assertEqual(self.post(client, action, operation_id=f"op-md-{action}").status_code, 200)

                # Inactive dream_id and nonexistent dream_id must NOT write dream_morning_day or log surfaced events.
                for bad_id in ("dream_md_aff", "dream_does_not_exist"):
                    chat_features.delivered(self.settings.database, "w-md", {
                        "dream_morning_day": "2026-10-02", "dream_id": bad_id, "round": 1,
                    })
                    with Store(self.settings.database, read_only=True) as store:
                        self.assertIsNone(store.conn.execute(
                            "SELECT value_json FROM background_state WHERE name='dream_morning_day'"
                        ).fetchone())
                        self.assertEqual(store.conn.execute(
                            "SELECT count(*) FROM historical_work_events WHERE event='surfaced'"
                        ).fetchone()[0], 0)

                # Same-day morning_dream still delivers the active dream, and delivered marks it + consumes day.
                state = read_settings(self.settings.database)
                text, rcpt = chat_features.morning_dream(self.settings.database, state, at=now_utc)
                self.assertEqual(rcpt.get("dream_id"), "dream_md_ok")
                self.assertIn("active dream body", text)
                chat_features.delivered(self.settings.database, "w-md", {**rcpt, "round": 2})
                with Store(self.settings.database, read_only=True) as store:
                    self.assertEqual(json.loads(store.conn.execute(
                        "SELECT value_json FROM background_state WHERE name='dream_morning_day'"
                    ).fetchone()[0]), "2026-10-02")
                    self.assertEqual(store.conn.execute(
                        "SELECT count(*) FROM historical_work_events WHERE work_id='dream_md_ok' AND event='surfaced'"
                    ).fetchone()[0], 1)

                # Empty-candidate receipt (no dream_id) still records dream_morning_day for a new day.
                chat_features.delivered(self.settings.database, "w-md", {
                    "dream_morning_day": "2026-10-03", "round": 3,
                })
                with Store(self.settings.database, read_only=True) as store:
                    self.assertEqual(json.loads(store.conn.execute(
                        "SELECT value_json FROM background_state WHERE name='dream_morning_day'"
                    ).fetchone()[0]), "2026-10-03")

    def test_systematic_closures_block_inactive_edits_and_revision_inbox_leaks(self):
        from serein.compat.narrative_review import review_revision
        from serein.compat.narratives import Narratives, RevisionInbox, narrative_transaction
        from serein.compat.revision_materials import read_materials
        from serein.core.store import Conflict
        from serein.core.writer import Writer

        self.create_scene("scene_sys_aff", DERIVED, [(FIRST, "original", CANARY)])
        self.create_scene("scene_sys_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        ev_store = Events(self.settings.database)
        ev_aff = ev_store.settle("sys-ev-aff", [{
            "type": "event", "title": "Sys Aff Event", "body": DERIVED, "recallable": True,
            "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "original",
                             "role": "user", "created_at": "2026-10-01T04:00:00Z",
                             "content": CANARY, "binding_method": "archive_pipeline"}],
        }])["items"][0]["item_id"]
        with Store(self.settings.database) as store:
            store.create("narr_sys_ok", "narrative", "Active Roll", "# Active Roll\n\n## 第一人称叙事\n\n" + UNAFFECTED,
                         metadata={"legacy_registry": {"narrative_id": "narr_sys_ok", "title": "Active Roll",
                                                       "arc_key": "arc:sys-ok", "revision": 1, "lifecycle": "active"}})
            store.conn.execute(
                "INSERT INTO narrative_proposals VALUES (?,?,?,?,?)",
                ("rev_prop_aff", "serein-live", "narr_sys_ok", "pending", encode({
                    "proposal_id": "rev_prop_aff", "narrative_id": "narr_sys_ok", "status": "pending",
                    "proposal_kind": "revision_hint", "source_type": "event", "source_id": ev_aff,
                    "source_event_ids": [ev_aff], "source_excerpt": DERIVED, "created_at": "2026-10-02T05:00:00Z",
                })),
            )
            store.conn.execute(
                "INSERT INTO narrative_proposals VALUES (?,?,?,?,?)",
                ("rev_prop_ok", "serein-live", "narr_sys_ok", "pending", encode({
                    "proposal_id": "rev_prop_ok", "narrative_id": "narr_sys_ok", "status": "pending",
                    "proposal_kind": "revision_hint", "source_type": "scene", "source_id": "scene_sys_ok",
                    "source_scene_ids": ["scene_sys_ok"], "source_excerpt": UNAFFECTED, "created_at": "2026-10-02T01:00:00Z",
                })),
            )

        scene_before = Scenes(self.settings.database).read("scene_sys_aff")
        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-sys-hide").status_code, 200)

        # Writer & Scenes reject inactive edits/binds/unbinds.
        with Writer(self.settings.database) as writer:
            with self.assertRaises(Conflict):
                writer.execute("op-w-edit", "save", {"kind": "scene", "document_id": "scene_sys_aff",
                                                     "expected_revision": 1, "title": "X", "body_md": "Y"})
            with self.assertRaises(Conflict):
                writer.execute("op-w-state", "state", {"document_id": "scene_sys_aff",
                                                       "expected_revision": 1, "lifecycle": "archived"})
        self.assertEqual(Scenes(self.settings.database).edit("scene_sys_aff", scene_before["metadata"]["updated_at"], title="X")["status"], "not_found")
        with self.assertRaises(ValueError):
            Scenes(self.settings.database).bind("scene_sys_aff", [])

        # RevisionInbox.list, read_materials, and review_revision hide/block proposals referencing inactive Event
        # while retaining underlying row in narrative_proposals for hide.
        inb_resp = client.get("/api/narrative-revision-inbox?status=pending&limit=1", headers=AUTH)
        self.assertEqual(inb_resp.status_code, 200)
        self.assertEqual([it["proposal_id"] for it in inb_resp.json()["items"]], ["rev_prop_ok"])
        self.assertNotIn(DERIVED, inb_resp.text)
        self.assertEqual(read_materials(self.settings.database, "rev_prop_aff")["status"], "not_found")
        with narrative_transaction(self.settings.database, write=True) as rolls:
            self.assertEqual(review_revision(rolls, "rev_prop_aff", action="dismiss")["status"], "not_found")
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNotNone(store.conn.execute("SELECT 1 FROM narrative_proposals WHERE id='rev_prop_aff'").fetchone())

        # FactEventStore write operations reject inactive Event.
        with self.assertRaises(ValueError):
            ev_store.set_status(ev_aff, "archived")
        with self.assertRaises(ValueError):
            ev_store.delete(ev_aff)
        self.assertEqual(ev_store.mark_injected([ev_aff])["updated"], 0)

    def test_link_scene_and_replace_for_anchor_block_concurrent_hide_supersede_and_privacy_delete(self):
        import asyncio
        from serein.compat.background import SceneReader, germany_config
        from serein.compat.germany.scene_linker import SceneEdgeProposalStore, SceneLinker

        for action in ("hide", "supersede", "privacy_delete"):
            with self.subTest(action=action):
                self.setUp()
                secret_quote = f"Unique verbatim {action} secret {DERIVED}"
                other_quote = f"Unique verbatim active quote {UNAFFECTED}"
                with Store(self.settings.database) as store:
                    for key, body, originals in (
                        ("scene_race_a", secret_quote, [(FIRST, "original", CANARY)]),
                        ("scene_race_b", other_quote, [("v4:elsewhere", "independent", UNAFFECTED)]),
                        ("scene_race_c", "Third active scene quote for baseline.", [("v4:elsewhere", "independent", UNAFFECTED)]),
                    ):
                        store.create(key, "scene", body[:40], body, metadata={
                            "object_kind": "scene", "memory_value_source": "authored_scene",
                            "scene_cues": [body[:40]], "date": "2026-10-01",
                        })
                        for source, event, text in originals:
                            sid = store.add_source(encode([source, "window", event]), text,
                                                   metadata={"source_system": source, "message_id": event})
                            store.bind(key, sid, metadata={"snapshot": text})

                cfg = germany_config(self.settings)
                cfg["scene_linker"] = {"enabled": True, "auto_enabled": True, "models": [{"name": "fake", "model": "fake"}]}
                pstore = SceneEdgeProposalStore(cfg)
                reader = SceneReader(self.settings.database)
                sc_map = {s["id"]: s for s in asyncio.run(reader.list_all(include_archive=True))}

                # Seed an existing automatic pending proposal on anchor scene_race_a to verify it is NOT superseded on reject.
                existing_rows = pstore.replace_for_anchor(
                    sc_map["scene_race_a"],
                    {"scene_race_c": sc_map["scene_race_c"]},
                    [{
                        "candidate_scene_id": "scene_race_c",
                        "source_scene_id": "scene_race_a",
                        "target_scene_id": "scene_race_c",
                        "relation_type": "continues",
                        "directionality": "directed",
                        "confidence": 0.85,
                        "reason": "Seed automatic proposal",
                        "source_evidence": secret_quote,
                        "target_evidence": "Third active scene quote for baseline.",
                    }],
                    model="fake",
                )
                self.assertEqual(len(existing_rows), 1)
                seed_proposal_id = existing_rows[0]["proposal_id"]

                linker = SceneLinker(cfg, clients={"fake": object()})
                client = self.client()
                receipt_box = []

                async def fake_provider(_provider, _payload):
                    # Lifecycle mutation commits while link_scene is awaiting the provider.
                    resp = self.post(client, action, operation_id=f"op-race-{action}")
                    self.assertEqual(resp.status_code, 200)
                    receipt_box.append(resp.json())
                    return {
                        "edges": [{
                            "candidate_scene_id": "scene_race_b",
                            "relation_type": "continues",
                            "orientation": "new_to_candidate",
                            "confidence": 0.93,
                            "reason": f"Causal quote {action}",
                            "new_scene_evidence": secret_quote,
                            "candidate_scene_evidence": other_quote,
                        }]
                    }

                with patch.object(linker, "_call_provider", side_effect=fake_provider):
                    res = asyncio.run(linker.link_scene("scene_race_a", reader))

                self.assertEqual(res["status"], "skipped")
                self.assertEqual(res["reason"], "scene_lifecycle_inactive")
                self.assertEqual(res["proposal_count"], 0)
                self.assertEqual(res["proposal_ids"], [])

                with closing(sqlite3.connect(self.settings.database)) as conn:
                    conn.row_factory = sqlite3.Row
                    rows = conn.execute("SELECT proposal_id, status, target_scene_id FROM scene_edge_proposals").fetchall()
                    proj = conn.execute("SELECT id, status, target_scene_id FROM scene_proposals").fetchall()

                if action == "privacy_delete":
                    self.assertEqual(rows, [])
                    self.assertEqual(proj, [])
                    self.assertNotIn(DERIVED.encode(), self.settings.database.read_bytes())
                    self.assertNotIn(CANARY.encode(), self.settings.database.read_bytes())
                    backup = client.get("/v1/export/backup", headers=AUTH)
                    self.assertEqual(backup.status_code, 200)
                    self.assertNotIn(DERIVED.encode(), backup.content)
                    self.assertTrue(receipt_box[0]["tombstone_id"].startswith("tombstone_"))
                else:
                    # Hide/supersede: old seed proposal stays pending, and NO new proposal for scene_race_b was created.
                    self.assertEqual([(r["proposal_id"], r["status"], r["target_scene_id"]) for r in rows],
                                     [(seed_proposal_id, "pending", "scene_race_c")])
                    self.assertEqual([(r["id"], r["status"], r["target_scene_id"]) for r in proj],
                                     [(seed_proposal_id, "pending", "scene_race_c")])

                # Active-active link_scene still works normally.
                async def active_provider(_provider, _payload):
                    return {
                        "edges": [{
                            "candidate_scene_id": "scene_race_c",
                            "relation_type": "continues",
                            "orientation": "new_to_candidate",
                            "confidence": 0.9,
                            "reason": "Active link works",
                            "new_scene_evidence": other_quote,
                            "candidate_scene_evidence": "Third active scene quote for baseline.",
                        }]
                    }

                with patch.object(linker, "_call_provider", side_effect=active_provider):
                    ok_res = asyncio.run(linker.link_scene("scene_race_b", reader))
                self.assertEqual(ok_res["status"], "proposed")
                self.assertEqual(ok_res["proposal_count"], 1)

    def test_scene_job_failures_retry_and_worker_exclude_inactive_scenes(self):
        import asyncio
        from serein.compat.background import germany_config
        from serein.compat.germany.scene_linker import SceneLinker
        from serein.compat.jobs import retry_scene_job, scene_job_failures, update_scene_jobs

        self.create_scene("scene_job_hid", f"Title Hidden {DERIVED}", [(FIRST, "original", CANARY)])
        self.create_scene("scene_job_act", f"Title Active {UNAFFECTED}", [("v4:elsewhere", "independent", UNAFFECTED)])

        # Mark both scenes as failed relation jobs (triggers already populated scene_jobs).
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            for sid, att in (("scene_job_hid", "att-hid"), ("scene_job_act", "att-act")):
                seq = store.conn.execute("SELECT MAX(sequence) FROM scene_jobs WHERE scene_id=?", (sid,)).fetchone()[0]
                store.conn.execute(
                    "INSERT INTO background_state VALUES (?,?)",
                    ("scene-job:" + sid, encode({
                        "scene_id": sid, "through_sequence": seq, "attempt_id": att,
                        "status": "failed", "error": "synthetic failure",
                    })),
                )

        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-job-hide").status_code, 200)

        # failed_jobs on both default and status=error excludes hidden Scene and returns active Scene.
        self.assertEqual([j["scene_id"] for j in scene_job_failures(self.settings)], ["scene_job_act"])
        for url in ("/api/scene-edge-proposals", "/api/scene-edge-proposals?status=error"):
            resp = client.get(url, headers=AUTH)
            self.assertEqual(resp.status_code, 200)
            self.assertNotIn(DERIVED, resp.text)
            self.assertNotIn("scene_job_hid", resp.text)
            self.assertEqual([j["scene_id"] for j in resp.json()["failed_jobs"]], ["scene_job_act"])

        # retry_scene_job rejects inactive Scene without mutating background_state.
        with Store(self.settings.database, read_only=True) as store:
            before = store.conn.execute("SELECT value_json FROM background_state WHERE name='scene-job:scene_job_hid'").fetchone()[0]
        retry_bad = retry_scene_job(self.settings, "scene_job_hid", "att-hid")
        self.assertEqual(retry_bad["status"], "conflict")
        with Store(self.settings.database, read_only=True) as store:
            after = store.conn.execute("SELECT value_json FROM background_state WHERE name='scene-job:scene_job_hid'").fetchone()[0]
        self.assertEqual(before, after)

        # Enqueue a fresh sequence on hidden Scene and verify worker skips it without calling provider.
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute("INSERT INTO scene_jobs(scene_id) VALUES ('scene_job_hid')")
        self.assertEqual(retry_scene_job(self.settings, "scene_job_act", "att-act")["status"], "queued")

        cfg = germany_config(self.settings)
        cfg["scene_linker"] = {"enabled": True, "auto_enabled": True}
        linker = SceneLinker(cfg)
        called = []

        async def fake_link(scene_id, *_args):
            called.append(scene_id)
            return {"status": "no_edges"}

        with patch.object(linker, "link_scene", side_effect=fake_link):
            asyncio.run(update_scene_jobs(self.settings, linker))
        self.assertEqual(called, ["scene_job_act"])

        # privacy_delete still removes scene_jobs and background_state for the hidden Scene.
        self.assertEqual(self.post(client, "privacy_delete", operation_id="op-job-pd").status_code, 200)
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNone(store.conn.execute("SELECT 1 FROM scene_jobs WHERE scene_id='scene_job_hid'").fetchone())
            self.assertIsNone(store.conn.execute("SELECT 1 FROM background_state WHERE name='scene-job:scene_job_hid'").fetchone())

    def test_scout_apply_arc_candidates_blocks_inactive_sources(self):
        from serein.compat.scout import Scout

        self.create_scene("scene_sc_hid", DERIVED, [(FIRST, "original", CANARY)])
        self.create_scene("scene_sc_ok1", "Active scout scene one", [("v4:elsewhere", "independent", UNAFFECTED)])
        self.create_scene("scene_sc_ok2", "Active scout scene two", [("v4:elsewhere", "independent", UNAFFECTED)])

        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-sc-hide").status_code, 200)

        scout = Scout(self.settings)
        changes = scout.apply_arc_candidates(
            [
                {"title": "BlockedArc", "reason": DERIVED, "source_scene_ids": ["scene_sc_hid", "scene_sc_ok1"], "source_event_ids": [], "source_diary_ids": []},
                {"title": "AllowedArc", "reason": "Active pair", "source_scene_ids": ["scene_sc_ok1", "scene_sc_ok2"], "source_event_ids": [], "source_diary_ids": []},
            ],
            model="test-scout",
        )
        self.assertEqual(len(changes), 1)
        self.assertEqual(changes[0]["material_ids"]["scene"], ["scene_sc_ok1", "scene_sc_ok2"])

        rolls_resp = client.get("/api/narrative-rolls", headers=AUTH)
        self.assertEqual(rolls_resp.status_code, 200)
        titles = [item["title"] for item in rolls_resp.json()["items"]]
        self.assertEqual(titles, ["AllowedArc"])
        self.assertNotIn("BlockedArc", rolls_resp.text)
        self.assertNotIn(DERIVED, rolls_resp.text)

    def test_fact_event_write_many_rejects_inactive_supersedes_for_facts_and_events(self):
        ev_store = Events(self.settings.database)
        ref_target = {
            "source_system": FIRST, "session_id": "window", "message_id": "original",
            "role": "user", "created_at": "2026-10-01T04:00:00Z",
            "content": CANARY, "binding_method": "archive_pipeline",
        }
        ref_other = {
            "source_system": "v4:elsewhere", "session_id": "window", "message_id": "independent",
            "role": "user", "created_at": "2026-10-01T05:00:00Z",
            "content": UNAFFECTED, "binding_method": "archive_pipeline",
        }
        ref_repl = {
            "source_system": FIRST, "session_id": "window", "message_id": "replacement",
            "role": "user", "created_at": "2026-10-01T06:00:00Z",
            "content": "The replacement stays available.", "binding_method": "archive_pipeline",
        }
        seeded = ev_store.write_many([
            {"type": "fact", "body": f"Fact hidden {DERIVED}", "source_refs": [ref_target]},
            {"type": "event", "title": "EvHidden", "body": f"Event hidden {DERIVED}", "source_refs": [ref_target]},
            {"type": "fact", "body": f"Fact active {UNAFFECTED}", "source_refs": [ref_other]},
        ])
        fact_hid, ev_hid, fact_act = [i["item_id"] for i in seeded["items"]]

        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-fe-hide").status_code, 200)

        # Mixed batch: inactive Fact & Event supersedes + hidden source_ref are rejected, while active Fact supersede succeeds.
        resp = client.post(
            "/api/fact-events/batch",
            headers=AUTH,
            json={
                "items": [
                    {"type": "fact", "body": "Try supersede hidden fact", "supersedes_item_id": fact_hid, "source_refs": [ref_repl]},
                    {"type": "event", "title": "TryEv", "body": "Try supersede hidden event", "supersedes_item_id": ev_hid, "source_refs": [ref_repl]},
                    {"type": "fact", "body": "Try bind hidden raw", "source_refs": [ref_target]},
                    {"type": "fact", "body": "Valid supersede active fact", "supersedes_item_id": fact_act, "source_refs": [ref_repl]},
                ]
            },
        )
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["inserted"], 1)
        self.assertEqual(data["rejected"], 3)
        self.assertEqual(data["items"][0]["status"], "rejected")
        self.assertEqual(data["items"][1]["status"], "rejected")
        self.assertEqual(data["items"][2]["status"], "rejected")
        self.assertEqual(data["items"][3]["status"], "inserted")

        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT status FROM fact_events WHERE item_id=?", (fact_hid,)).fetchone()[0], "active")
            self.assertEqual(store.conn.execute("SELECT status FROM fact_events WHERE item_id=?", (ev_hid,)).fetchone()[0], "active")
            self.assertEqual(store.conn.execute("SELECT status FROM fact_events WHERE item_id=?", (fact_act,)).fetchone()[0], "superseded")

    def test_async_dream_generation_and_tagging_recheck_lifecycle(self):
        import asyncio
        from datetime import datetime, timedelta, timezone
        from serein.compat.background import DreamMaterialReader
        from serein.compat.dreams import Dreams
        from serein.import_tagging import tag_one

        self.create_scene("scene_dr_race", DERIVED, [(FIRST, "original", CANARY)])
        self.create_scene("scene_dr_ok", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])

        # 1. Dream generation: source Scene becomes privacy-deleted while _call_dream_model is awaiting.
        dreams = Dreams(self.settings)
        dreams.enabled = True
        dreams.client = object()
        dreams.min_material_count = 1
        client = self.client()

        async def fake_dream_model(_payload):
            self.assertEqual(self.post(client, "privacy_delete", operation_id="op-dr-race").status_code, 200)
            return f"Dream referencing {DERIVED}"

        with patch.object(dreams, "_call_dream_model", side_effect=fake_dream_model):
            dr_res = asyncio.run(dreams.generate(
                DreamMaterialReader(self.settings.database),
                now=datetime.now(timezone.utc) + timedelta(minutes=1),
                force=True,
            ))
        self.assertEqual(dr_res["status"], "skipped")
        self.assertEqual(dr_res["reason"], "source_lifecycle_inactive")
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT count(*) FROM historical_works WHERE kind='dream'").fetchone()[0], 0)
            self.assertEqual(store.conn.execute("SELECT count(*) FROM historical_work_events WHERE event='generated'").fetchone()[0], 0)

        # 2. Background import_tagging: hides doc before commit -> must not revise hidden document.
        self.create_scene("scene_tag_race", "Tagging body", [("v4:elsewhere", "independent", UNAFFECTED)])
        with Store(self.settings.database) as store:
            rev_before = store.read("scene_tag_race")["revision"]
            from serein.tagging_entities import snapshot
            _, stamp = snapshot(store, store.read("scene_tag_race"))
        job = {"document_id": "scene_tag_race", "body_hash": stamp, "attempts": 0}

        async def fake_complete(_model, _req):
            # Mark scene_tag_race inactive while tagging model call is in flight.
            self.assertEqual(self.post(client, "hide", operation_id="op-tag-hide",
                                       source="v4:elsewhere", source_event_id="independent", raw_id=self.other).status_code, 200)
            return {"choices": [{"message": {"content": '{"domain":"general","entities":[]}'}}]}

        with patch("serein.import_tagging.task_model", return_value={"model": "fake"}), \
             patch("serein.model_runtime.complete", side_effect=fake_complete):
            asyncio.run(tag_one(self.settings.database, job))
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.read("scene_tag_race")["revision"], rev_before)

    def test_dream_vectors_index_lock_blocks_concurrent_hide_supersede_and_privacy_delete(self):
        import asyncio
        from contextlib import closing
        from datetime import datetime, timezone
        from serein.compat.dream_vectors import DreamVectors
        from serein.compat.dreams import Dreams
        from serein.source_lifecycle import record as record_lifecycle

        for action in ("hide", "supersede", "privacy_delete"):
            with self.subTest(action=action):
                sub = self.root / f"dv_race_{action}"
                sub.mkdir()
                settings = Settings(sub / "main.db", sub / "search.db", writable=True,
                                    source_lifecycle=True, embedding={"endpoint": "http://127.0.0.1:9", "model": "fake-emb"})
                initialize(settings)
                archive = raw_archive(settings)
                raw_target = archive.ingest([{"source_event_id": "dv-orig", "source": FIRST, "text": CANARY,
                                              "role": "user", "session_id": "window"}])["items"][0]["id"]
                raw_repl = archive.ingest([{"source_event_id": "dv-repl", "source": FIRST, "text": "clean replacement",
                                            "role": "user", "session_id": "window"}])["items"][0]["id"]
                raw_other = archive.ingest([{"source_event_id": "dv-other", "source": "v4:elsewhere", "text": UNAFFECTED,
                                             "role": "user", "session_id": "window"}])["items"][0]["id"]

                with Store(settings.database) as store:
                    store.create("scene_dv_t", "scene", "Target", DERIVED, metadata={"scene_cues": [DERIVED]})
                    sid_t = store.add_source(encode([FIRST, "window", "dv-orig"]), CANARY,
                                             metadata={"source_system": FIRST, "message_id": "dv-orig", "raw_id": raw_target})
                    store.bind("scene_dv_t", sid_t)
                    store.create("scene_dv_o", "scene", "Other", UNAFFECTED, metadata={"scene_cues": [UNAFFECTED]})
                    sid_o = store.add_source(encode(["v4:elsewhere", "window", "dv-other"]), UNAFFECTED,
                                             metadata={"source_system": "v4:elsewhere", "message_id": "dv-other", "raw_id": raw_other})
                    store.bind("scene_dv_o", sid_o)
                refresh_index(settings.database, settings.index, ["scene_dv_t", "scene_dv_o"])

                # Seed two dreams: one bound to target scene, one unrelated active dream.
                target_dream_id = f"dream_target_{action}_unique"
                other_dream_id = f"dream_other_{action}_unique"
                stamp = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc).isoformat(timespec="seconds")
                with Store(settings.database) as store, store.transaction(immediate=True):
                    Dreams.save_record(store, {
                        "dream_id": target_dream_id, "generated_at": stamp, "local_date": "2026-10-01",
                        "ai_name": "AI", "dream_model": "fake", "core_affect": {"valence": 0.5, "arousal": 0.3},
                        "recall_cues": ["雨夜秘密线索", "窗边灯光"], "source_bucket_ids": ["scene_dv_t"],
                        "material_count": 1, "surfaced": False, "surfaced_at": None,
                    }, f"Target dream {DERIVED}")
                    Dreams.save_record(store, {
                        "dream_id": other_dream_id, "generated_at": stamp, "local_date": "2026-10-01",
                        "ai_name": "AI", "dream_model": "fake", "core_affect": {"valence": 0.5, "arousal": 0.3},
                        "recall_cues": ["无关活跃线索", "晴天午后"], "source_bucket_ids": ["scene_dv_o"],
                        "material_count": 1, "surfaced": False, "surfaced_at": None,
                    }, f"Other dream {UNAFFECTED}")

                vectors = DreamVectors(settings)
                vectors.enabled = True
                unrelated_vec = [0.25, 0.75, 0.5]
                secret_vec = [0.912345, 0.123456, 0.654321]

                class FakeEmb:
                    profile = {"model": "fake-emb"}
                    def __init__(self, vec, hook=None):
                        self._vec = vec
                        self._hook = hook
                    def documents(self, _texts):
                        if self._hook:
                            self._hook()
                        return [self._vec]

                # Populate unrelated active dream vector first.
                with patch.object(vectors, "client", return_value=FakeEmb(unrelated_vec)):
                    self.assertEqual(asyncio.run(vectors.generate_and_store(other_dream_id, "无关活跃线索；晴天午后")), unrelated_vec)

                # Barrier: embedding completes, then concurrent lifecycle action runs before index write!
                async def run_race():
                    emb_done = asyncio.Event()
                    allow_write = asyncio.Event()
                    real_to_thread = asyncio.to_thread

                    async def paused_to_thread(fn, *args, **kwargs):
                        result = await real_to_thread(fn, *args, **kwargs)
                        emb_done.set()
                        await allow_write.wait()
                        return result

                    with patch.object(vectors, "client", return_value=FakeEmb(secret_vec)), \
                         patch("serein.compat.dream_vectors.asyncio.to_thread", side_effect=paused_to_thread):
                        task = asyncio.create_task(vectors.get_embedding(target_dream_id))
                        await asyncio.wait_for(emb_done.wait(), timeout=5)
                        req = {
                            "version": 1, "operation_id": f"op-dv-{action}", "action": action,
                            "source": FIRST, "source_event_id": "dv-orig", "raw_id": raw_target,
                        }
                        if action == "supersede":
                            req.update(replacement_source_event_id="dv-repl", replacement_raw_id=raw_repl)
                        receipt, replayed = record_lifecycle(settings, req)
                        self.assertFalse(replayed)
                        self.assertEqual(json.loads(receipt)["status"], "recorded")
                        allow_write.set()
                        return await task

                res = asyncio.run(run_race())
                self.assertIsNone(res)
                with closing(sqlite3.connect(settings.index)) as conn:
                    self.assertIsNone(conn.execute("SELECT 1 FROM dream_vectors WHERE id=?", (target_dream_id,)).fetchone())
                    kept = conn.execute("SELECT vector_json FROM dream_vectors WHERE id=?", (other_dream_id,)).fetchone()
                    self.assertIsNotNone(kept)
                    self.assertEqual(json.loads(kept[0]), unrelated_vec)
                if action == "privacy_delete":
                    raw_bytes = settings.index.read_bytes()
                    self.assertNotIn(target_dream_id.encode("utf-8"), raw_bytes)
                    self.assertNotIn(b"0.912345", raw_bytes)

    def test_dream_vectors_get_embedding_handles_missing_and_inactive_states(self):
        import asyncio
        from contextlib import closing
        from datetime import datetime, timezone
        from serein.compat.dream_vectors import DreamVectors
        from serein.compat.dreams import Dreams

        self.create_scene("scene_dv_get", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        dream_id = "dream_get_embedding_cases"
        stamp = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc).isoformat(timespec="seconds")
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            Dreams.save_record(store, {
                "dream_id": dream_id, "generated_at": stamp, "local_date": "2026-10-01",
                "ai_name": "AI", "dream_model": "fake", "core_affect": {"valence": 0.5, "arousal": 0.3},
                "recall_cues": ["清晰梦境线索", "第二条线索"], "source_bucket_ids": ["scene_dv_get"],
                "material_count": 1, "surfaced": False, "surfaced_at": None,
            }, f"Active dream {UNAFFECTED}")

        missing_index = self.root / "does_not_exist.db"
        settings_missing = replace(self.settings, index=missing_index,
                                   embedding={"endpoint": "http://127.0.0.1:9", "model": "fake-emb"})
        dv = DreamVectors(settings_missing)
        dv.enabled = True

        calls = []
        class CountingEmb:
            profile = {"model": "fake-emb"}
            def documents(self, texts):
                calls.append(texts)
                return [[0.3, 0.4, 0.5]]

        # 1. Index file does not exist + generate_and_store returns None -> returns None without error or creating file.
        with patch.object(dv, "client", return_value=CountingEmb()), \
             patch.object(dv, "generate_and_store", return_value=None):
            self.assertIsNone(asyncio.run(dv.get_embedding(dream_id)))
        self.assertFalse(missing_index.exists())

        # 2. Index file exists, dream_vectors table does not exist + generate_and_store returns None -> returns None.
        with closing(sqlite3.connect(missing_index)) as conn:
            conn.execute("CREATE TABLE unrelated(x INTEGER)")
            conn.commit()
        with patch.object(dv, "client", return_value=CountingEmb()), \
             patch.object(dv, "generate_and_store", return_value=None):
            self.assertIsNone(asyncio.run(dv.get_embedding(dream_id)))

        # 3. dream_vectors table exists, target row missing + generate_and_store returns truthy without writing -> None.
        with closing(sqlite3.connect(missing_index)) as conn:
            conn.execute("CREATE TABLE dream_vectors(id TEXT PRIMARY KEY,stamp TEXT NOT NULL,vector_json TEXT NOT NULL)")
            conn.commit()
        with patch.object(dv, "client", return_value=CountingEmb()), \
             patch.object(dv, "generate_and_store", return_value=[0.3, 0.4, 0.5]):
            self.assertIsNone(asyncio.run(dv.get_embedding(dream_id)))

        # 4. Active first-time generation succeeds and caches; second call hits cache without model call.
        with patch.object(dv, "client", return_value=CountingEmb()):
            first = asyncio.run(dv.get_embedding(dream_id))
            second = asyncio.run(dv.get_embedding(dream_id))
        self.assertEqual(first, [0.3, 0.4, 0.5])
        self.assertEqual(second, [0.3, 0.4, 0.5])
        self.assertEqual(len(calls), 1)

        # 5. Real provider error is NOT swallowed.
        class FailingEmb:
            profile = {"model": "different-model"}
            def documents(self, _texts):
                raise RuntimeError("real_embedding_failure")
        with patch.object(dv, "client", return_value=FailingEmb()):
            with self.assertRaisesRegex(RuntimeError, "real_embedding_failure"):
                asyncio.run(dv.get_embedding(dream_id))

        # 6. Hidden dream returns None and _cue_score falls back cleanly to text score without crashing.
        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-dv-hide",
                                   source="v4:elsewhere", source_event_id="independent", raw_id=self.other).status_code, 200)
        with patch.object(dv, "client", return_value=CountingEmb()):
            self.assertIsNone(asyncio.run(dv.get_embedding(dream_id)))
            dreams_engine = Dreams(settings_missing)
            with Store(self.settings.database, read_only=True) as store:
                row = store.conn.execute("SELECT * FROM historical_works WHERE id=?", (dream_id,)).fetchone()
            score = asyncio.run(dreams_engine._cue_score(Dreams.record(row), "清晰梦境线索", [0.3, 0.4, 0.5], dv))
            self.assertGreaterEqual(score, 0.9)

    def test_arc_linking_releases_connection_before_await_and_rechecks_in_finish(self):
        import asyncio
        from serein import arc_linking
        from serein.compat.narratives import narrative_transaction
        from serein.source_lifecycle import record as record_lifecycle

        for action in ("hide", "supersede", "privacy_delete"):
            with self.subTest(action=action):
                sub = self.root / f"arc_wal_{action}"
                sub.mkdir()
                settings = Settings(sub / "main.db", sub / "search.db", writable=True, source_lifecycle=True)
                initialize(settings)
                with Store(settings.database) as store:
                    store.conn.execute("PRAGMA journal_mode=WAL")
                archive = raw_archive(settings)
                raw_t = archive.ingest([{"source_event_id": "al-orig", "source": FIRST, "text": CANARY,
                                         "role": "user", "session_id": "window"}])["items"][0]["id"]
                raw_r = archive.ingest([{"source_event_id": "al-repl", "source": FIRST, "text": "replacement clean",
                                         "role": "user", "session_id": "window"}])["items"][0]["id"]
                raw_ok = archive.ingest([{"source_event_id": "al-ok", "source": "v4:elsewhere", "text": UNAFFECTED,
                                          "role": "user", "session_id": "window"}])["items"][0]["id"]
                raw_s1 = archive.ingest([{"source_event_id": "al-s1", "source": "v4:elsewhere", "text": "seed one text",
                                          "role": "user", "session_id": "window"}])["items"][0]["id"]
                raw_s2 = archive.ingest([{"source_event_id": "al-s2", "source": "v4:elsewhere", "text": "seed two text",
                                          "role": "user", "session_id": "window"}])["items"][0]["id"]

                ev_store = Events(settings.database)
                seeded = ev_store.write_many([
                    {"type": "event", "title": "咖啡实验", "body": f"咖啡实验记录 {DERIVED}", "recallable": True,
                     "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "al-orig",
                                      "role": "user", "created_at": "2026-10-01T04:00:00Z", "content": CANARY, "binding_method": "test"}]},
                    {"type": "event", "title": "咖啡实验续篇", "body": f"继续咖啡实验 {UNAFFECTED}", "recallable": True,
                     "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "al-ok",
                                      "role": "user", "created_at": "2026-10-01T05:00:00Z", "content": UNAFFECTED, "binding_method": "test"}]},
                    {"type": "event", "title": "种子一", "body": "种子事件一", "recallable": True,
                     "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "al-s1",
                                      "role": "user", "created_at": "2026-10-01T02:00:00Z", "content": "seed one text", "binding_method": "test"}]},
                    {"type": "event", "title": "种子二", "body": "种子事件二", "recallable": True,
                     "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "al-s2",
                                      "role": "user", "created_at": "2026-10-01T03:00:00Z", "content": "seed two text", "binding_method": "test"}]},
                ])
                ev_target, ev_active, ev_s1, ev_s2 = [i["item_id"] for i in seeded["items"]]
                with narrative_transaction(settings.database, write=True) as rolls:
                    pub = rolls.publish(
                        narrative_id="narrative_coffee_wal", expected_revision=0, title="咖啡实验",
                        document=f"# 咖啡实验\n\n## 第一人称叙事\n\n## 来源账\n\n- event:{ev_s1}\n- event:{ev_s2}\n",
                        arc_key="arc:coffee-wal", publication_status="collecting", query_cues=["咖啡实验"],
                        source_event_ids=[ev_s1, ev_s2],
                    )
                    self.assertEqual(pub["status"], "created")
                arc_linking.initialize(settings.database)
                with Store(settings.database) as store, store.transaction(immediate=True):
                    arc_linking.enqueue(store.conn, ev_target, ev_store.read(ev_target)["fingerprint"])
                    arc_linking.enqueue(store.conn, ev_active, ev_store.read(ev_active)["fingerprint"])

                async def run_wal_race():
                    entered = asyncio.Event()
                    release = asyncio.Event()
                    async def slow_model(_payload):
                        entered.set()
                        await release.wait()
                        return {"action": "attach", "arc_key": "arc:coffee-wal", "reason": "direct match"}
                    task = asyncio.create_task(arc_linking.process(settings, invoke_model=slow_model))
                    await asyncio.wait_for(entered.wait(), timeout=5)
                    req = {
                        "version": 1, "operation_id": f"op-al-{action}", "action": action,
                        "source": FIRST, "source_event_id": "al-orig", "raw_id": raw_t,
                    }
                    if action == "supersede":
                        req.update(replacement_source_event_id="al-repl", replacement_raw_id=raw_r)
                    # Must succeed on WAL DB with ZERO database-is-locked error!
                    receipt, _ = record_lifecycle(settings, req)
                    self.assertEqual(json.loads(receipt)["status"], "recorded")
                    release.set()
                    first_res = await task
                    async def ok_model(_payload):
                        return {"action": "attach", "arc_key": "arc:coffee-wal", "reason": "active match"}
                    second_res = await arc_linking.process(settings, invoke_model=ok_model)
                    return first_res, second_res

                first_res, second_res = asyncio.run(run_wal_race())
                self.assertEqual(first_res["status"], "unchanged")
                self.assertEqual(second_res["status"], "linked")
                self.assertEqual(second_res["event_id"], ev_active)
                with Store(settings.database, read_only=True) as store:
                    self.assertIsNone(store.conn.execute("SELECT 1 FROM fact_event_arc_links WHERE event_id=?", (ev_target,)).fetchone())
                    self.assertIsNone(store.conn.execute("SELECT 1 FROM event_arc_links WHERE event_id=?", (ev_target,)).fetchone())
                    self.assertIsNotNone(store.conn.execute("SELECT 1 FROM fact_event_arc_links WHERE event_id=?", (ev_active,)).fetchone())

        # Target Arc becomes lifecycle-inactive while active Event awaits model -> unchanged, no link, no error.
        sub_arc = self.root / "arc_target_inactive"
        sub_arc.mkdir()
        st_arc = Settings(sub_arc / "main.db", sub_arc / "search.db", writable=True, source_lifecycle=True)
        initialize(st_arc)
        arch_arc = raw_archive(st_arc)
        raw_ev_act = arch_arc.ingest([{"source_event_id": "at-ev", "source": "v4:elsewhere", "text": UNAFFECTED,
                                       "role": "user", "session_id": "window"}])["items"][0]["id"]
        raw_arc_s1 = arch_arc.ingest([{"source_event_id": "at-s1", "source": FIRST, "text": CANARY,
                                       "role": "user", "session_id": "window"}])["items"][0]["id"]
        raw_arc_s2 = arch_arc.ingest([{"source_event_id": "at-s2", "source": "v4:elsewhere", "text": "seed two",
                                       "role": "user", "session_id": "window"}])["items"][0]["id"]
        evs_arc = Events(st_arc.database)
        items_arc = evs_arc.write_many([
            {"type": "event", "title": "咖啡实验", "body": f"活跃咖啡实验 {UNAFFECTED}", "recallable": True,
             "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "at-ev",
                              "role": "user", "created_at": "2026-10-01T04:00:00Z", "content": UNAFFECTED, "binding_method": "test"}]},
            {"type": "event", "title": "种子一", "body": f"种子一 {DERIVED}", "recallable": True,
             "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "at-s1",
                              "role": "user", "created_at": "2026-10-01T02:00:00Z", "content": CANARY, "binding_method": "test"}]},
            {"type": "event", "title": "种子二", "body": "种子二", "recallable": True,
             "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "at-s2",
                              "role": "user", "created_at": "2026-10-01T03:00:00Z", "content": "seed two", "binding_method": "test"}]},
        ])
        ev_act_id, s1_id, s2_id = [i["item_id"] for i in items_arc["items"]]
        with narrative_transaction(st_arc.database, write=True) as rolls:
            self.assertEqual(rolls.publish(
                narrative_id="narrative_arc_victim", expected_revision=0, title="咖啡实验",
                document=f"# 咖啡实验\n\n## 第一人称叙事\n\n## 来源账\n\n- event:{s1_id}\n- event:{s2_id}\n",
                arc_key="arc:victim", publication_status="collecting", query_cues=["咖啡实验"],
                source_event_ids=[s1_id, s2_id],
            )["status"], "created")
        arc_linking.initialize(st_arc.database)
        with Store(st_arc.database) as store, store.transaction(immediate=True):
            arc_linking.enqueue(store.conn, ev_act_id, evs_arc.read(ev_act_id)["fingerprint"])

        async def run_arc_victim():
            entered = asyncio.Event()
            release = asyncio.Event()
            async def slow_model(_payload):
                entered.set()
                await release.wait()
                return {"action": "attach", "arc_key": "arc:victim", "reason": "match"}
            task = asyncio.create_task(arc_linking.process(st_arc, invoke_model=slow_model))
            await asyncio.wait_for(entered.wait(), timeout=5)
            record_lifecycle(st_arc, {"version": 1, "operation_id": "op-arc-victim-hide", "action": "hide",
                                      "source": FIRST, "source_event_id": "at-s1", "raw_id": raw_arc_s1})
            release.set()
            return await task

        victim_res = asyncio.run(run_arc_victim())
        self.assertEqual(victim_res["status"], "unchanged")
        with Store(st_arc.database, read_only=True) as store:
            self.assertIsNone(store.conn.execute("SELECT 1 FROM fact_event_arc_links WHERE event_id=?", (ev_act_id,)).fetchone())
            qrow = store.conn.execute("SELECT status, candidate_json FROM pipeline_arc_links WHERE event_id=?", (ev_act_id,)).fetchone()
            self.assertEqual(qrow["status"], "pending")
            self.assertEqual(qrow["candidate_json"], "[]")

    def test_scene_jobs_distinguishes_candidate_inactive_anchor_inactive_and_real_error(self):
        import asyncio
        from serein.compat.germany.scene_linker import SceneLinker
        from serein.compat.jobs import _update_scene_jobs, scene_job_failures

        def create_authored_scene(key, body, source, event, text):
            with Store(self.settings.database) as store, store.transaction(immediate=True):
                store.create(
                    key, "scene", key, body,
                    metadata={"object_kind": "scene", "memory_value_source": "authored_scene",
                              "scene_status": "active", "active": True, "scene_cues": [body]},
                )
                sid = store.add_source(encode([source, "window", event]), text,
                                       metadata={"source_system": source, "message_id": event})
                store.bind(key, sid, metadata={"snapshot": text})

        create_authored_scene("scene_sj_anchor", f"Anchor scene verbatim content {UNAFFECTED}.",
                              "v4:elsewhere", "independent", UNAFFECTED)
        create_authored_scene("scene_sj_cand1", f"Candidate one verbatim content {DERIVED}.",
                              FIRST, "original", CANARY)
        create_authored_scene("scene_sj_cand2", "Candidate two verbatim content clean.",
                              FIRST, "replacement", "The replacement stays available.")
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute("DELETE FROM scene_jobs WHERE scene_id!='scene_sj_anchor'")

        client = self.client()

        # 1. Multi-candidate with 1 candidate becoming inactive during provider call:
        #    active anchor must NOT remain interrupted or appear in failed_jobs, and must not tight-loop.
        async def run_candidate_inactive():
            entered = asyncio.Event()
            release = asyncio.Event()
            call_count = 0

            class CandidateRaceLinker(SceneLinker):
                async def _call_provider(self, provider, payload):
                    nonlocal call_count
                    call_count += 1
                    entered.set()
                    await release.wait()
                    return {
                        "edges": [
                            {
                                "candidate_scene_id": "scene_sj_cand1",
                                "relation_type": "continues",
                                "orientation": "new_to_candidate",
                                "confidence": 0.9,
                                "reason": "first edge",
                                "new_scene_evidence": "Anchor scene verbatim",
                                "candidate_scene_evidence": "Candidate one verbatim",
                            },
                            {
                                "candidate_scene_id": "scene_sj_cand2",
                                "relation_type": "continues",
                                "orientation": "new_to_candidate",
                                "confidence": 0.85,
                                "reason": "second edge",
                                "new_scene_evidence": "Anchor scene verbatim",
                                "candidate_scene_evidence": "Candidate two verbatim",
                            },
                        ]
                    }

            linker = CandidateRaceLinker(
                {
                    "serein_database": str(self.settings.database),
                    "scene_linker": {"enabled": True, "auto_enabled": True,
                                     "models": [{"name": "fake", "model": "m", "enabled": True}]},
                },
                clients={"fake": object()},
            )
            task = asyncio.create_task(_update_scene_jobs(self.settings, linker))
            await asyncio.wait_for(entered.wait(), timeout=5)
            self.assertEqual(self.post(client, "hide", operation_id="op-sj-cand-hide").status_code, 200)
            release.set()
            res1 = await task
            res2 = await _update_scene_jobs(self.settings, linker)
            return res1, res2, call_count

        res1, res2, calls = asyncio.run(run_candidate_inactive())
        self.assertEqual(res1["failed"], 0)
        self.assertEqual(res2, {"status": "current", "failed": 0})
        self.assertEqual(calls, 1)
        self.assertEqual(scene_job_failures(self.settings), [])
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(store.conn.execute("SELECT COUNT(*) FROM scene_jobs WHERE scene_id='scene_sj_anchor'").fetchone()[0], 0)
            saved = json.loads(store.conn.execute("SELECT value_json FROM background_state WHERE name='scene-job:scene_sj_anchor'").fetchone()[0])
            self.assertEqual(saved["status"], "skipped")
            self.assertEqual(saved["reason"], "candidate_lifecycle_inactive")
            self.assertEqual(saved["error"], "")

        # 2. Active-active normal completion succeeds cleanly.
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute("INSERT INTO scene_jobs(scene_id) VALUES ('scene_sj_anchor')")

        class OkLinker(SceneLinker):
            async def _call_provider(self, provider, payload):
                return {
                    "edges": [{
                        "candidate_scene_id": "scene_sj_cand2",
                        "relation_type": "continues",
                        "orientation": "new_to_candidate",
                        "confidence": 0.9,
                        "reason": "active link",
                        "new_scene_evidence": "Anchor scene verbatim",
                        "candidate_scene_evidence": "Candidate two verbatim",
                    }]
                }

        ok_linker = OkLinker(
            {"serein_database": str(self.settings.database),
             "scene_linker": {"enabled": True, "auto_enabled": True,
                              "models": [{"name": "fake", "model": "m", "enabled": True}]}},
            clients={"fake": object()},
        )
        ok_res = asyncio.run(_update_scene_jobs(self.settings, ok_linker))
        self.assertEqual(ok_res, {"status": "updated", "failed": 0})
        with Store(self.settings.database, read_only=True) as store:
            saved_ok = json.loads(store.conn.execute("SELECT value_json FROM background_state WHERE name='scene-job:scene_sj_anchor'").fetchone()[0])
            self.assertEqual(saved_ok["status"], "completed")

        # 3. Real provider error on active anchor STILL produces a visible failed job.
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute("INSERT INTO scene_jobs(scene_id) VALUES ('scene_sj_anchor')")

        class ErrorLinker(SceneLinker):
            async def _call_provider(self, provider, payload):
                raise RuntimeError("upstream_timeout")

        err_linker = ErrorLinker(
            {"serein_database": str(self.settings.database),
             "scene_linker": {"enabled": True, "auto_enabled": True,
                              "models": [{"name": "fake", "model": "m", "enabled": True}]}},
            clients={"fake": object()},
        )
        err_res = asyncio.run(_update_scene_jobs(self.settings, err_linker))
        self.assertEqual(err_res["failed"], 1)
        failures = scene_job_failures(self.settings)
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["scene_id"], "scene_sj_anchor")
        self.assertEqual(failures[0]["status"], "failed")

        # 4. Anchor itself becomes inactive during provider call -> no user-visible failure state, no requeue.
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute("DELETE FROM background_state WHERE name='scene-job:scene_sj_anchor'")
            store.conn.execute("DELETE FROM scene_jobs WHERE scene_id='scene_sj_anchor'")
            store.conn.execute("INSERT INTO scene_jobs(scene_id) VALUES ('scene_sj_anchor')")

        async def run_anchor_inactive():
            entered = asyncio.Event()
            release = asyncio.Event()
            class AnchorRaceLinker(SceneLinker):
                async def _call_provider(self, provider, payload):
                    entered.set()
                    await release.wait()
                    return {
                        "edges": [{
                            "candidate_scene_id": "scene_sj_cand2",
                            "relation_type": "continues",
                            "orientation": "new_to_candidate",
                            "confidence": 0.9,
                            "reason": "anchor doomed",
                            "new_scene_evidence": "Anchor scene verbatim",
                            "candidate_scene_evidence": "Candidate two verbatim",
                        }]
                    }
            al = AnchorRaceLinker(
                {"serein_database": str(self.settings.database),
                 "scene_linker": {"enabled": True, "auto_enabled": True,
                                  "models": [{"name": "fake", "model": "m", "enabled": True}]}},
                clients={"fake": object()},
            )
            task = asyncio.create_task(_update_scene_jobs(self.settings, al))
            await asyncio.wait_for(entered.wait(), timeout=5)
            self.assertEqual(self.post(client, "privacy_delete", operation_id="op-sj-anchor-pdel",
                                       source="v4:elsewhere", source_event_id="independent", raw_id=self.other).status_code, 200)
            release.set()
            await task

        asyncio.run(run_anchor_inactive())
        self.assertEqual(scene_job_failures(self.settings), [])
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNone(store.conn.execute("SELECT 1 FROM background_state WHERE name='scene-job:scene_sj_anchor'").fetchone())
            self.assertEqual(store.conn.execute("SELECT COUNT(*) FROM scene_jobs WHERE scene_id='scene_sj_anchor'").fetchone()[0], 0)

    def test_create_line_rejects_deleted_and_privacy_deleted_request_id_with_409(self):
        from uuid import uuid4
        from serein.api.narratives import endpoints as narrative_endpoints
        from serein.compat.narrative_theme import material_rows, source_receipt
        from serein.compat.narratives import narrative_transaction
        from serein.compat.scenes import map_evidence_ids

        self.create_scene("scene_cl_1", f"Create line source one {DERIVED}", [(FIRST, "original", CANARY)])
        self.create_scene("scene_cl_2", f"Create line source two {UNAFFECTED}", [("v4:elsewhere", "independent", UNAFFECTED)])
        self.create_scene("scene_cl_3", "Create line source three clean", [(FIRST, "replacement", "The replacement stays available.")])
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            map_evidence_ids(store, ["scene_cl_1", "scene_cl_2", "scene_cl_3"])

        def receipt_for(scene_id):
            with narrative_transaction(self.settings.database) as rolls:
                mat = narrative_endpoints(self.settings, rolls).materialize({"linked_scene_ids": [scene_id]})
                return source_receipt(material_rows(mat)[0])

        r1, r2, r3 = receipt_for("scene_cl_1"), receipt_for("scene_cl_2"), receipt_for("scene_cl_3")
        client = self.client()
        req_id = str(uuid4())
        body = {
            "theme": "测试主题",
            "title": "测试书名",
            "request_id": req_id,
            "sources": [
                {"source_type": "scene", "source_id": "scene_cl_1", "receipt": r1},
                {"source_type": "scene", "source_id": "scene_cl_2", "receipt": r2},
            ],
        }
        created = client.post("/api/narrative-rolls/create-line", json=body, headers=AUTH)
        self.assertEqual(created.status_code, 200, created.text)
        narrative_id = created.json()["narrative_id"]

        # Active same request_id remains idempotent (200) and changed title/materials returns 409 creation_request_changed.
        idem = client.post("/api/narrative-rolls/create-line", json=body, headers=AUTH)
        self.assertEqual(idem.status_code, 200)
        self.assertEqual(idem.json()["status"], "idempotent")
        changed = client.post("/api/narrative-rolls/create-line", json={**body, "title": "另一个书名"}, headers=AUTH)
        self.assertEqual(changed.status_code, 409)
        self.assertEqual(changed.json()["reason"], "creation_request_changed")

        # privacy_delete source of narrative_id (wipes revisions; Store.read(narrative_id) becomes None).
        self.assertEqual(self.post(client, "privacy_delete", operation_id="op-cl-pdel").status_code, 200)
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNone(store.read(narrative_id))

        # Reusing the same request_id with active materials MUST return HTTP 409 narrative_deleted (never 500!).
        reuse = client.post(
            "/api/narrative-rolls/create-line",
            json={
                "theme": "测试主题",
                "title": "测试书名",
                "request_id": req_id,
                "sources": [
                    {"source_type": "scene", "source_id": "scene_cl_2", "receipt": r2},
                    {"source_type": "scene", "source_id": "scene_cl_3", "receipt": r3},
                ],
            },
            headers=AUTH,
        )
        self.assertEqual(reuse.status_code, 409, reuse.text)
        self.assertEqual(reuse.json()["reason"], "narrative_deleted")

        # Fresh request_id with active materials creates cleanly (200).
        fresh = client.post(
            "/api/narrative-rolls/create-line",
            json={
                "theme": "新主题",
                "title": "新书名",
                "request_id": str(uuid4()),
                "sources": [
                    {"source_type": "scene", "source_id": "scene_cl_2", "receipt": r2},
                    {"source_type": "scene", "source_id": "scene_cl_3", "receipt": r3},
                ],
            },
            headers=AUTH,
        )
        self.assertEqual(fresh.status_code, 200, fresh.text)
        self.assertEqual(fresh.json()["status"], "created")

    def test_import_tag_jobs_api_excludes_inactive_and_retries_only_active(self):
        import asyncio
        from serein.imports import initialize_imports
        from serein.import_tagging import process as process_tagging

        initialize_imports(self.settings.database)
        # Ingest additional V4 raws for superseded and privacy_deleted cases.
        raw_sup = self.ingest("itj-sup", f"Superseded raw {DERIVED}")
        raw_pdel = self.ingest("itj-pdel", f"Privacy deleted raw {DERIVED}")
        raw_pdel_extra = self.ingest("itj-sup-repl", "Replacement for superseded tagging doc")

        # 1. Inactive scenes: hidden, superseded, privacy_deleted, and ordinary deleted (21+ earlier rowids to test LIMIT 20 backfill).
        self.create_scene("scene_itj_hidden", f"Hidden {DERIVED}", [(FIRST, "original", CANARY)])
        self.create_scene("scene_itj_sup", f"Superseded {DERIVED}", [(FIRST, "itj-sup", f"Superseded raw {DERIVED}")])
        self.create_scene("scene_itj_pdel", f"PrivacyDeleted {DERIVED}", [(FIRST, "itj-pdel", f"Privacy deleted raw {DERIVED}")])
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.create("scene_itj_deleted", "scene", "Deleted", "Ordinary deleted scene")
            store.set_lifecycle("scene_itj_deleted", "deleted")
            # 22 hidden/deleted padding scenes inserted BEFORE active scenes to verify LIMIT 20 & retry backfill.
            for idx in range(22):
                sid = f"scene_itj_pad_{idx:02d}"
                store.create(sid, "scene", f"Pad {idx}", "Deleted padding scene")
                store.set_lifecycle(sid, "deleted")
            # Active scenes: one ordinary active (no lifecycle rows) + two active V4 scenes (one failed, one done).
            store.create("scene_itj_plain_active", "scene", "PlainActive", "Plain active body without lifecycle record")
        self.create_scene("scene_itj_v4_active", f"ActiveV4 {UNAFFECTED}", [("v4:elsewhere", "independent", UNAFFECTED)])
        self.create_scene("scene_itj_v4_done", "ActiveDone", [("v4:elsewhere", "independent", UNAFFECTED)])

        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute("DELETE FROM import_tag_jobs")
            store.conn.execute("DELETE FROM tagging_outbox")
            # Insert inactive failed jobs FIRST (lower rowids than active jobs).
            inactive_rows = [
                ("scene_itj_hidden", "h_hid", "failed", 2, f"SECRET_ERR_HIDDEN_{DERIVED}"),
                ("scene_itj_sup", "h_sup", "failed", 3, f"SECRET_ERR_SUP_{DERIVED}"),
                ("scene_itj_pdel", "h_pdel", "failed", 4, f"SECRET_ERR_PDEL_{DERIVED}"),
                ("scene_itj_deleted", "h_del", "failed", 5, "SECRET_ERR_ORDINARY_DELETED"),
            ] + [
                (f"scene_itj_pad_{idx:02d}", f"h_pad_{idx}", "failed", 1, f"SECRET_ERR_PAD_{idx}")
                for idx in range(22)
            ]
            for doc_id, bhash, st, att, err in inactive_rows:
                store.conn.execute(
                    "INSERT INTO import_tag_jobs(document_id,body_hash,upload_id,status,attempts,error) VALUES (?,?,'',?,?,?)",
                    (doc_id, bhash, st, att, err),
                )
            # Insert active jobs AFTER inactive jobs.
            active_rows = [
                ("scene_itj_plain_active", "h_plain", "failed", 1, "active_err_plain"),
                ("scene_itj_v4_active", "h_v4", "failed", 2, "active_err_v4"),
                ("scene_itj_v4_done", "h_done", "done", 1, ""),
            ]
            for doc_id, bhash, st, att, err in active_rows:
                store.conn.execute(
                    "INSERT INTO import_tag_jobs(document_id,body_hash,upload_id,status,attempts,error) VALUES (?,?,'',?,?,?)",
                    (doc_id, bhash, st, att, err),
                )

        client = self.client()
        self.assertEqual(self.post(client, "hide", operation_id="op-itj-hide").status_code, 200)
        self.assertEqual(
            self.post(
                client, "supersede", operation_id="op-itj-sup",
                source=FIRST, source_event_id="itj-sup", raw_id=raw_sup,
                replacement_source_event_id="itj-sup-repl", replacement_raw_id=raw_pdel_extra,
            ).status_code,
            200,
        )
        self.assertEqual(
            self.post(
                client, "privacy_delete", operation_id="op-itj-pdel",
                source=FIRST, source_event_id="itj-pdel", raw_id=raw_pdel,
            ).status_code,
            200,
        )

        # Verify privacy_delete removed its job, while hide/supersede retained underlying rows untouched.
        with Store(self.settings.database, read_only=True) as store:
            self.assertIsNone(store.conn.execute("SELECT 1 FROM import_tag_jobs WHERE document_id='scene_itj_pdel'").fetchone())
            snapshot_before = {
                row["document_id"]: dict(row)
                for row in store.conn.execute(
                    "SELECT * FROM import_tag_jobs WHERE document_id IN ('scene_itj_hidden','scene_itj_sup','scene_itj_deleted')"
                ).fetchall()
            }
            self.assertEqual(set(snapshot_before), {"scene_itj_hidden", "scene_itj_sup", "scene_itj_deleted"})

        # Even if a residual row pointed to a privacy_deleted document_id, API must still exclude and refuse to retry it.
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            store.conn.execute(
                "INSERT INTO import_tag_jobs(document_id,body_hash,upload_id,status,attempts,error) VALUES ('scene_itj_pdel','h_pdel','','failed',4,?)",
                (f"SECRET_ERR_PDEL_{DERIVED}",),
            )
            snapshot_before["scene_itj_pdel"] = dict(
                store.conn.execute("SELECT * FROM import_tag_jobs WHERE document_id='scene_itj_pdel'").fetchone()
            )

        # 2. GET /v1/imports: tagging counts & tagging_errors must exclude all inactive docs and backfill active failures.
        listing = client.get("/v1/imports", headers=AUTH)
        self.assertEqual(listing.status_code, 200, listing.text)
        payload = listing.json()
        self.assertEqual(payload["tagging"], {"failed": 2, "done": 1})
        self.assertEqual(
            payload["tagging_errors"],
            [
                {"document_id": "scene_itj_plain_active", "error": "active_err_plain"},
                {"document_id": "scene_itj_v4_active", "error": "active_err_v4"},
            ],
        )
        self.assertNotIn("SECRET_ERR_", listing.text)
        self.assertNotIn("scene_itj_hidden", listing.text)
        self.assertNotIn("scene_itj_sup", listing.text)
        self.assertNotIn("scene_itj_pdel", listing.text)
        self.assertNotIn("scene_itj_deleted", listing.text)

        # 3. Single retry (limit=1): skips all inactive rows, retries ONLY first active failed job, returns queued=1.
        retry_one = client.post("/v1/imports/retry-tagging", json={"limit": 1}, headers=AUTH)
        self.assertEqual(retry_one.status_code, 200, retry_one.text)
        self.assertEqual(retry_one.json(), {"queued": 1})
        with Store(self.settings.database, read_only=True) as store:
            self.assertEqual(
                store.conn.execute("SELECT status FROM import_tag_jobs WHERE document_id='scene_itj_plain_active'").fetchone()[0],
                "pending",
            )
            self.assertEqual(
                store.conn.execute("SELECT status FROM import_tag_jobs WHERE document_id='scene_itj_v4_active'").fetchone()[0],
                "failed",
            )

        # 4. Batch mixed retry (no limit): retries ONLY the remaining active failed job, returns queued=1.
        retry_rest = client.post("/v1/imports/retry-tagging", json={}, headers=AUTH)
        self.assertEqual(retry_rest.status_code, 200, retry_rest.text)
        self.assertEqual(retry_rest.json(), {"queued": 1})

        # Second batch retry when only inactive failed jobs remain must queue 0.
        retry_none = client.post("/v1/imports/retry-tagging", json={}, headers=AUTH)
        self.assertEqual(retry_none.status_code, 200, retry_none.text)
        self.assertEqual(retry_none.json(), {"queued": 0})

        # All inactive rows must remain physically intact (for hide/supersede/deleted) with ZERO field changes.
        with Store(self.settings.database, read_only=True) as store:
            snapshot_after = {
                row["document_id"]: dict(row)
                for row in store.conn.execute(
                    "SELECT * FROM import_tag_jobs WHERE document_id IN ('scene_itj_hidden','scene_itj_sup','scene_itj_deleted','scene_itj_pdel')"
                ).fetchall()
            }
            self.assertEqual(snapshot_after, snapshot_before)
            self.assertEqual(
                store.conn.execute("SELECT status FROM import_tag_jobs WHERE document_id='scene_itj_v4_active'").fetchone()[0],
                "pending",
            )
            self.assertEqual(
                store.conn.execute("SELECT status FROM import_tag_jobs WHERE document_id='scene_itj_v4_done'").fetchone()[0],
                "done",
            )

        # 5. import_tagging.process protection does not regress: only active pending jobs are processed, never inactive.
        called_titles = []

        async def fake_complete(_model, req):
            body = json.loads(req["messages"][1]["content"])
            called_titles.append(body["title"])
            return {"choices": [{"message": {"content": '{"domain":null,"entities":[]}'}}]}

        with Store(self.settings.database) as store, store.transaction(immediate=True):
            # Even if an inactive job were marked pending directly, process() must not send it to the model.
            store.conn.execute("UPDATE import_tag_jobs SET status='pending' WHERE document_id='scene_itj_hidden'")
            from serein.tagging_entities import snapshot
            for doc_id in ("scene_itj_plain_active", "scene_itj_v4_active"):
                _, stamp = snapshot(store, store.read(doc_id))
                store.conn.execute("UPDATE import_tag_jobs SET body_hash=? WHERE document_id=?", (stamp, doc_id))

        with patch("serein.import_tagging.task_model", return_value={"model": "fake"}), \
             patch("serein.model_runtime.complete", side_effect=fake_complete):
            asyncio.run(process_tagging(self.settings.database))
        self.assertEqual(set(called_titles), {"PlainActive", f"ActiveV4 {UNAFFECTED}"})
        self.assertNotIn(f"Hidden {DERIVED}", called_titles)

    def test_arc_linking_finish_blocks_stale_candidate_metadata_resurrection(self):
        import asyncio
        from serein import arc_linking
        from serein.compat.narratives import narrative_transaction
        from serein.source_lifecycle import record as record_lifecycle

        def make_env(name):
            sub = self.root / name
            sub.mkdir()
            st = Settings(sub / "main.db", sub / "search.db", writable=True, source_lifecycle=True)
            initialize(st)
            with Store(st.database) as store:
                store.conn.execute("PRAGMA journal_mode=WAL")
            arch = raw_archive(st)
            raw_v = arch.ingest([{"source_event_id": "v-raw", "source": FIRST, "text": CANARY,
                                  "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_r = arch.ingest([{"source_event_id": "v-repl", "source": FIRST, "text": "clean replacement raw",
                                  "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_ev = arch.ingest([{"source_event_id": "ev-raw", "source": "v4:elsewhere", "text": UNAFFECTED,
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_s2 = arch.ingest([{"source_event_id": "s2-raw", "source": "v4:elsewhere", "text": "clean seed two",
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_s3 = arch.ingest([{"source_event_id": "s3-raw", "source": "v4:elsewhere", "text": "clean seed three",
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            evs = Events(st.database)
            items = evs.write_many([
                {"type": "event", "title": "共同议题", "body": f"围绕共同议题推进讨论 {UNAFFECTED}", "recallable": True,
                 "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "ev-raw",
                                  "role": "user", "created_at": "2026-10-01T04:00:00Z", "content": UNAFFECTED, "binding_method": "test"}]},
                {"type": "event", "title": "受害种子", "body": f"受害种子 {DERIVED}", "recallable": True,
                 "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "v-raw",
                                  "role": "user", "created_at": "2026-10-01T01:00:00Z", "content": CANARY, "binding_method": "test"}]},
                {"type": "event", "title": "活跃种子二", "body": "活跃种子二", "recallable": True,
                 "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "s2-raw",
                                  "role": "user", "created_at": "2026-10-01T02:00:00Z", "content": "clean seed two", "binding_method": "test"}]},
                {"type": "event", "title": "活跃种子三", "body": "活跃种子三", "recallable": True,
                 "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "s3-raw",
                                  "role": "user", "created_at": "2026-10-01T03:00:00Z", "content": "clean seed three", "binding_method": "test"}]},
            ])
            ev_active, s_victim, s2, s3 = [i["item_id"] for i in items["items"]]
            arc_linking.initialize(st.database)
            return st, evs, ev_active, s_victim, s2, s3, raw_v, raw_r

        def trigger_action(st, action, raw_v, raw_r, op_id):
            req = {"version": 1, "operation_id": op_id, "action": action,
                   "source": FIRST, "source_event_id": "v-raw", "raw_id": raw_v}
            if action == "supersede":
                req.update(replacement_source_event_id="v-repl", replacement_raw_id=raw_r)
            receipt, _ = record_lifecycle(st, req)
            self.assertEqual(json.loads(receipt)["status"], "recorded")

        def assert_no_deleted_bytes(st, table_markers, byte_markers):
            # Scan pipeline_arc_links for all markers (including narrative_id), and scan
            # main DB bytes, WAL/journal sidecars, and a fresh SQLite backup for all
            # deleted Arc title/entity/reason/arc_key bytes (opaque document_id stays in audit tables).
            with Store(st.database, read_only=True) as store:
                blob = json.dumps(
                    [dict(r) for r in store.conn.execute("SELECT * FROM pipeline_arc_links").fetchall()],
                    ensure_ascii=False,
                )
            for m in table_markers:
                self.assertNotIn(m, blob)
            backup_path = st.database.with_suffix(".fresh-backup.db")
            with closing(sqlite3.connect(st.database)) as src, closing(sqlite3.connect(backup_path)) as dst:
                src.backup(dst)
            for path in (st.database, Path(str(st.database) + "-wal"), Path(str(st.database) + "-journal"), backup_path):
                if path.is_file():
                    raw = path.read_bytes()
                    for m in byte_markers:
                        self.assertNotIn(m.encode("utf-8"), raw, f"leaked {m!r} in {path.name}")

        for action in ("hide", "supersede", "privacy_delete"):
            # Case A: single candidate becomes inactive while model returns unassigned.
            with self.subTest(case="single_unassigned", action=action):
                st, evs, ev_act, s_vic, s2, _s3, raw_v, raw_r = make_env(f"al_p0_single_{action}")
                secret_title = f"绝密单候选_{action}_7788"
                secret_entity = f"绝密实体_{action}_9911"
                secret_reason = f"仅偶然提及{secret_title}"
                with narrative_transaction(st.database, write=True) as rolls:
                    self.assertEqual(rolls.publish(
                        narrative_id="narrative_p0_single", expected_revision=0, title=secret_title,
                        document=f"# {secret_title}\n\n## 第一人称叙事\n\n## 来源账\n\n- event:{s_vic}\n- event:{s2}\n",
                        arc_key="arc:p0-single", publication_status="collecting",
                        query_cues=["共同议题"], primary_entities=[secret_entity], source_event_ids=[s_vic, s2],
                    )["status"], "created")
                with Store(st.database) as store, store.transaction(immediate=True):
                    store.conn.execute("DELETE FROM pipeline_arc_links")
                    arc_linking.enqueue(store.conn, ev_act, evs.read(ev_act)["fingerprint"])

                async def race_single():
                    entered, go = asyncio.Event(), asyncio.Event()
                    async def decide(_payload):
                        entered.set()
                        await go.wait()
                        return {"action": "unassigned", "arc_key": "", "reason": secret_reason}
                    t = asyncio.create_task(arc_linking.process(st, invoke_model=decide))
                    await asyncio.wait_for(entered.wait(), timeout=5)
                    trigger_action(st, action, raw_v, raw_r, f"op-p0-single-{action}")
                    go.set()
                    return await t

                res = asyncio.run(race_single())
                self.assertEqual(res["status"], "unchanged")
                self.assertEqual(res.get("reason"), "stale_candidates")
                with Store(st.database, read_only=True) as store:
                    qrow = dict(store.conn.execute("SELECT * FROM pipeline_arc_links WHERE event_id=?", (ev_act,)).fetchone())
                    self.assertEqual(qrow["status"], "pending")
                    self.assertEqual(qrow["candidate_json"], "[]")
                    self.assertEqual(qrow["decision_json"], "{}")
                    self.assertIsNone(store.conn.execute("SELECT 1 FROM fact_event_arc_links WHERE event_id=?", (ev_act,)).fetchone())
                if action == "privacy_delete":
                    assert_no_deleted_bytes(
                        st,
                        [secret_title, secret_entity, secret_reason, "narrative_p0_single", "arc:p0-single"],
                        [secret_title, secret_entity, secret_reason, "arc:p0-single"],
                    )
                # Next cycle recomputes cleanly with zero candidates and finishes as unassigned.
                nxt = asyncio.run(arc_linking.process(st))
                self.assertEqual(nxt["status"], "unassigned")

            # Case B: multi-candidate where unselected candidate A becomes inactive while model attaches to active B.
            with self.subTest(case="multi_unselected_inactive", action=action):
                st, evs, ev_act, s_vic, s2, s3, raw_v, raw_r = make_env(f"al_p0_multi_{action}")
                secret_title = f"绝密副候选_{action}_6655"
                secret_entity = f"绝密副实体_{action}_4433"
                with narrative_transaction(st.database, write=True) as rolls:
                    self.assertEqual(rolls.publish(
                        narrative_id="narrative_p0_victim_a", expected_revision=0, title=secret_title,
                        document=f"# {secret_title}\n\n## 第一人称叙事\n\n## 来源账\n\n- event:{s_vic}\n- event:{s2}\n",
                        arc_key="arc:p0-victim-a", publication_status="collecting",
                        query_cues=["共同议题"], primary_entities=[secret_entity], source_event_ids=[s_vic, s2],
                    )["status"], "created")
                    self.assertEqual(rolls.publish(
                        narrative_id="narrative_p0_active_b", expected_revision=0, title="公开活跃候选B",
                        document=f"# 公开活跃候选B\n\n## 第一人称叙事\n\n## 来源账\n\n- event:{s2}\n- event:{s3}\n",
                        arc_key="arc:p0-active-b", publication_status="collecting",
                        query_cues=["共同议题"], source_event_ids=[s2, s3],
                    )["status"], "created")
                with Store(st.database) as store, store.transaction(immediate=True):
                    store.conn.execute("DELETE FROM pipeline_arc_links")
                    arc_linking.enqueue(store.conn, ev_act, evs.read(ev_act)["fingerprint"])

                async def race_multi():
                    entered, go = asyncio.Event(), asyncio.Event()
                    async def decide(payload):
                        self.assertEqual({c["arc_key"] for c in payload["candidate_arcs"]}, {"arc:p0-victim-a", "arc:p0-active-b"})
                        entered.set()
                        await go.wait()
                        return {"action": "attach", "arc_key": "arc:p0-active-b", "reason": "belongs to active B"}
                    t = asyncio.create_task(arc_linking.process(st, invoke_model=decide))
                    await asyncio.wait_for(entered.wait(), timeout=5)
                    trigger_action(st, action, raw_v, raw_r, f"op-p0-multi-{action}")
                    go.set()
                    return await t

                res = asyncio.run(race_multi())
                self.assertEqual(res["status"], "unchanged")
                self.assertEqual(res.get("reason"), "stale_candidates")
                with Store(st.database, read_only=True) as store:
                    qrow = dict(store.conn.execute("SELECT * FROM pipeline_arc_links WHERE event_id=?", (ev_act,)).fetchone())
                    self.assertEqual(qrow["status"], "pending")
                    self.assertEqual(qrow["candidate_json"], "[]")
                    self.assertIsNone(store.conn.execute("SELECT 1 FROM fact_event_arc_links WHERE event_id=?", (ev_act,)).fetchone())
                if action == "privacy_delete":
                    assert_no_deleted_bytes(
                        st,
                        [secret_title, secret_entity, "narrative_p0_victim_a", "arc:p0-victim-a"],
                        [secret_title, secret_entity, "arc:p0-victim-a"],
                    )
                # Next cycle recomputes with ONLY active B and attaches cleanly.
                async def decide_clean(payload):
                    self.assertEqual([c["arc_key"] for c in payload["candidate_arcs"]], ["arc:p0-active-b"])
                    return {"action": "attach", "arc_key": "arc:p0-active-b", "reason": "clean attach"}
                nxt = asyncio.run(arc_linking.process(st, invoke_model=decide_clean))
                self.assertEqual(nxt["status"], "linked")
                self.assertEqual(nxt["arc_key"], "arc:p0-active-b")
                if action == "privacy_delete":
                    assert_no_deleted_bytes(
                        st,
                        [secret_title, secret_entity, "narrative_p0_victim_a", "arc:p0-victim-a"],
                        [secret_title, secret_entity, "arc:p0-victim-a"],
                    )

    def test_arc_linking_run_error_attributes_only_matching_active_task(self):
        import asyncio
        from serein import arc_linking
        from serein.compat.narratives import narrative_transaction
        from serein.source_lifecycle import record as record_lifecycle

        def seed_queue(name):
            sub = self.root / name
            sub.mkdir()
            st = Settings(sub / "main.db", sub / "search.db", writable=True, source_lifecycle=True)
            initialize(st)
            arch = raw_archive(st)
            raw_e1 = arch.ingest([{"source_event_id": "re-e1", "source": FIRST, "text": CANARY,
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_repl = arch.ingest([{"source_event_id": "re-repl", "source": FIRST, "text": "replacement text",
                                     "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_e2 = arch.ingest([{"source_event_id": "re-e2", "source": "v4:elsewhere", "text": UNAFFECTED,
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_s1 = arch.ingest([{"source_event_id": "re-s1", "source": "v4:elsewhere", "text": "seed1",
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            raw_s2 = arch.ingest([{"source_event_id": "re-s2", "source": "v4:elsewhere", "text": "seed2",
                                   "role": "user", "session_id": "window"}])["items"][0]["id"]
            evs = Events(st.database)
            items = evs.write_many([
                {"type": "event", "title": "灯塔计划一", "body": f"推进灯塔计划 {DERIVED}", "recallable": True,
                 "source_refs": [{"source_system": FIRST, "session_id": "window", "message_id": "re-e1",
                                  "role": "user", "created_at": "2026-10-01T01:00:00Z", "content": CANARY, "binding_method": "test"}]},
                {"type": "event", "title": "灯塔计划二", "body": f"无辜活跃任务二 {UNAFFECTED}", "recallable": True,
                 "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "re-e2",
                                  "role": "user", "created_at": "2026-10-01T02:00:00Z", "content": UNAFFECTED, "binding_method": "test"}]},
                {"type": "event", "title": "种子一", "body": "种子一", "recallable": True,
                 "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "re-s1",
                                  "role": "user", "created_at": "2026-10-01T00:01:00Z", "content": "seed1", "binding_method": "test"}]},
                {"type": "event", "title": "种子二", "body": "种子二", "recallable": True,
                 "source_refs": [{"source_system": "v4:elsewhere", "session_id": "window", "message_id": "re-s2",
                                  "role": "user", "created_at": "2026-10-01T00:02:00Z", "content": "seed2", "binding_method": "test"}]},
            ])
            e1, e2, s1, s2 = [i["item_id"] for i in items["items"]]
            with narrative_transaction(st.database, write=True) as rolls:
                self.assertEqual(rolls.publish(
                    narrative_id="narrative_lighthouse", expected_revision=0, title="灯塔计划",
                    document=f"# 灯塔计划\n\n## 第一人称叙事\n\n## 来源账\n\n- event:{s1}\n- event:{s2}\n",
                    arc_key="arc:lighthouse", publication_status="collecting",
                    query_cues=["灯塔计划"], source_event_ids=[s1, s2],
                )["status"], "created")
            arc_linking.initialize(st.database)
            with Store(st.database) as store, store.transaction(immediate=True):
                store.conn.execute("DELETE FROM pipeline_arc_links")
                store.conn.execute(
                    "INSERT INTO pipeline_arc_links(event_id,event_fingerprint,created_at,updated_at) VALUES (?,?,?,?)",
                    (e1, evs.read(e1)["fingerprint"], "2026-10-01T01:00:00Z", "2026-10-01T01:00:00Z"),
                )
                store.conn.execute(
                    "INSERT INTO pipeline_arc_links(event_id,event_fingerprint,created_at,updated_at) VALUES (?,?,?,?)",
                    (e2, evs.read(e2)["fingerprint"], "2026-10-01T02:00:00Z", "2026-10-01T02:00:00Z"),
                )
            return st, e1, e2, raw_e1, raw_repl

        async def run_one_iteration(st, model_side_effect):
            async def stop_after_one(_sec):
                raise asyncio.CancelledError()
            with patch.object(arc_linking, "_model_decision", side_effect=model_side_effect), \
                 patch("serein.arc_linking.asyncio.sleep", side_effect=stop_after_one):
                try:
                    await arc_linking.run(st)
                except asyncio.CancelledError:
                    pass

        def snapshot_row(st, event_id):
            with Store(st.database, read_only=True) as store:
                row = store.conn.execute("SELECT * FROM pipeline_arc_links WHERE event_id=?", (event_id,)).fetchone()
                return dict(row) if row else None

        # 1. Active E1 real provider error -> ONLY E1 marked error, E2 untouched, queue continues to E2.
        st, e1, e2, _r1, _rr = seed_queue("al_err_active")
        e2_before = snapshot_row(st, e2)
        async def fail_active(_s, event, _c, invoke_model=None):
            self.assertEqual(event["id"], e1)
            raise RuntimeError("upstream_timeout_e1")
        asyncio.run(run_one_iteration(st, fail_active))
        e1_after = snapshot_row(st, e1)
        self.assertEqual(e1_after["status"], "error")
        self.assertEqual(e1_after["attempts"], 1)
        self.assertIn("upstream_timeout_e1", e1_after["error"])
        self.assertEqual(snapshot_row(st, e2), e2_before)
        # Queue still advances to E2 cleanly.
        async def ok_e2(_payload):
            return {"action": "attach", "arc_key": "arc:lighthouse", "reason": "ok"}
        res_e2 = asyncio.run(arc_linking.process(st, invoke_model=ok_e2))
        self.assertEqual(res_e2["event_id"], e2)
        self.assertEqual(res_e2["status"], "linked")

        # 2. E1 hide / supersede / privacy_delete during wait + provider exception -> NEVER blames E2!
        for action in ("hide", "supersede", "privacy_delete"):
            with self.subTest(action=action):
                st, e1, e2, r1, rr = seed_queue(f"al_err_{action}")
                e2_before = snapshot_row(st, e2)
                async def fail_after_lifecycle(_s, event, _c, invoke_model=None):
                    self.assertEqual(event["id"], e1)
                    req = {"version": 1, "operation_id": f"op-err-{action}", "action": action,
                           "source": FIRST, "source_event_id": "re-e1", "raw_id": r1}
                    if action == "supersede":
                        req.update(replacement_source_event_id="re-repl", replacement_raw_id=rr)
                    record_lifecycle(st, req)
                    raise RuntimeError(f"provider_error_{action}")
                asyncio.run(run_one_iteration(st, fail_after_lifecycle))
                self.assertIsNone(snapshot_row(st, e1))
                self.assertEqual(snapshot_row(st, e2), e2_before)

        # 3. E1 attempts/fingerprint concurrently updated during wait + provider exception -> neither E1's new task nor E2 mutated.
        st, e1, e2, _r1, _rr = seed_queue("al_err_cas")
        e2_before = snapshot_row(st, e2)
        async def fail_after_cas_change(_s, event, _c, invoke_model=None):
            self.assertEqual(event["id"], e1)
            with Store(st.database) as store, store.transaction(immediate=True):
                store.conn.execute(
                    "UPDATE pipeline_arc_links SET event_fingerprint='new-fp-99', attempts=2 WHERE event_id=?",
                    (e1,),
                )
            raise RuntimeError("stale_attempt_error")
        asyncio.run(run_one_iteration(st, fail_after_cas_change))
        e1_cas = snapshot_row(st, e1)
        self.assertEqual(e1_cas["status"], "pending")
        self.assertEqual(e1_cas["event_fingerprint"], "new-fp-99")
        self.assertEqual(e1_cas["attempts"], 2)
        self.assertEqual(e1_cas["error"], "")
        self.assertEqual(snapshot_row(st, e2), e2_before)

    def test_dream_vectors_handles_busy_index_lock_gracefully(self):
        import asyncio
        from datetime import datetime, timezone
        import threading
        from serein.compat.dream_vectors import DreamVectors
        from serein.compat.dreams import Dreams
        from serein.recall.index_safety import _lock as index_lock

        self.create_scene("scene_dv_busy", UNAFFECTED, [("v4:elsewhere", "independent", UNAFFECTED)])
        refresh_index(self.settings.database, self.settings.index, ["scene_dv_busy"])
        stamp = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc).isoformat(timespec="seconds")
        with Store(self.settings.database) as store, store.transaction(immediate=True):
            for did, cue in (("dream_busy_get", "清晰繁忙线索甲"), ("dream_busy_claim", "清晰繁忙线索乙"), ("dream_busy_del", "清晰繁忙线索丙")):
                Dreams.save_record(store, {
                    "dream_id": did, "generated_at": stamp, "local_date": "2026-10-01",
                    "ai_name": "AI", "dream_model": "fake", "core_affect": {"valence": 0.5, "arousal": 0.3},
                    "recall_cues": [cue], "source_bucket_ids": ["scene_dv_busy"],
                    "material_count": 1, "surfaced": False, "surfaced_at": None,
                }, f"Dream body {did}")

        st_emb = replace(self.settings, embedding={"endpoint": "http://127.0.0.1:9", "model": "fake-emb"})
        dv = DreamVectors(st_emb)
        dv.enabled = True
        missing_idx = self.root / "busy_no_create.db"
        dv_missing = DreamVectors(replace(st_emb, index=missing_idx))
        dv_missing.enabled = True

        class FakeEmb:
            profile = {"model": "fake-emb"}
            def documents(self, _texts):
                return [[0.4, 0.5, 0.6]]

        # Pre-seed vectors for claim & delete dreams while lock is free.
        with patch.object(dv, "client", return_value=FakeEmb()):
            self.assertEqual(asyncio.run(dv.generate_and_store("dream_busy_claim", "清晰繁忙线索乙")), [0.4, 0.5, 0.6])
            self.assertEqual(asyncio.run(dv.generate_and_store("dream_busy_del", "清晰繁忙线索丙")), [0.4, 0.5, 0.6])

        # Hold index_lock in another thread to simulate concurrent indexing / privacy_delete.
        lock_ready = threading.Event()
        lock_release = threading.Event()
        def hold_lock():
            with index_lock(self.settings.database):
                lock_ready.set()
                lock_release.wait(timeout=15)
        holder = threading.Thread(target=hold_lock, daemon=True)
        holder.start()
        self.assertTrue(lock_ready.wait(timeout=5))
        try:
            # 1. generate_and_store on missing index returns None and does NOT create file/table.
            with patch.object(dv_missing, "client", return_value=FakeEmb()):
                self.assertIsNone(asyncio.run(dv_missing.generate_and_store("dream_busy_get", "清晰繁忙线索甲")))
            self.assertFalse(missing_idx.exists())

            # 2. get_embedding returns None and _cue_score degrades cleanly to text_score without crashing.
            dreams_eng = Dreams(st_emb)
            with patch.object(dv, "client", return_value=FakeEmb()):
                self.assertIsNone(asyncio.run(dv.get_embedding("dream_busy_get")))
                with Store(self.settings.database, read_only=True) as store:
                    rec_get = Dreams.record(store.conn.execute("SELECT * FROM historical_works WHERE id='dream_busy_get'").fetchone())
                score = asyncio.run(dreams_eng._cue_score(rec_get, "清晰繁忙线索甲", [0.4, 0.5, 0.6], dv))
                self.assertGreaterEqual(score, 0.9)

            # 3. delete_embedding returns False without raising RuntimeError.
            self.assertFalse(dv.delete_embedding("dream_busy_claim"))

            # 4. Dreams.claim_surface(retain=False) succeeds and returns Dream text even while index_lock is busy!
            with Store(self.settings.database, read_only=True) as store:
                rec_claim = Dreams.record(store.conn.execute("SELECT * FROM historical_works WHERE id='dream_busy_claim'").fetchone())
            claimed = dreams_eng.claim_surface(rec_claim, retain=False, embedding_engine=dv)
            self.assertEqual(claimed["status"], "injected")
            self.assertIn("Dream body dream_busy_claim", claimed["text"])
            # Even with orphan cache row still in index, get_embedding MUST return None once deleted in main DB.
            self.assertIsNone(asyncio.run(dv.get_embedding("dream_busy_claim")))

            # 5. Dreams._delete_record completes cleanly without raising RuntimeError.
            with Store(self.settings.database, read_only=True) as store:
                rec_del = Dreams.record(store.conn.execute("SELECT * FROM historical_works WHERE id='dream_busy_del'").fetchone())
            dreams_eng._delete_record(rec_del, "manual_forget", embedding_engine=dv)
            self.assertIsNone(asyncio.run(dv.get_embedding("dream_busy_del")))

            # 6. privacy_delete busy index_lock HTTP 503 contract remains unchanged!
            client = self.client()
            resp_503 = self.post(client, "privacy_delete", operation_id="op-dv-busy-503")
            self.assertEqual(resp_503.status_code, 503)
        finally:
            lock_release.set()
            holder.join(timeout=5)

        # 7. Once lock is released, normal active generate / cache hit / delete works cleanly, and real model error is NOT swallowed.
        with patch.object(dv, "client", return_value=FakeEmb()):
            self.assertEqual(asyncio.run(dv.get_embedding("dream_busy_get")), [0.4, 0.5, 0.6])
            self.assertTrue(dv.delete_embedding("dream_busy_get"))
        class RealFailEmb:
            profile = {"model": "other-model"}
            def documents(self, _texts):
                raise RuntimeError("real_model_crash")
        with patch.object(dv, "client", return_value=RealFailEmb()):
            with self.assertRaisesRegex(RuntimeError, "real_model_crash"):
                asyncio.run(dv.get_embedding("dream_busy_get"))

    def test_dream_vectors_hide_and_supersede_logical_hiding_contract(self):
        import asyncio
        from datetime import datetime, timezone
        from serein.compat.dream_vectors import DreamVectors
        from serein.compat.dreams import Dreams

        for action in ("hide", "supersede"):
            with self.subTest(action=action):
                self.setUp()
                self.create_scene("scene_dv_lh", f"Hidden dream source {DERIVED}", [(FIRST, "original", CANARY)])
                refresh_index(self.settings.database, self.settings.index, ["scene_dv_lh"])
                stamp = datetime(2026, 10, 1, 12, 0, tzinfo=timezone.utc).isoformat(timespec="seconds")
                dream_id = f"dream_logical_{action}"
                with Store(self.settings.database) as store, store.transaction(immediate=True):
                    Dreams.save_record(store, {
                        "dream_id": dream_id, "generated_at": stamp, "local_date": "2026-10-01",
                        "ai_name": "AI", "dream_model": "fake", "core_affect": {"valence": 0.5, "arousal": 0.3},
                        "recall_cues": ["逻辑隐藏梦境线索"], "source_bucket_ids": ["scene_dv_lh"],
                        "material_count": 1, "surfaced": False, "surfaced_at": None,
                    }, f"Logical hidden body {DERIVED}")
                st_emb = replace(self.settings, embedding={"endpoint": "http://127.0.0.1:9", "model": "fake-emb"})
                dv = DreamVectors(st_emb)
                dv.enabled = True
                class FakeEmb:
                    profile = {"model": "fake-emb"}
                    def documents(self, _texts): return [[0.912345, 0.187654, 0.246813]]
                with patch.object(dv, "client", return_value=FakeEmb()):
                    self.assertEqual(asyncio.run(dv.get_embedding(dream_id)), [0.912345, 0.187654, 0.246813])

                client = self.client()
                self.assertEqual(self.post(client, action, operation_id=f"op-lh-{action}").status_code, 200)
                # 1. Physical cache row may remain after hide/supersede, but get_embedding MUST return None.
                with closing(sqlite3.connect(self.settings.index)) as conn:
                    self.assertIsNotNone(conn.execute("SELECT 1 FROM dream_vectors WHERE id=?", (dream_id,)).fetchone())
                self.assertIsNone(asyncio.run(dv.get_embedding(dream_id)))
                # 2. DreamEngine and HTTP APIs do not consume or leak the hidden/superseded dream.
                dreams_eng = Dreams(st_emb)
                self.assertEqual(dreams_eng.list_records(), [])
                self.assertEqual(client.get("/api/dreams", headers=AUTH).json()["records"], [])
                self.assertEqual(client.get(f"/api/dreams/{dream_id}", headers=AUTH).status_code, 404)
                # 3. Subsequent privacy_delete atomically purges the physical dream_vectors row and vector bytes.
                self.assertEqual(self.post(client, "privacy_delete", operation_id=f"op-lh-pdel-{action}").status_code, 200)
                with closing(sqlite3.connect(self.settings.index)) as conn:
                    self.assertIsNone(conn.execute("SELECT 1 FROM dream_vectors WHERE id=?", (dream_id,)).fetchone())
                index_bytes = self.settings.index.read_bytes()
                self.assertNotIn(b"0.912345", index_bytes)
                self.assertNotIn(b"0.187654", index_bytes)





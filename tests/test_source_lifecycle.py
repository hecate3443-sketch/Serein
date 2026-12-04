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

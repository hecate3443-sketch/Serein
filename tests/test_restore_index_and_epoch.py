"""C1-B2 tests: Serein index generation manifests and signed epoch transitions."""

import base64
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil
import sqlite3
import sys

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import pytest

from serein import restore
from serein.compat.raw_archive import raw_archive
from serein.config import Settings
from serein.core.source_state import ensure_tombstone_trigger
from serein.core.store import Store, encode
from serein.recall.index import Search, build_index
from serein.restore_index import manifest_path
from serein.restore_manifest import (
    EPOCH_TRANSITION_DOMAIN,
    GENESIS,
    RestoreConfig,
    RestoreError,
    parse_epoch_transition_bytes,
)

from test_lifecycle_restore import (
    CANARY,
    EVENT,
    OTHER,
    ROOT,
    SCHEMAS,
    SOURCE,
    STOPPED,
    Authority,
    b64,
    insert,
    instance,
    read_rows_from_db,
    replay,
    versioned,
    wire,
)


def _sign_transition(
    authority: Authority,
    *,
    lineage: str,
    from_epoch: str,
    from_final_seq: str,
    from_final_hash: str,
    to_epoch: str,
    key_id: str = "synthetic-key",
    signing_key: Ed25519PrivateKey | None = None,
    out_path: Path,
) -> Path:
    unsigned = {
        "manifest_version": 1,
        "kind": "epoch_transition",
        "lineage": lineage,
        "ledger_id": authority.fields["ledger_id"],
        "from_epoch": from_epoch,
        "from_final_seq": from_final_seq,
        "from_final_hash": from_final_hash,
        "to_epoch": to_epoch,
        "key_id": key_id,
    }
    key = signing_key or authority.key
    sig = key.sign(EPOCH_TRANSITION_DOMAIN + wire(unsigned))
    cert = {**unsigned, "signature": b64(sig)}
    out_path.write_bytes(wire(cert))
    return out_path


def _seed_doc(database: Path, doc_id: str, event_id: str, text: str, *, source: str = SOURCE):
    with Store(database) as store:
        store.create(doc_id, "scene", f"Title {doc_id}", text)
        src = store.add_source(encode([source, "session", event_id]), text)
        store.bind(doc_id, src)


def test_documented_epoch_transition_golden_vector():
    doc = (ROOT / "docs/phase-4e-c-index-epoch.md").read_text(encoding="utf-8")
    blocks = re.findall(r"```json\s*(\{.*?\})\s*```", doc, flags=re.S)
    vector = next(json.loads(block) for block in blocks if '"epoch-1-to-epoch-2"' in block)
    public = base64.b64decode(vector["public_key"], validate=True)
    unsigned = json.loads(vector["canonical"])
    assert wire(unsigned).decode("utf-8") == vector["canonical"]
    cert = {**unsigned, "signature": vector["signature"]}
    raw = wire(cert)
    config = RestoreConfig(
        ledger_id=unsigned["ledger_id"],
        epoch=unsigned["from_epoch"],
        lineage=unsigned["lineage"],
        signed_head=Path("/tmp/golden-head.json"),
        keys={unsigned["key_id"]: public},
    )
    parsed, cert_sha = parse_epoch_transition_bytes(raw, config)
    assert parsed == cert
    assert cert_sha == vector["certificate_sha256"]


def test_v11_to_v12_preserves_existing_restore_data_and_fks(tmp_path):
    db_path = tmp_path / "runtime" / "v11.db"
    db_path.parent.mkdir()
    versioned(db_path, 11)
    archive = raw_archive(Settings(db_path))
    insert(archive, "ev-keep", source=OTHER, text="kept active original")

    h1 = "1" * 64
    fp = "2" * 64
    with closing(sqlite3.connect(db_path)) as conn:
        conn.execute("PRAGMA foreign_keys=ON")
        ensure_tombstone_trigger(conn)
        conn.execute(
            "INSERT INTO source_restore_cursor VALUES (1,'synthetic-lineage','synthetic-ledger','epoch-1',1,?,'ready','t')",
            (h1,),
        )
        conn.execute(
            "INSERT INTO source_restore_receipts VALUES (1,'synthetic-ledger','epoch-1',?,?,?,'op-1',?,'hide','hidden',1,'t')",
            (h1, SOURCE, EVENT, fp),
        )
        conn.execute(
            "INSERT INTO source_restore_guards VALUES (?,?,'hidden',NULL,NULL,NULL,'synthetic-ledger','epoch-1',1,?)",
            (SOURCE, EVENT, h1),
        )
        conn.execute("INSERT INTO source_restore_documents VALUES ('doc-hidden',?,?)", (SOURCE, EVENT))
        conn.execute("INSERT INTO source_lifecycle_pipeline_proofs VALUES (?,?,'complete','')", (SOURCE, EVENT))
        conn.commit()

    with Store(db_path) as store:
        assert store.conn.execute("PRAGMA user_version").fetchone()[0] == 12
        assert store.conn.execute("PRAGMA foreign_key_check").fetchall() == []
        assert [tuple(r) for r in store.conn.execute("SELECT epoch, seq, operation_id FROM source_restore_receipts")] == [
            ("epoch-1", 1, "op-1"),
        ]
        assert [tuple(r) for r in store.conn.execute("SELECT source_event_id, lifecycle, epoch, seq FROM source_restore_guards")] == [
            (EVENT, "hidden", "epoch-1", 1),
        ]
        assert [tuple(r) for r in store.conn.execute("SELECT document_id FROM source_restore_documents")] == [("doc-hidden",)]
        triggers = {
            r[0] for r in store.conn.execute("SELECT name FROM sqlite_master WHERE type='trigger'")
        }
        assert {"raw_block_restored_insert", "raw_block_restored_update"} <= triggers


def test_v12_migration_rolls_back_atomically_on_fault(tmp_path, monkeypatch):
    from serein.core import store as store_module

    db_path = tmp_path / "v11-fault.db"
    versioned(db_path, 11)
    before = sha256(db_path.read_bytes()).digest()
    ddl = list(store_module.restore_v12_schema())

    def fault():
        for idx, stmt in enumerate(ddl):
            yield stmt
            if idx == 4:
                raise sqlite3.OperationalError("synthetic v12 failure")

    with monkeypatch.context() as scoped:
        scoped.setattr(store_module, "restore_v12_schema", fault)
        with pytest.raises(sqlite3.OperationalError, match="synthetic v12 failure"):
            Store(db_path)
    assert sha256(db_path.read_bytes()).digest() == before
    assert read_rows_from_db(Settings(db_path), "PRAGMA user_version") == [(11,)]
    with Store(db_path) as store:
        assert store.conn.execute("PRAGMA user_version").fetchone()[0] == 12


@pytest.mark.parametrize("action", ["hide", "supersede", "privacy_delete"])
def test_hook_without_embedding_still_filters_restored_documents(instance, tmp_path, action):
    pytest.importorskip("mcp")
    client_type = pytest.importorskip("fastapi.testclient").TestClient
    from serein.api.http import create_app

    settings, authority = instance
    indexed = replace(settings, index=tmp_path / "index" / "sealed.db")
    archive = raw_archive(indexed)
    insert(archive, EVENT, text=CANARY)
    insert(archive, "replacement", source=OTHER, text="Synthetic retained original")
    _seed_doc(indexed.database, "scene_private", EVENT, CANARY)
    _seed_doc(indexed.database, "scene_retained", "replacement", "Synthetic retained", source=OTHER)

    def recall(client, title, **options):
        result = client.post("/api/hook/recall", json={"query": title, **options})
        assert result.status_code == 200, result.text
        payload = result.json()
        assert payload["debug"]["typed_event_scene_live"]["method"] == "lexical"
        assert all(card.get("score") is None for card in payload["cards"])
        return payload["recalled_ids"]

    def open_hook():
        return client_type(create_app(indexed, token="synthetic-hook", live=True),
                           headers={"Authorization": "Bearer synthetic-hook"})

    replay(indexed, authority.publish([]))
    assert restore.rebuild_index(indexed, confirmation=STOPPED)["startup"]["status"] == "ready"
    with open_hook() as client:
        assert recall(client, "Title scene_private") == ["scene:scene_private"]
        assert recall(client, "Title scene_private", delivered_ids=["scene:scene_private"]) == []

    with closing(sqlite3.connect(indexed.database)) as conn:
        assert conn.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",)
    record = authority.record(action)
    replay(indexed, authority.publish([record]))
    assert restore.rebuild_index(indexed, confirmation=STOPPED)["startup"]["status"] == "ready"
    with open_hook() as client:
        # Simulate a stale candidate arriving after the startup check.
        with closing(sqlite3.connect(indexed.index)) as conn, conn:
            conn.execute("INSERT INTO documents VALUES ('scene_private', 'scene', 'stale')")
            conn.execute("INSERT INTO terms VALUES ('scene_private', 'title scene private', ?)",
                         (CANARY,))
        assert recall(client, "Title scene_private") == []
        assert recall(client, "Title scene_retained") == ["scene:scene_retained"]


def test_managed_index_generation_rebuild_invalidation_and_tamper_blocking(instance, tmp_path):
    settings, authority = instance
    index_path = settings.database.parent / "search.index.db"
    indexed = replace(settings, index=index_path)

    archive = raw_archive(indexed)
    insert(archive, EVENT, text=CANARY)
    insert(archive, "ev-active", source=OTHER, text="visible lantern note")
    _seed_doc(indexed.database, "doc-secret", EVENT, CANARY)
    _seed_doc(indexed.database, "doc-visible", "ev-active", "visible lantern note", source=OTHER)

    empty = authority.publish([])
    replay(indexed, empty)

    # Configured index without a sealed generation stays fail-closed.
    assert restore.status(indexed)["reason"] == "unverified_derived_storage"
    with pytest.raises(RestoreError, match="confirm_services_stopped"):
        restore.rebuild_index(indexed, confirmation="")

    rebuilt = restore.rebuild_index(indexed, confirmation=STOPPED)
    assert rebuilt["status"] == "rebuilt"
    assert rebuilt["startup"]["status"] == "ready"
    restore.require_ready(indexed)

    # Save an older copy of the index that still contains the secret doc.
    stale_backup_index = tmp_path / "stale-index-copy.db"
    stale_backup_manifest = tmp_path / "stale-manifest-copy.json"
    shutil.copy2(index_path, stale_backup_index)
    shutil.copy2(manifest_path(index_path), stale_backup_manifest)

    # Apply privacy_delete on EVENT -> old index generation immediately becomes stale!
    del_rec = authority.record("privacy_delete", event=EVENT)
    del_bundle = authority.publish([del_rec])
    assert restore.verify(indexed, del_bundle)["startup_blocker"] == "index_generation_stale"
    applied = replay(indexed, del_bundle)
    assert applied["startup"]["status"] == "blocked"
    assert applied["startup"]["reason"] == "index_generation_stale"
    with pytest.raises(RestoreError, match="index_generation_stale"):
        restore.require_ready(indexed)

    # Rebuild sealed index after privacy_delete -> secret doc purged, visible doc searchable.
    rebuilt2 = restore.rebuild_index(indexed, confirmation=STOPPED)
    assert rebuilt2["status"] == "rebuilt"
    assert rebuilt2["generation_id"] != rebuilt["generation_id"]
    assert rebuilt2["startup"]["status"] == "ready"
    restore.require_ready(indexed)
    assert CANARY.encode() not in index_path.read_bytes()
    with Search(indexed.database, index_path) as search:
        assert [item["id"] for item in search.search("lantern")["items"]] == ["doc-visible"]
        assert search.search("c1astoragecanary")["items"] == []

    # Swapping old pre-delete index file back -> fail-closed mismatch!
    current_index_bytes = index_path.read_bytes()
    current_manifest_bytes = manifest_path(index_path).read_bytes()
    shutil.copy2(stale_backup_index, index_path)
    assert restore.status(indexed)["reason"] == "index_generation_mismatch"
    shutil.copy2(stale_backup_manifest, manifest_path(index_path))
    assert restore.status(indexed)["reason"] == "index_generation_mismatch"

    # Restore valid files, then test WAL sidecar and unverified derived storage fail-closed.
    index_path.write_bytes(current_index_bytes)
    manifest_path(index_path).write_bytes(current_manifest_bytes)
    assert restore.status(indexed)["status"] == "ready"

    wal_sidecar = index_path.with_name(index_path.name + "-wal")
    wal_sidecar.write_bytes(b"stale")
    assert restore.status(indexed)["reason"] == "index_generation_mismatch"
    wal_sidecar.unlink()
    assert restore.status(indexed)["status"] == "ready"

    # Unverified embedding / dormant model-indexes / stray sibling stay strictly blocked!
    with pytest.raises(RestoreError, match="unverified_derived_storage"):
        restore.require_ready(replace(indexed, embedding={"endpoint": "http://127.0.0.1:9", "api_key_env": "K"}))
    dormant = indexed.database.parent / "model-indexes"
    dormant.mkdir()
    assert restore.status(indexed)["reason"] == "unverified_derived_storage"
    dormant.rmdir()
    stray = indexed.database.parent / "extra-cache.db"
    build_index(indexed.database, stray)
    assert restore.status(indexed)["reason"] == "unverified_derived_storage"
    stray.unlink()
    assert restore.status(indexed)["status"] == "ready"


def test_epoch_transition_preserves_guards_blocks_rollback_and_allows_new_epoch_replay(instance, tmp_path):
    settings, authority = instance
    index_path = settings.database.parent / "search.index.db"
    indexed = replace(settings, index=index_path)

    archive = raw_archive(indexed)
    ev_hide = "msg_" + "2" * 32
    ev_del = EVENT
    ev_keep = "msg_" + "3" * 32
    insert(archive, ev_hide, text="hidden in epoch one")
    insert(archive, ev_del, text=CANARY)
    insert(archive, ev_keep, source=OTHER, text="survives across epochs")
    _seed_doc(indexed.database, "doc-hide", ev_hide, "hidden in epoch one")
    _seed_doc(indexed.database, "doc-del", ev_del, CANARY)
    _seed_doc(indexed.database, "doc-keep", ev_keep, "survives across epochs", source=OTHER)

    r1 = authority.record("hide", event=ev_hide, operation_id="op-ep1-1")
    r2 = authority.record("privacy_delete", event=ev_del, previous=r1, operation_id="op-ep1-2")
    ep1_bundle = authority.publish([r1, r2])
    replay(indexed, ep1_bundle)
    restore.rebuild_index(indexed, confirmation=STOPPED)
    assert restore.status(indexed)["status"] == "ready"

    # Reject bad signature, wrong key, wrong final_seq (behind/ahead), missing confirm.
    bad_key = Ed25519PrivateKey.generate()
    bad_sig = _sign_transition(
        authority,
        lineage=indexed.restore.lineage,
        from_epoch="epoch-1",
        from_final_seq="2",
        from_final_hash=r2["record_hash"],
        to_epoch="epoch-2",
        signing_key=bad_key,
        out_path=tmp_path / "bad-sig.json",
    )
    with pytest.raises(RestoreError, match="transition_bad_signature"):
        restore.transition_epoch(indexed, bad_sig, confirmation=STOPPED)

    behind_cert = _sign_transition(
        authority,
        lineage=indexed.restore.lineage,
        from_epoch="epoch-1",
        from_final_seq="3",
        from_final_hash="a" * 64,
        to_epoch="epoch-2",
        out_path=tmp_path / "behind.json",
    )
    with pytest.raises(RestoreError, match="cursor_behind_head"):
        restore.transition_epoch(indexed, behind_cert, confirmation=STOPPED)

    valid_cert = _sign_transition(
        authority,
        lineage=indexed.restore.lineage,
        from_epoch="epoch-1",
        from_final_seq="2",
        from_final_hash=r2["record_hash"],
        to_epoch="epoch-2",
        out_path=tmp_path / "ep1-to-ep2.json",
    )
    with pytest.raises(RestoreError, match="confirm_services_stopped"):
        restore.transition_epoch(indexed, valid_cert, confirmation="")

    # Execute transition while config is still pointing to epoch-1.
    tr = restore.transition_epoch(indexed, valid_cert, confirmation=STOPPED)
    assert tr["status"] == "transitioned"
    assert tr["from_epoch"] == "epoch-1"
    assert tr["to_epoch"] == "epoch-2"
    assert tr["startup"]["status"] == "blocked"
    assert tr["startup"]["reason"] == "ledger_scope_mismatch"

    # Switch authority & config to epoch-2 genesis head.
    authority.fields["epoch"] = "epoch-2"
    ep2_empty = authority.publish([])
    ep2_settings = replace(indexed, restore=replace(indexed.restore, epoch="epoch-2"))

    # Old index from epoch-1 is immediately stale!
    assert restore.status(ep2_settings)["reason"] == "index_generation_stale"
    assert restore.verify(ep2_settings, ep2_empty)["pending"] == 0

    # Privacy-deleted event from epoch-1 CANNOT be re-ingested in epoch-2!
    assert insert(raw_archive(ep2_settings), ev_del, text="attempt resurrection")["status"] == "tombstoned"

    # Rollback to epoch-1 via a newly signed cert MUST be rejected (epoch_already_used)!
    rollback_cert = _sign_transition(
        authority,
        lineage=ep2_settings.restore.lineage,
        from_epoch="epoch-2",
        from_final_seq="0",
        from_final_hash=GENESIS,
        to_epoch="epoch-1",
        out_path=tmp_path / "rollback.json",
    )
    with pytest.raises(RestoreError, match="epoch_already_used"):
        restore.transition_epoch(ep2_settings, rollback_cert, confirmation=STOPPED)

    # Reusing an epoch-1 (source, operation_id) in epoch-2 MUST be rejected (operation_conflict)!
    dup_op = authority.record("hide", event=ev_hide, source=SOURCE, operation_id="op-ep1-1")
    dup_bundle = authority.publish([dup_op])
    with pytest.raises(RestoreError, match="operation_conflict"):
        replay(ep2_settings, dup_bundle)

    # Upgrade ev_hide (hidden at epoch-1 seq=1) to privacy_delete at epoch-2 seq=1!
    ep2_r1 = authority.record("privacy_delete", event=ev_hide, operation_id="op-ep2-1")
    ep2_bundle = authority.publish([ep2_r1])
    res = replay(ep2_settings, ep2_bundle)
    assert res["records_applied"] == 1
    assert res["startup"]["reason"] == "index_generation_stale"

    # Rebuild sealed index in epoch-2 -> ready, and only ev_keep's doc is searchable.
    rebuilt_ep2 = restore.rebuild_index(ep2_settings, confirmation=STOPPED)
    assert rebuilt_ep2["startup"]["status"] == "ready"
    restore.require_ready(ep2_settings)
    with Search(ep2_settings.database, index_path) as search:
        assert [item["id"] for item in search.search("survives")["items"]] == ["doc-keep"]
        assert search.search("hidden")["items"] == []
        assert search.search("c1astoragecanary")["items"] == []

    # Verify both epoch-1 and epoch-2 receipts coexist cleanly.
    receipts = read_rows_from_db(
        ep2_settings, "SELECT epoch, seq, action FROM source_restore_receipts ORDER BY epoch, seq"
    )
    assert receipts == [
        ("epoch-1", 1, "hide"),
        ("epoch-1", 2, "privacy_delete"),
        ("epoch-2", 1, "privacy_delete"),
    ]


def test_cli_rebuild_index_and_transition_epoch_are_sanitized(instance, tmp_path, monkeypatch, capsys, caplog):
    from serein.cli import main

    settings, authority = instance
    index_path = settings.database.parent / "cli-index.db"
    indexed = replace(settings, index=index_path)
    insert(raw_archive(indexed), EVENT, text=CANARY)
    _seed_doc(indexed.database, "doc-canary", EVENT, CANARY)

    cfg_path = tmp_path / "cfg" / "config.toml"
    cfg_path.parent.mkdir()

    def write_cfg(epoch: str):
        cfg = indexed.restore
        cfg_path.write_text(f"""
[storage]
database = {json.dumps(indexed.database.as_posix())}
index = {json.dumps(index_path.as_posix())}
[restore]
enabled = true
lineage = "{cfg.lineage}"
ledger_id = "{cfg.ledger_id}"
epoch = "{epoch}"
signed_head = {json.dumps(cfg.signed_head.as_posix())}
[restore.keys]
synthetic-key = "{b64(cfg.keys['synthetic-key'])}"
""", encoding="utf-8")

    write_cfg("epoch-1")
    r1 = authority.record("privacy_delete", event=EVENT, operation_id="op-cli-1")
    bundle = authority.publish([r1])
    replay(indexed, bundle)

    monkeypatch.setattr(
        sys, "argv", ["serein", "--config", str(cfg_path), "lifecycle-restore", "rebuild-index", "--confirm", STOPPED]
    )
    main()
    out1 = capsys.readouterr()
    assert json.loads(out1.out)["startup"]["status"] == "ready"
    assert CANARY not in out1.out + out1.err + caplog.text

    cert_path = _sign_transition(
        authority,
        lineage=indexed.restore.lineage,
        from_epoch="epoch-1",
        from_final_seq="1",
        from_final_hash=r1["record_hash"],
        to_epoch="epoch-2",
        out_path=tmp_path / "cli-transition.json",
    )
    authority.fields["epoch"] = "epoch-2"
    authority.publish([])
    write_cfg("epoch-2")

    monkeypatch.setattr(
        sys, "argv",
        ["serein", "--config", str(cfg_path), "lifecycle-restore", "transition-epoch", str(cert_path), "--confirm", STOPPED],
    )
    main()
    out2 = capsys.readouterr()
    payload2 = json.loads(out2.out)
    assert payload2["status"] == "transitioned"
    assert payload2["startup"]["reason"] == "index_generation_stale"
    assert CANARY not in out2.out + out2.err + caplog.text

    monkeypatch.setattr(
        sys, "argv", ["serein", "--config", str(cfg_path), "lifecycle-restore", "rebuild-index", "--confirm", STOPPED]
    )
    main()
    out3 = capsys.readouterr()
    assert json.loads(out3.out)["startup"]["status"] == "ready"
    assert CANARY not in out3.out + out3.err + caplog.text


def test_cross_epoch_generation_is_strictly_monotonic_and_invalidates_resume_cache(instance, tmp_path):
    from types import SimpleNamespace
    from serein import chat_resume
    from serein.core.source_state import current_generation

    settings, authority = instance
    archive = raw_archive(settings)
    ev1 = "msg_" + "a" * 32
    ev2 = "msg_" + "b" * 32
    ev3 = "msg_" + "c" * 32
    insert(archive, ev1, text="first epoch event one")
    insert(archive, ev2, text="first epoch event two")
    insert(archive, ev3, text="second epoch target")

    r1 = authority.record("hide", event=ev1, operation_id="op-gen-1")
    r2 = authority.record("privacy_delete", event=ev2, previous=r1, operation_id="op-gen-2")
    replay(settings, authority.publish([r1, r2]))
    gen_ep1 = current_generation(settings.database)
    assert gen_ep1 == 2

    services = SimpleNamespace(_settings=settings)
    context = SimpleNamespace(_turn_injection_messages_digest=lambda msgs: "digest-1")
    messages = [{"role": "user", "content": "hi"}]
    saved_ep1 = {
        "source_generation": gen_ep1,
        "source_count": 1,
        "source_digest": "digest-1",
        "context": "cached context before transition",
    }
    chat_resume.remember(services, "win-1", saved_ep1)
    assert chat_resume.retained(services, "win-1", messages, context) == saved_ep1

    # Empty epoch transition must advance generation and immediately invalidate cache.
    cert = _sign_transition(
        authority,
        lineage=settings.restore.lineage,
        from_epoch="epoch-1",
        from_final_seq="2",
        from_final_hash=r2["record_hash"],
        to_epoch="epoch-2",
        out_path=tmp_path / "gen-ep1-to-ep2.json",
    )
    restore.transition_epoch(settings, cert, confirmation=STOPPED)
    gen_transition = current_generation(settings.database)
    assert gen_transition > gen_ep1
    assert chat_resume.retained(services, "win-1", messages, context) is None

    # Save a new cache entry after transition, then apply epoch-2 seq=1 (<= old max seq=2).
    saved_ep2_empty = {
        "source_generation": gen_transition,
        "source_count": 1,
        "source_digest": "digest-1",
        "context": "cached context before ep2 seq1",
    }
    chat_resume.remember(services, "win-1", saved_ep2_empty)
    assert chat_resume.retained(services, "win-1", messages, context) == saved_ep2_empty

    authority.fields["epoch"] = "epoch-2"
    ep2_settings = replace(settings, restore=replace(settings.restore, epoch="epoch-2"))
    ep2_r1 = authority.record("privacy_delete", event=ev3, operation_id="op-gen-3")
    assert ep2_r1["seq"] == "1"
    replay(ep2_settings, authority.publish([ep2_r1]))

    gen_ep2_seq1 = current_generation(ep2_settings.database)
    assert gen_ep2_seq1 > gen_transition
    assert chat_resume.retained(services, "win-1", messages, context) is None


def test_rebuild_index_with_hide_and_supersede_allows_normal_recall_and_search(instance):
    from serein.application import Application
    from serein.recall.index import REMOVED_TABLE
    from serein.recall.service import Recall

    settings, authority = instance
    index_path = settings.database.parent / "recall-safe.index.db"
    indexed = replace(settings, index=index_path)

    archive = raw_archive(indexed)
    ev_hide = "msg_" + "4" * 32
    ev_super = "msg_" + "5" * 32
    ev_del = "msg_" + "6" * 32
    ev_keep = "msg_" + "7" * 32
    insert(archive, ev_hide, text="hidden cedar melody")
    insert(archive, ev_super, text="superseded amber draft")
    insert(archive, "replacement", source=OTHER, text="replacement amber final")
    insert(archive, ev_del, text=CANARY)
    insert(archive, ev_keep, source=OTHER, text="active harbor lantern")

    _seed_doc(indexed.database, "doc-hide", ev_hide, "hidden cedar melody")
    _seed_doc(indexed.database, "doc-super", ev_super, "superseded amber draft")
    _seed_doc(indexed.database, "doc-rep", "replacement", "replacement amber final", source=OTHER)
    _seed_doc(indexed.database, "doc-del", ev_del, CANARY)
    _seed_doc(indexed.database, "doc-keep", ev_keep, "active harbor lantern", source=OTHER)

    r1 = authority.record("hide", event=ev_hide, operation_id="op-rec-1")
    r2 = authority.record("supersede", event=ev_super, previous=r1, operation_id="op-rec-2")
    r3 = authority.record("privacy_delete", event=ev_del, previous=r2, operation_id="op-rec-3")
    replay(indexed, authority.publish([r1, r2, r3]))
    rebuilt = restore.rebuild_index(indexed, confirmation=STOPPED)
    assert rebuilt["startup"]["status"] == "ready"

    # lifecycle_removed_documents must NOT contain hidden/superseded active-row docs.
    with closing(sqlite3.connect(index_path.resolve().as_uri() + "?mode=ro", uri=True)) as idx_conn:
        removed = {row[0] for row in idx_conn.execute(f"SELECT id FROM {REMOVED_TABLE}")}
    assert "doc-hide" not in removed
    assert "doc-super" not in removed

    # Normal Application.services.search() and Recall.run() pass reconcile_deleted() cleanly.
    app = Application(indexed)
    assert [item["id"] for item in app.services.search("lantern", mode="lookup")["items"]] == ["doc-keep"]
    assert [item["id"] for item in app.services.search("amber", mode="lookup")["items"]] == ["doc-rep"]
    assert app.services.search("cedar", mode="lookup")["items"] == []
    assert app.services.search("c1astoragecanary", mode="lookup")["items"] == []

    recall = Recall(indexed)
    hit_keep = recall.run("harbor lantern", mode="lookup", method="lexical")
    assert hit_keep["selected_refs"] == ["scene:doc-keep"]
    hit_rep = recall.run("amber", mode="lookup", method="lexical")
    assert hit_rep["selected_refs"] == ["scene:doc-rep"]
    hit_hide = recall.run("cedar melody", mode="lookup", method="lexical")
    assert hit_hide["selected_refs"] == []
    hit_del = recall.run("c1astoragecanary", mode="lookup", method="lexical")
    assert hit_del["selected_refs"] == []


def test_independent_index_dir_blocks_stray_files_links_and_cleans_failed_staging_sidecars(
    instance, tmp_path, monkeypatch
):
    import os
    import subprocess
    from serein import restore_index

    settings, authority = instance
    index_dir = tmp_path / "dedicated-index"
    index_path = index_dir / "search.index.db"
    indexed = replace(settings, index=index_path)

    insert(raw_archive(indexed), "ev-ind", source=OTHER, text="independent index doc")
    _seed_doc(indexed.database, "doc-ind", "ev-ind", "independent index doc", source=OTHER)
    replay(indexed, authority.publish([]))

    assert restore.rebuild_index(indexed, confirmation=STOPPED)["startup"]["status"] == "ready"
    restore.require_ready(indexed)

    # Unregistered stray file in independent index_dir -> fail-closed blocked!
    stray_file = index_dir / "stray-cache.sqlite"
    stray_file.write_bytes(b"stray")
    assert restore.status(indexed)["reason"] == "unverified_derived_storage"
    stray_file.unlink()
    assert restore.status(indexed)["status"] == "ready"

    # Unregistered subdirectory in independent index_dir -> fail-closed blocked!
    stray_sub = index_dir / "dormant-sub"
    stray_sub.mkdir()
    assert restore.status(indexed)["reason"] == "unverified_derived_storage"
    stray_sub.rmdir()
    assert restore.status(indexed)["status"] == "ready"

    # Symlink or Windows directory junction in index parent chain -> rejected on build & status!
    linked_parent = tmp_path / "linked-index-dir"
    linked_created = False
    try:
        linked_parent.symlink_to(index_dir, target_is_directory=True)
        linked_created = True
    except OSError:
        if os.name == "nt":
            res = subprocess.run(
                ["cmd", "/c", "mklink", "/J", str(linked_parent), str(index_dir)],
                capture_output=True,
            )
            linked_created = res.returncode == 0
    if linked_created:
        via_link = replace(indexed, index=linked_parent / "search.index.db")
        assert restore.status(via_link)["reason"] == "index_generation_mismatch"
        with pytest.raises(RestoreError, match="index_path_invalid"):
            restore.rebuild_index(via_link, confirmation=STOPPED)
        linked_parent.rmdir()

    # Simulated mid-build failure leaving staging sidecars must clean up all staging artifacts.
    real_has_sidecars = restore_index._has_sidecars

    def inject_staging_sidecars(path):
        if ".tmp" in Path(path).name:
            for suffix in ("-journal", "-wal", "-shm"):
                Path(path).with_name(Path(path).name + suffix).write_bytes(b"transient")
            return True
        return real_has_sidecars(path)

    before_entries = {p.name for p in index_dir.iterdir()}
    monkeypatch.setattr(restore_index, "_has_sidecars", inject_staging_sidecars)
    with pytest.raises(RestoreError, match="index_rebuild_failed"):
        restore.rebuild_index(indexed, confirmation=STOPPED)
    monkeypatch.undo()
    assert {p.name for p in index_dir.iterdir()} == before_entries
    assert restore.status(indexed)["status"] == "ready"


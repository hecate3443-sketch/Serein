"""Wire format and trust checks for Serein lifecycle restore v1."""

import base64
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import stat

from .core.store import digest, encode
from .source_lifecycle import ACTIONS, IDENTIFIER, V4_SOURCE, tombstone_id


VERSION = 1
GENESIS = "0" * 64
RECORD_DOMAIN = b"serein-lifecycle-restore-v1/record\0"
HEAD_DOMAIN = b"serein-lifecycle-restore-v1/head\0"
MAX_SEQ = 2**63 - 1
HEX = re.compile(r"[0-9a-f]{64}")
SEQ = re.compile(r"0|[1-9][0-9]{0,18}")
SCOPE = {"manifest_version", "ledger_id", "epoch", "seq"}
RECORD_FIELDS = SCOPE | {
    "prev_hash", "action", "source", "source_event_id", "operation_id",
    "request_fingerprint", "record_hash",
}
HEAD_FIELDS = SCOPE | {"record_hash", "key_id", "signature"}


class RestoreError(ValueError):
    """A fixed diagnostic that can be logged without exposing input data."""


@dataclass(frozen=True)
class RestoreConfig:
    ledger_id: str
    epoch: str
    lineage: str
    signed_head: Path
    keys: dict[str, bytes] = field(repr=False)


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _base64(value, length, reason):
    if not isinstance(value, str):
        raise RestoreError(reason)
    try:
        decoded = base64.b64decode(value, validate=True)
    except ValueError:
        raise RestoreError(reason) from None
    if len(decoded) != length or base64.b64encode(decoded).decode("ascii") != value:
        raise RestoreError(reason)
    return decoded


def config_from_toml(raw):
    if not isinstance(raw, dict) or type(raw.get("enabled", False)) is not bool:
        raise RestoreError("restore_config_invalid")
    if not raw.get("enabled"):
        return None
    if (raw.keys() != {"enabled", "ledger_id", "epoch", "lineage", "signed_head", "keys"}
            or not all(_matches(IDENTIFIER, raw[k]) for k in ("ledger_id", "epoch", "lineage"))
            or not isinstance(raw["keys"], dict) or not raw["keys"]
            or not all(_matches(IDENTIFIER, k) for k in raw["keys"])
            or not isinstance(raw["signed_head"], str) or not Path(raw["signed_head"]).is_absolute()):
        raise RestoreError("restore_config_invalid")
    return RestoreConfig(
        raw["ledger_id"], raw["epoch"], raw["lineage"], Path(raw["signed_head"]),
        {key: _base64(value, 32, "restore_config_invalid") for key, value in raw["keys"].items()},
    )


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _reject_number(_):
    raise ValueError


def _read(path, limit, reason):
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            raise OSError
        with path.open("rb") as file:
            data = file.read(limit + 1)
    except (OSError, ValueError):
        raise RestoreError(reason + "_unreadable") from None
    if len(data) > limit:
        raise RestoreError(reason + "_too_large")
    try:
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_object,
                           parse_float=_reject_number, parse_constant=_reject_number)
        if encode(value).encode("utf-8") != data:
            raise ValueError
    except (ValueError, RecursionError):
        raise RestoreError(reason + "_invalid_json") from None
    return value


def _scope(value, config, reason):
    if (type(value["manifest_version"]) is not int or value["manifest_version"] != VERSION
            or not _matches(IDENTIFIER, value["ledger_id"]) or not _matches(IDENTIFIER, value["epoch"])
            or not _matches(SEQ, value["seq"]) or int(value["seq"]) > MAX_SEQ
            or not _matches(HEX, value["record_hash"])):
        raise RestoreError(reason)
    if (value["ledger_id"], value["epoch"]) != (config.ledger_id, config.epoch):
        raise RestoreError("ledger_scope_mismatch")


def _head_payload(head, config):
    if not isinstance(head, dict) or head.keys() != HEAD_FIELDS:
        raise RestoreError("head_invalid")
    _scope(head, config, "head_invalid")
    if (head["seq"] == "0") != (head["record_hash"] == GENESIS):
        raise RestoreError("head_invalid")
    if not _matches(IDENTIFIER, head["key_id"]):
        raise RestoreError("head_invalid")
    signature = _base64(head["signature"], 64, "head_invalid_signature_encoding")
    return HEAD_DOMAIN + encode({k: head[k] for k in HEAD_FIELDS - {"signature"}}).encode("utf-8"), signature


def _managed_roots(settings):
    database = Path(settings.database)
    roots = {database.absolute().parent, database.resolve().parent}
    deployments = {parent.parent for parent in roots}
    if settings.config_file is not None:
        deployments.update((settings.config_file.parent, settings.config_file.parent / "deploy"))
    for deploy in deployments:
        # The native deployment archive includes these siblings as well as runtime.
        roots.update(deploy / name for name in (
            "runtime", "backups", "secrets", "config.toml", ".env", "installation.json"))
    for path in (settings.index, settings.source.get("database"), settings.recall.get("germany_policy_file")):
        if path:
            roots.add(Path(path).parent)
    return roots


def read_head(settings):
    config = settings.restore
    try:
        original = config.signed_head
        path = original.resolve(strict=True)
        roots = _managed_roots(settings)
        inside = any(original.absolute().is_relative_to(root.absolute())
                     or path.is_relative_to(root.resolve()) for root in roots)
        if not original.is_absolute() or inside or path.stat().st_nlink > 1:
            raise RestoreError("head_path_not_external")
    except FileNotFoundError:
        raise RestoreError("head_missing") from None
    except (OSError, RuntimeError, TypeError, ValueError) as exc:
        if isinstance(exc, RestoreError):
            raise
        raise RestoreError("head_path_unavailable") from None
    head = _read(path, 4096, "head")
    payload, signature = _head_payload(head, config)
    public_key = config.keys.get(head["key_id"])
    if public_key is None:
        raise RestoreError("head_unknown_key")
    try:
        from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
    except ImportError:
        raise RestoreError("ed25519_unavailable") from None
    try:
        Ed25519PublicKey.from_public_bytes(public_key).verify(signature, payload)
    except UnsupportedAlgorithm:
        raise RestoreError("ed25519_unavailable") from None
    except (InvalidSignature, ValueError):
        raise RestoreError("head_bad_signature") from None
    return head


def _record(record, config):
    if not isinstance(record, dict) or not isinstance(record.get("action"), str):
        raise RestoreError("record_invalid")
    action = record["action"]
    extra = {"supersede": {"replacement"}, "privacy_delete": {"tombstone_id"}}.get(action, set())
    if action not in ACTIONS or record.keys() != RECORD_FIELDS | extra:
        raise RestoreError("record_invalid")
    _scope(record, config, "record_invalid")
    if (record["seq"] == "0" or record["record_hash"] == GENESIS
            or not _matches(HEX, record["prev_hash"])
            or not _matches(HEX, record["request_fingerprint"])
            or not _matches(V4_SOURCE, record["source"])
            or not all(_matches(IDENTIFIER, record[k]) for k in ("source_event_id", "operation_id"))):
        raise RestoreError("record_invalid")
    identity = (record["source"], record["source_event_id"])
    if action == "supersede":
        replacement = record["replacement"]
        if (not isinstance(replacement, dict) or replacement.keys() != {"source", "source_event_id"}
                or not _matches(V4_SOURCE, replacement["source"])
                or not _matches(IDENTIFIER, replacement["source_event_id"])
                or (replacement["source"], replacement["source_event_id"]) == identity):
            raise RestoreError("record_invalid_replacement")
    if action == "privacy_delete" and record["tombstone_id"] != tombstone_id(*identity):
        raise RestoreError("record_invalid_tombstone")
    payload = encode({k: v for k, v in record.items() if k != "record_hash"}).encode("utf-8")
    if digest(RECORD_DOMAIN + payload) != record["record_hash"]:
        raise RestoreError("record_hash_mismatch")


def read_bundle(path, config, head):
    bundle = _read(Path(path), 64 * 1024 * 1024, "bundle")
    if not isinstance(bundle, dict) or bundle.keys() != {"records", "signed_head"}:
        raise RestoreError("bundle_invalid")
    if _head_payload(bundle["signed_head"], config) != _head_payload(head, config):
        raise RestoreError("bundle_head_mismatch")
    records = bundle["records"]
    if not isinstance(records, list):
        raise RestoreError("bundle_invalid")
    operations = set()
    for i, record in enumerate(records):
        _record(record, config)
        key = (record["source"], record["operation_id"])
        if key in operations:
            raise RestoreError("operation_conflict")
        operations.add(key)
        if i:
            previous = records[i - 1]
            if int(record["seq"]) != int(previous["seq"]) + 1 or record["prev_hash"] != previous["record_hash"]:
                raise RestoreError("record_chain_mismatch")
        elif (record["seq"] == "1") != (record["prev_hash"] == GENESIS):
            raise RestoreError("record_chain_mismatch")
    if records and (records[-1]["seq"], records[-1]["record_hash"]) != (head["seq"], head["record_hash"]):
        raise RestoreError("bundle_head_mismatch")
    return records

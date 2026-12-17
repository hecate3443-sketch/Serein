"""Wire format and trust checks for Serein lifecycle restore v1."""

import base64
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import re
import stat
import sys

from .core.store import digest, encode
from .source_lifecycle import ACTIONS, IDENTIFIER, V4_SOURCE, tombstone_id


VERSION = 1
GENESIS = "0" * 64
RECORD_DOMAIN = b"serein-lifecycle-restore-v1/record\0"
HEAD_DOMAIN = b"serein-lifecycle-restore-v1/head\0"
EPOCH_TRANSITION_DOMAIN = b"serein-lifecycle-epoch-transition-v1\0"
EPOCH_TRANSITION_KIND = "epoch_transition"
MAX_SEQ = 2**63 - 1
MAX_RECORDS = 4096
MAX_RECORD_BYTES = 1536
MAX_HEAD_BYTES = 4096
MAX_TRANSITION_BYTES = 4096
MAX_BUNDLE_BYTES = MAX_RECORDS * (MAX_RECORD_BYTES + 1) + MAX_HEAD_BYTES + 32
CONFIG_FIELDS = {"enabled", "ledger_id", "epoch", "lineage", "signed_head", "keys"}
HEX = re.compile(r"[0-9a-f]{64}")
SEQ = re.compile(r"0|[1-9][0-9]{0,18}")
SCOPE = {"manifest_version", "ledger_id", "epoch", "seq"}
RECORD_FIELDS = SCOPE | {
    "prev_hash", "action", "source", "source_event_id", "operation_id",
    "request_fingerprint", "record_hash",
}
HEAD_FIELDS = SCOPE | {"record_hash", "key_id", "signature"}
EPOCH_TRANSITION_FIELDS = {
    "manifest_version", "kind", "lineage", "ledger_id", "from_epoch",
    "from_final_seq", "from_final_hash", "to_epoch", "key_id", "signature",
}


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
    if (not isinstance(raw, dict) or type(raw.get("enabled")) is not bool
            or raw.keys() - CONFIG_FIELDS or (raw["enabled"] and raw.keys() != CONFIG_FIELDS)):
        raise RestoreError("restore_config_invalid")
    if (any(key in raw and not _matches(IDENTIFIER, raw[key]) for key in ("ledger_id", "epoch", "lineage"))
            or ("signed_head" in raw and (not isinstance(raw["signed_head"], str)
                or not Path(raw["signed_head"]).is_absolute()))):
        raise RestoreError("restore_config_invalid")
    keys = raw.get("keys", {})
    if "keys" in raw and (not isinstance(keys, dict) or not keys or not all(_matches(IDENTIFIER, k) for k in keys)):
        raise RestoreError("restore_config_invalid")
    public_keys = {key: _base64(value, 32, "restore_config_invalid") for key, value in keys.items()}
    if not raw["enabled"]:
        return None
    return RestoreConfig(raw["ledger_id"], raw["epoch"], raw["lineage"], Path(raw["signed_head"]), public_keys)


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError
        result[key] = value
    return result


def _reject_number(_):
    raise ValueError


def _open_descriptor(path):
    return os.open(path, os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0))


def _bounded_bytes(file, limit, reason):
    data = file.read(limit + 1)
    if len(data) > limit:
        raise RestoreError(reason + "_too_large")
    return data


def _canonical_json(data, reason):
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
    database_roots = {database.absolute().parent, database.resolve().parent}
    roots = database_roots | set(settings.restore_roots)
    deployments = {parent.parent for parent in database_roots}
    if settings.config_file is not None:
        config = settings.config_file
        directories = {config.absolute().parent, config.resolve().parent}
        roots.update(directories)
        deployments.update(directories | {parent / "deploy" for parent in directories})
    for deploy in deployments:
        roots.update(deploy / name for name in (
            "runtime", "backups", "logs", "log", "secrets", "config.toml", ".env", "installation.json"))
    for path in (settings.index, settings.source.get("database"), settings.recall.get("routing_file"),
                 settings.recall.get("germany_policy_file"), settings.background.get("germany_config_file")):
        if path:
            roots.update((Path(path).absolute().parent, Path(path).resolve().parent))
    return roots


def _ordinary_path(path):
    if not path.is_absolute():
        return False
    if os.name != "nt":
        return True
    # Only local DOS drives can name the authority on Windows. The extended
    # DOS prefix returned by Windows itself is stripped in _opened_path.
    return (re.fullmatch(r"[A-Za-z]:", path.drive) is not None
            and not any(":" in part or Path(part).is_reserved() for part in path.parts[1:]))


def _opened_path(descriptor):
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        import msvcrt

        final_name = ctypes.WinDLL("kernel32", use_last_error=True).GetFinalPathNameByHandleW
        final_name.argtypes = (wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD)
        final_name.restype = wintypes.DWORD
        buffer = ctypes.create_unicode_buffer(32768)
        size = final_name(msvcrt.get_osfhandle(descriptor), buffer, len(buffer), 0)
        if not 0 < size < len(buffer):
            raise OSError(ctypes.get_last_error(), "opened file path unavailable")
        return Path(buffer.value.removeprefix("\\\\?\\"))
    if sys.platform.startswith("linux"):
        return Path(os.readlink(f"/proc/self/fd/{descriptor}"))
    import fcntl
    if hasattr(fcntl, "F_GETPATH"):
        return Path(os.fsdecode(fcntl.fcntl(descriptor, fcntl.F_GETPATH, bytes(1024)).split(b"\x00", 1)[0]))
    raise OSError("opened file path unavailable")


def _check_head_handle(file, original, settings):
    info = os.fstat(file.fileno())
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RestoreError("head_path_not_external")
    actual = _opened_path(file.fileno())
    if not _ordinary_path(actual):
        raise RestoreError("head_path_not_external")
    if not os.path.samestat(info, actual.stat()) or not os.path.samestat(info, original.stat()):
        raise RestoreError("head_path_changed")

    # Directory IDs also match aliases that use another drive letter, a short
    # NTFS name or a junction. Compare both the apparent and opened locations.
    managed = _managed_roots(settings)
    physical = {root.resolve() for root in managed}
    apparent = Path(os.path.normpath(os.path.abspath(original)))
    apparent_roots = {Path(os.path.normpath(os.path.abspath(root))) for root in managed}
    if any(apparent.is_relative_to(root) for root in apparent_roots) or any(
            actual.is_relative_to(root) for root in physical):
        raise RestoreError("head_path_not_external")
    ancestors = {(parent_info.st_dev, parent_info.st_ino)
                 for parent_info in (parent.stat() for parent in actual.parents)}
    for root in physical:
        try:
            info = root.stat()
        except FileNotFoundError:
            continue
        if (info.st_dev, info.st_ino) in ancestors:
            raise RestoreError("head_path_not_external")
    return actual


def _head_bytes(settings):
    path = settings.restore.signed_head
    if not _ordinary_path(path):
        raise RestoreError("head_path_not_external")
    try:
        with os.fdopen(_open_descriptor(path), "rb") as file:
            actual = _check_head_handle(file, path, settings)
            before = os.fstat(file.fileno())
            data = _bounded_bytes(file, MAX_HEAD_BYTES, "head")
            after = os.fstat(file.fileno())
            if (_check_head_handle(file, path, settings) != actual
                    or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns)):
                raise RestoreError("head_path_changed")
    except FileNotFoundError:
        raise RestoreError("head_missing") from None
    except (OSError, RuntimeError):
        raise RestoreError("head_path_unavailable") from None
    return data


def _verify_ed25519(public_key, signature, payload, bad_reason):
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
        raise RestoreError(bad_reason) from None


def read_head(settings):
    config = settings.restore
    head = _canonical_json(_head_bytes(settings), "head")
    payload, signature = _head_payload(head, config)
    public_key = config.keys.get(head["key_id"])
    if public_key is None:
        raise RestoreError("head_unknown_key")
    _verify_ed25519(public_key, signature, payload, "head_bad_signature")
    return head


def parse_epoch_transition_bytes(data, config):
    cert = _canonical_json(data, "transition")
    if not isinstance(cert, dict) or cert.keys() != EPOCH_TRANSITION_FIELDS:
        raise RestoreError("transition_invalid")
    if (type(cert["manifest_version"]) is not int or cert["manifest_version"] != VERSION
            or cert["kind"] != EPOCH_TRANSITION_KIND
            or not all(_matches(IDENTIFIER, cert[k]) for k in ("lineage", "ledger_id", "from_epoch", "to_epoch", "key_id"))
            or cert["from_epoch"] == cert["to_epoch"]
            or not _matches(SEQ, cert["from_final_seq"]) or int(cert["from_final_seq"]) > MAX_SEQ
            or not _matches(HEX, cert["from_final_hash"])
            or (cert["from_final_seq"] == "0") != (cert["from_final_hash"] == GENESIS)):
        raise RestoreError("transition_invalid")
    if cert["lineage"] != config.lineage:
        raise RestoreError("lineage_mismatch")
    if cert["ledger_id"] != config.ledger_id:
        raise RestoreError("ledger_scope_mismatch")
    if config.epoch not in (cert["from_epoch"], cert["to_epoch"]):
        raise RestoreError("ledger_scope_mismatch")
    signature = _base64(cert["signature"], 64, "transition_invalid_signature_encoding")
    public_key = config.keys.get(cert["key_id"])
    if public_key is None:
        raise RestoreError("transition_unknown_key")
    unsigned = {k: cert[k] for k in EPOCH_TRANSITION_FIELDS - {"signature"}}
    payload = EPOCH_TRANSITION_DOMAIN + encode(unsigned).encode("utf-8")
    _verify_ed25519(public_key, signature, payload, "transition_bad_signature")
    return cert, digest(data)


def read_epoch_transition(path, config):
    try:
        with os.fdopen(_open_descriptor(Path(path)), "rb") as file:
            info = os.fstat(file.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise OSError
            if info.st_size > MAX_TRANSITION_BYTES:
                raise RestoreError("transition_too_large")
            data = _bounded_bytes(file, MAX_TRANSITION_BYTES, "transition")
    except OSError:
        raise RestoreError("transition_unreadable") from None
    return parse_epoch_transition_bytes(data, config)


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
    try:
        with os.fdopen(_open_descriptor(Path(path)), "rb") as file:
            info = os.fstat(file.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise OSError
            if info.st_size > MAX_BUNDLE_BYTES:
                raise RestoreError("bundle_too_large")
            data = _bounded_bytes(file, MAX_BUNDLE_BYTES, "bundle")
    except OSError:
        raise RestoreError("bundle_unreadable") from None

    prefix = b'{"records":['
    suffix = b'],"signed_head":' + encode(head).encode("utf-8") + b"}"
    if not data.startswith(prefix) or not data.endswith(b"}"):
        raise RestoreError("bundle_invalid_json")
    if not data.endswith(suffix):
        raise RestoreError("bundle_head_mismatch")
    start, stop = len(prefix), len(data) - len(suffix)
    if start > stop:
        raise RestoreError("bundle_invalid_json")
    # V1 has no arrays or free strings in a record. Only the boundary between
    # two top-level record objects can contain this delimiter in canonical v1.
    delimiter = b'},{"'
    if data.count(delimiter, start, stop) >= MAX_RECORDS:
        raise RestoreError("bundle_too_many_records")
    records = []
    operations = set()
    while start < stop:
        split = data.find(delimiter, start, min(stop, start + MAX_RECORD_BYTES + len(delimiter)))
        end = stop if split == -1 else split + 1
        if end - start > MAX_RECORD_BYTES:
            raise RestoreError("bundle_record_too_large")
        record = _canonical_json(data[start:end], "bundle")
        _record(record, config)
        key = (record["source"], record["operation_id"])
        if key in operations:
            raise RestoreError("operation_conflict")
        operations.add(key)
        if records:
            previous = records[-1]
            if int(record["seq"]) != int(previous["seq"]) + 1 or record["prev_hash"] != previous["record_hash"]:
                raise RestoreError("record_chain_mismatch")
        elif (record["seq"] == "1") != (record["prev_hash"] == GENESIS):
            raise RestoreError("record_chain_mismatch")
        records.append(record)
        start = end + 1
    if records and (records[-1]["seq"], records[-1]["record_hash"]) != (head["seq"], head["record_hash"]):
        raise RestoreError("bundle_head_mismatch")
    return records

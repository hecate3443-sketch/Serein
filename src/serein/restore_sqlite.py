"""Admit only SQLite images whose contents do not depend on a WAL."""

from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import stat
import struct

from .restore_manifest import RestoreError


# Bound inspection by the size of the recovery log, independent of main DB
# size. 512 MiB allows ~130,000 ordinary 4 KiB pages in one WAL. The separate
# frame limit also bounds logs full of small pages. An index for that many
# frames uses ~2 MiB, with room here for retained SHM segments.
MAX_WAL_BYTES = 512 * 1024 * 1024
MAX_WAL_FRAMES = 256 * 1024
MAX_SHM_BYTES = 4 * 1024 * 1024
_WAL_VERSION = 3007000
_WAL_HEADER_SIZE = 32
_FRAME_HEADER_SIZE = 24
_INDEX_PAGE_SIZE = 32 * 1024
_INDEX_HEADER_SIZE = 48


def _file_key(info, *, shared=False):
    key = (info.st_dev, info.st_ino, info.st_size)
    return key if shared else (*key, info.st_mtime_ns)


def _stamp(path, *, sidecar=False, shared=False):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RestoreError("wal_sidecar_invalid" if sidecar else "database_path_invalid")
    return _file_key(info, shared=shared)


def _companion(path, suffix):
    return path.with_name(path.name + suffix)


def _file_state(path):
    return (_stamp(path), _stamp(_companion(path, "-wal"), sidecar=True),
            _stamp(_companion(path, "-shm"), sidecar=True, shared=True),
            _stamp(_companion(path, "-journal"), sidecar=True))


def _read_prefix(path, expected, size, *, shared=False):
    with path.open("rb") as file:
        if _file_key(os.fstat(file.fileno()), shared=shared) != expected:
            raise RestoreError("database_journal_changed")
        data = file.read(size)
        if _file_key(os.fstat(file.fileno()), shared=shared) != expected:
            raise RestoreError("database_journal_changed")
    return data


def _need(condition):
    if not condition:
        raise RestoreError("wal_sidecar_invalid")


def _empty_index(shm, size, page_size):
    _need(size == _INDEX_PAGE_SIZE and len(shm) == size)
    header = shm[:_INDEX_HEADER_SIZE]
    _need(header == shm[_INDEX_HEADER_SIZE:2 * _INDEX_HEADER_SIZE])
    # Inspect only the SQLite wal-index header for an empty WAL. No frame or
    # hash-slot interpretation is needed when the index describes zero pages.
    version, _, _, initialized, _, encoded_page, frames, pages = struct.unpack_from("=IIIBBHII", header)
    _need(version == _WAL_VERSION and initialized == 1
          and encoded_page in (0, 1 if page_size == 65536 else page_size) and frames == 0)
    first = second = 0
    for left, right in struct.iter_unpack("=II", header[:40]):
        first = (first + left + second) & 0xffffffff
        second = (second + right + first) & 0xffffffff
    _need((first, second) == struct.unpack_from("=II", header, 40))
    # A TRUNCATE checkpoint can leave an empty WAL with the previous epoch's
    # index. Wait for that connection to close and retire its sidecars.
    if pages or any(header[24:40]) or any(shm[96:100]) or any(shm[128:]):
        raise RestoreError("wal_requires_delete_mode")
    # Reader marks and lock bytes are SQLite runtime state. Bind everything
    # else, even if a same-size edit leaves the timestamps unchanged.
    return sha256(shm[:100] + shm[128:]).digest()


def _check_wal_size(wal_size, shm_size, page_size):
    if wal_size > MAX_WAL_BYTES:
        raise RestoreError("wal_too_large")
    if shm_size > MAX_SHM_BYTES:
        raise RestoreError("wal_index_too_large")
    _need(shm_size >= _INDEX_PAGE_SIZE and shm_size % _INDEX_PAGE_SIZE == 0)
    if wal_size:
        _need(wal_size >= _WAL_HEADER_SIZE)
        frames, remainder = divmod(wal_size - _WAL_HEADER_SIZE, _FRAME_HEADER_SIZE + page_size)
        if frames > MAX_WAL_FRAMES:
            raise RestoreError("wal_too_many_frames")
        _need(remainder == 0)


@dataclass(frozen=True)
class Journal:
    path: Path
    mode: str
    files: tuple
    main_header: bytes
    index_digest: bytes | None = None

    def unchanged(self):
        try:
            current = inspect_journal(self.path)
        except (OSError, RestoreError):
            raise RestoreError("database_journal_changed") from None
        if current != self:
            raise RestoreError("database_journal_changed")

    def readonly_uri(self):
        uri = self.path.as_uri() + "?mode=ro"
        # We have checked that there are no WAL bytes. Read just the main
        # image, without letting SQLite create files or touch the live SHM.
        return uri + "&immutable=1" if self.mode != "delete" else uri


def inspect_journal(path):
    state = _file_state(path)
    main, wal, shm, rollback = state
    if main is None:
        raise FileNotFoundError
    if rollback is not None:
        raise RestoreError("rollback_journal_present")
    header = _read_prefix(path, main, 100)
    if len(header) != 100 or not header.startswith(b"SQLite format 3\x00"):
        raise RestoreError("database_unavailable")
    page_size = int.from_bytes(header[16:18], "big")
    page_size = 65536 if page_size == 1 else page_size
    if not (512 <= page_size <= 65536 and page_size & (page_size - 1) == 0
            and main[2] >= page_size and main[2] % page_size == 0):
        raise RestoreError("database_unavailable")

    versions = header[18:20]
    digest = None
    if versions == b"\x01\x01" and wal is None and shm is None:
        mode = "delete"
    else:
        _need(versions == b"\x02\x02")
        if wal is None and shm is None:
            mode = "clean_wal"
        else:
            _need(wal is not None and shm is not None)
            _check_wal_size(wal[2], shm[2], page_size)
            if wal[2]:
                # SQLite owns transaction, shrink, tail and checkpoint
                # semantics. WAL/SHM salts do not bind the pair to this main
                # file. A nonempty WAL needs trusted offline maintenance.
                raise RestoreError("wal_requires_delete_mode")
            mode = "empty_wal"
            data = _read_prefix(_companion(path, "-shm"), shm, _INDEX_PAGE_SIZE, shared=True)
            digest = _empty_index(data, shm[2], page_size)

    if state != _file_state(path):
        raise RestoreError("database_journal_changed")
    return Journal(path, mode, state, header, digest)

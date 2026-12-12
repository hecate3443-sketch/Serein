"""Inspect SQLite journals before any recovery connection can change them."""

from dataclasses import dataclass
from pathlib import Path
import stat
import struct
import sys

from .restore_manifest import RestoreError


_SQLITE_HEADER = b"SQLite format 3\0"
_WAL_VERSION = 3007000
_WAL_HEADER_SIZE = 32
_FRAME_HEADER_SIZE = 24
_INDEX_PAGE_SIZE = 32768
_INDEX_HEADER_SIZE = 136
_HASH_START = 16384
_HASH_SLOTS = 8192
_NATIVE = "<" if sys.byteorder == "little" else ">"


def _stamp(path, *, sidecar=False, shared=False):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RestoreError("wal_sidecar_invalid" if sidecar else "database_path_invalid")
    key = (info.st_dev, info.st_ino, info.st_size)
    return key if shared else (*key, info.st_mtime_ns)


@dataclass(frozen=True)
class Journal:
    path: Path
    mode: str
    files: tuple

    def unchanged(self):
        if self.files != _file_state(self.path):
            raise RestoreError("database_journal_changed")

    def readonly_uri(self):
        uri = self.path.as_uri() + "?mode=ro"
        # A fully checkpointed WAL database without either companion file is
        # read as the main image, with its identity checked before and after.
        return uri + "&immutable=1" if self.mode == "clean_wal" else uri


def _file_state(path):
    wal, shm, rollback = (path.with_name(path.name + suffix) for suffix in ("-wal", "-shm", "-journal"))
    return (_stamp(path), _stamp(wal, sidecar=True), _stamp(shm, sidecar=True, shared=True),
            _stamp(rollback, sidecar=True))


def _checksum(data, endian, previous=(0, 0)):
    # SQLite's WAL checksum over pairs of 32-bit words.
    first, second = previous
    for left, right in struct.iter_unpack(endian + "II", data):
        first = (first + left + second) & 0xffffffff
        second = (second + right + first) & 0xffffffff
    return first, second


def _need(condition):
    if not condition:
        raise RestoreError("wal_sidecar_invalid")


def _read_index_header(shm, shm_size):
    block = shm.read(_INDEX_PAGE_SIZE)
    _need(len(block) == _INDEX_PAGE_SIZE and shm_size % _INDEX_PAGE_SIZE == 0)
    header = block[:48]
    _need(header == block[48:96] and _checksum(header[:40], _NATIVE) == struct.unpack_from("=II", header, 40))
    version, _, _, initialized = struct.unpack_from("=IIIB", header)
    _need(version == _WAL_VERSION and initialized == 1)
    return block, header


def _index_header(shm, shm_size, *, page_size, salt, endian):
    block, header = _read_index_header(shm, shm_size)
    big_endian, encoded_page, frame_count, pages, first, second = struct.unpack_from("=BHIIII", header, 13)
    _need(big_endian == (endian == ">")
          and encoded_page == (1 if page_size == 65536 else page_size) and header[32:40] == salt
          and frame_count > 0 and pages > 0 and struct.unpack_from("=I", block, 96)[0] <= frame_count)
    return block, frame_count, pages, (first, second)


def _verify_index_block(block, page_numbers, offset):
    count = len(page_numbers)
    _need(len(block) == _INDEX_PAGE_SIZE
          and tuple(page_numbers) == struct.unpack_from(f"={count}I", block, offset))
    by_slot = [0] * _HASH_SLOTS
    for index, page in enumerate(page_numbers, 1):
        slot = (page * 383) % _HASH_SLOTS
        while by_slot[slot]:
            slot = (slot + 1) % _HASH_SLOTS
        by_slot[slot] = index
    # Older slots beyond the last live frame are permitted after WAL reuse.
    actual = struct.unpack_from(f"={_HASH_SLOTS}H", block, _HASH_START)
    _need(all((found if found <= count else 0) == expected
              and found <= (_HASH_START - offset) // 4
              for found, expected in zip(actual, by_slot)))


def _verify_wal(wal, shm, wal_size, shm_size, page_size):
    header = wal.read(_WAL_HEADER_SIZE)
    _need(len(header) == _WAL_HEADER_SIZE)
    magic, version, wal_page = struct.unpack_from(">III", header)
    _need(magic in (0x377f0682, 0x377f0683) and version == _WAL_VERSION and wal_page == page_size)
    endian = ">" if magic & 1 else "<"
    salt = header[16:24]
    rolling = _checksum(header[:24], endian)
    _need(rolling == struct.unpack_from(">II", header, 24))
    block, committed, database_pages, committed_checksum = _index_header(
        shm, shm_size, page_size=page_size, salt=salt, endian=endian)
    frames, remainder = divmod(wal_size - _WAL_HEADER_SIZE, _FRAME_HEADER_SIZE + page_size)
    _need(remainder == 0 and frames >= committed)

    offset = _INDEX_HEADER_SIZE
    page_numbers = []
    stale_tail = False
    for seq in range(1, frames + 1):
        frame = wal.read(_FRAME_HEADER_SIZE)
        _need(len(frame) == _FRAME_HEADER_SIZE)
        if frame[8:16] != salt:
            _need(seq > committed)
            stale_tail = True
            wal.seek(page_size, 1)
            continue
        _need(not stale_tail)
        page = wal.read(page_size)
        number, pages_after_commit = struct.unpack_from(">II", frame)
        _need(number > 0 and len(page) == page_size)
        rolling = _checksum(page, endian, _checksum(frame[:8], endian, rolling))
        _need(rolling == struct.unpack_from(">II", frame, 16))
        if seq > committed:
            # A newer commit absent from the index must never be discarded.
            _need(pages_after_commit == 0)
            continue
        page_numbers.append(number)
        if seq == committed or len(page_numbers) == (_HASH_START - offset) // 4:
            _verify_index_block(block, page_numbers, offset)
            page_numbers.clear()
            offset = 0
            if seq < committed:
                block = shm.read(_INDEX_PAGE_SIZE)
        if seq == committed:
            _need(pages_after_commit == database_pages and rolling == committed_checksum)


def inspect_journal(path):
    state = _file_state(path)
    main, wal_state, shm_state, rollback = state
    if main is None:
        raise FileNotFoundError
    with path.open("rb") as file:
        header = file.read(100)
    if len(header) != 100 or not header.startswith(_SQLITE_HEADER):
        raise RestoreError("database_unavailable")
    if rollback is not None:
        # Opening a hot rollback journal can write to the main file. Leave it
        # for an explicitly authorized SQLite recovery before using this CLI.
        raise RestoreError("rollback_journal_present")
    versions = header[18:20]
    if versions == b"\x01\x01" and not (wal_state or shm_state):
        return Journal(path, "delete", state)
    _need(versions == b"\x02\x02")
    if wal_state is None and shm_state is None:
        return Journal(path, "clean_wal", state)
    _need(wal_state is not None and shm_state is not None)
    page_size = int.from_bytes(header[16:18], "big")
    page_size = 65536 if page_size == 1 else page_size
    _need(512 <= page_size <= 65536 and page_size & (page_size - 1) == 0)
    wal_path, shm_path = (path.with_name(path.name + suffix) for suffix in ("-wal", "-shm"))
    with wal_path.open("rb") as wal, shm_path.open("rb") as shm:
        if wal_state[2] == 0:
            block, header = _read_index_header(shm, shm_state[2])
            # SQLite can keep a zero-length WAL while a connection is open.
            # It is only empty when the verified index also has no live frames.
            _need(struct.unpack_from("=I", header, 16)[0] == 0
                  and struct.unpack_from("=I", block, 96)[0] == 0)
        else:
            _verify_wal(wal, shm, wal_state[2], shm_state[2], page_size)
    journal = Journal(path, "wal", state)
    journal.unchanged()
    return journal

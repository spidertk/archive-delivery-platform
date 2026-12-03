"""Verify complete source bytes and reserve original request IDs for a bounded recovery."""

from contextlib import closing
from dataclasses import dataclass
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat
import tarfile


_BLOCK_BYTES = 1024 * 1024
_RESPONSE_FILES = {"biz_response.json", "biz_stream_response.jsonl"}


@dataclass(frozen=True)
class RequestRecord:
    request_id: str
    directory: str
    body_sha256: str


class DuplicateRequestError(ValueError):
    """A request or its directory conflicts with evidence in the recovery scope."""


class _StrictArchiveMember(tarfile.TarInfo):
    """Support concatenated archives while rejecting broken nonzero TAR headers."""

    @classmethod
    def fromtarfile(cls, archive):
        try:
            return super().fromtarfile(archive)
        except (tarfile.InvalidHeaderError, tarfile.TruncatedHeaderError) as error:
            raise tarfile.ReadError("Invalid concatenated archive member") from error


def _digest(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9a-fA-F]{64}", value):
        raise ValueError("Expected a 64-digit SHA-256")
    return value.lower()


def _stream_sha256(stream):
    # 请求正文可能很大，按块验证且不提取到磁盘。
    digest = hashlib.sha256()
    for block in iter(lambda: stream.read(_BLOCK_BYTES), b""):
        digest.update(block)
    return digest.hexdigest()


def _request_id(metadata):
    # 与修复节点一致，允许原始大小写或蛇形字段，保留实际值并拒绝矛盾。
    if not isinstance(metadata, dict):
        raise ValueError("Request metadata must be a JSON object")
    values = [metadata[key] for key in ("requestId", "request_id") if key in metadata]
    if not values or any(not isinstance(value, str) or not value.strip() for value in values):
        raise ValueError("Source requestId is missing or invalid")
    if len(set(values)) != 1:
        raise ValueError("Source requestId and request_id disagree")
    return values[0]


def _fingerprint(values):
    # JSON 数组标明字段边界；排序后的路径或请求记录不受 TAR 遍历顺序影响。
    data = json.dumps(values, ensure_ascii=True, separators=(",", ":")).encode()
    return hashlib.sha256(data).hexdigest()


def _read_requests(raw):
    # 流式读取所有拼接成员，不创建归档内路径，且按真实请求目录收集正文哈希。
    directories = {}
    seen_files = set()
    seen_directories = set()
    with gzip.GzipFile(fileobj=raw, mode="rb") as compressed, tarfile.open(
            fileobj=compressed, mode="r|", ignore_zeros=True, tarinfo=_StrictArchiveMember) as archive:
        for member in archive:
            path = PurePosixPath(member.name)
            if path.is_absolute() or ".." in path.parts or "\\" in member.name:
                raise ValueError("Unsafe source archive path")
            if not (member.isdir() or member.isfile()):
                raise ValueError("Source archive contains a link or special entry")
            if member.isdir() and not path.parts:
                continue
            if not path.parts or (member.isfile() and len(path.parts) < 2):
                raise ValueError("Source archive contains a non-request top-level member")
            parents = set(path.parents)
            if parents.intersection(seen_files) or (member.isfile() and path in seen_directories):
                raise ValueError("Source archive uses one path as both file and directory")
            seen_directories.update(parents)
            record = directories.setdefault(path.parts[0], {"metadata": None, "members": {}})
            if member.isdir():
                if path in seen_files:
                    raise ValueError("Source archive uses one path as both file and directory")
                seen_directories.add(path)
                continue
            if path in seen_files:
                raise ValueError("Duplicate archive file")
            seen_files.add(path)
            name = "/".join(path.parts[1:])
            with archive.extractfile(member) as payload:
                if name == "metadata.json":
                    record["metadata"] = json.load(payload)
                else:
                    record["members"][name] = _stream_sha256(payload)
        # 消费压缩流结尾，使截断或损坏的 GZIP 尾部同样阻止记账。
        for _ in iter(lambda: compressed.read(_BLOCK_BYTES), b""):
            pass

    records = []
    request_ids = set()
    for directory, record in sorted(directories.items()):
        members = record["members"]
        if "biz_request.json" not in members or not _RESPONSE_FILES.intersection(members):
            raise ValueError("Source archive request or response body is missing")
        request_id = _request_id(record["metadata"])
        if request_id in request_ids:
            raise DuplicateRequestError("Source archive repeats an original request ID")
        request_ids.add(request_id)
        records.append(RequestRecord(request_id, directory, _fingerprint(sorted(members.items()))))
    if not records:
        raise ValueError("Source archive contains no requests")
    return records


def read_verified_archive(path, source_sha, source_size):
    """Read original identities from a private, completed GET after verifying its byte facts."""
    expected_sha = _digest(source_sha)
    if type(source_size) is not int or source_size <= 0:
        raise ValueError("Source archive size must be a positive integer")
    # 在同一个普通文件描述符上校验并扫描；拒绝符号链接和扫描途中改动。
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as raw:
        before = os.fstat(raw.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_size != source_size:
            raise ValueError("Source archive is not a regular file of the expected size")
        if _stream_sha256(raw) != expected_sha:
            raise ValueError("Source archive SHA-256 differs from original fact")
        raw.seek(0)
        records = _read_requests(raw)
        after = os.fstat(raw.fileno())
        if (before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError("Source archive changed while validating")
        return records


def _record_summary(source_sha, records):
    # 整理同一算法产生的证据，保留请求标识的原值并阻止包内重复。
    entries = []
    for record in records:
        if not isinstance(record.request_id, str) or not record.request_id.strip():
            raise ValueError("Source requestId is missing or invalid")
        directory = PurePosixPath(record.directory)
        if (len(directory.parts) != 1 or directory.name != record.directory
                or directory.name == ".." or "\\" in record.directory):
            raise ValueError("Invalid original request directory")
        entries.append((record.request_id, record.directory, _digest(record.body_sha256)))
    if not entries:
        raise ValueError("Source archive contains no requests")
    if len({entry[0] for entry in entries}) != len(entries) or len({entry[1] for entry in entries}) != len(entries):
        raise DuplicateRequestError("Source archive repeats an original request ID or directory")
    return {"source_sha256": _digest(source_sha), "request_count": len(entries),
            "request_fingerprint": _fingerprint(sorted(entries))}, entries


def _insert_source(db, summary, entries):
    # 调用方持已有事务，任一 UNIQUE 冲突会同时撤销来源摘要和已插入请求。
    source_sha = summary["source_sha256"]
    db.execute("INSERT INTO sources (source_sha256, request_count, request_fingerprint) VALUES (?, ?, ?)",
               (source_sha, len(entries), summary["request_fingerprint"]))
    try:
        db.executemany("INSERT INTO requests (request_id, source_sha256, directory, body_sha256) VALUES (?, ?, ?, ?)",
                       ((request_id, source_sha, directory, body_sha)
                        for request_id, directory, body_sha in entries))
    except sqlite3.IntegrityError:
        raise DuplicateRequestError("Original request ID already belongs to another source SHA") from None


class RecoveryRequestLedger:
    """A private SQLite ledger with whole-source atomicity and global ID uniqueness."""

    def __init__(self, path):
        # 数据库含原始请求 ID。新文件按 0600 创建，拒绝使用公开文件或符号链接。
        self.path = Path(path)
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(fd)
        info = self.path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise ValueError("Recovery request ledger must be a private regular file")
        with closing(self._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS sources (
                    source_sha256 TEXT PRIMARY KEY,
                    request_count INTEGER NOT NULL CHECK (request_count > 0),
                    request_fingerprint TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS requests (
                    request_id TEXT PRIMARY KEY,
                    source_sha256 TEXT NOT NULL REFERENCES sources(source_sha256),
                    directory TEXT NOT NULL,
                    body_sha256 TEXT NOT NULL,
                    UNIQUE (source_sha256, directory)
                );
            """)

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=30)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def get(self, source_sha):
        with closing(self._connect()) as db:
            row = db.execute("SELECT * FROM sources WHERE source_sha256=?", (_digest(source_sha),)).fetchone()
            return dict(row) if row is not None else None

    def stats(self):
        with closing(self._connect()) as db:
            row = db.execute("SELECT count(*) AS source_count, coalesce(sum(request_count), 0) "
                             "AS request_count FROM sources").fetchone()
            return dict(row)

    def record(self, source_sha, records):
        """Record one whole source or fail without reserving any of its requests."""
        summary, entries = _record_summary(source_sha, records)
        with closing(self._connect()) as db, db:
            # 串行化判定、来源摘要、全量 ID 写入；任何 UNIQUE 冲突回滚整包。
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM sources WHERE source_sha256=?", (summary["source_sha256"],)).fetchone()
            if row is not None:
                if dict(row) != summary:
                    raise DuplicateRequestError("Recorded source SHA has different request evidence")
                return summary | {"already_recorded": True}
            _insert_source(db, summary, entries)
            return summary | {"already_recorded": False}

    def verify_and_record(self, path, source_sha, source_size):
        return self.record(source_sha, read_verified_archive(path, source_sha, source_size))

    def classify(self, source_sha, records, verified_sources=(), *, reserve_unique=False):
        """Classify a whole source using a snapshot of final-receipt SHA-256 values."""
        summary, entries = _record_summary(source_sha, records)
        source_sha = summary["source_sha256"]
        evidence = {request_id: (directory, body_sha) for request_id, directory, body_sha in entries}
        request_ids = list(evidence)
        verified = frozenset(verified_sources)
        equivalent = conflicting = verified_equivalent = 0
        matched_source_prefixes = set()
        with closing(self._connect()) as db, db:
            # 若请求预留，在同一个排他写事务内判断全唯一和整包写入；冲突或部分等价均不写。
            db.execute("BEGIN IMMEDIATE" if reserve_unique else "BEGIN")
            row = db.execute("SELECT * FROM sources WHERE source_sha256=?", (source_sha,)).fetchone()
            if row is not None and dict(row) != summary:
                raise DuplicateRequestError("Recorded source SHA has different request evidence")
            for start in range(0, len(request_ids), 500):
                keys = request_ids[start:start + 500]
                placeholders = ",".join("?" for _ in keys)
                for match in db.execute(f"SELECT * FROM requests WHERE request_id IN ({placeholders})", keys):
                    matched_sha = match["source_sha256"]
                    matched_source_prefixes.add(matched_sha[:16])
                    if evidence[match["request_id"]] == (match["directory"], match["body_sha256"]):
                        equivalent += 1
                        verified_equivalent += matched_sha != source_sha and matched_sha in verified
                    else:
                        conflicting += 1
            unique = len(entries) - equivalent - conflicting
            reserved = reserve_unique and unique == len(entries)
            if reserved:
                _insert_source(db, summary, entries)
        return {"unique_count": unique, "equivalent_count": equivalent, "conflicting_count": conflicting,
                "verified_equivalent_count": verified_equivalent,
                "matched_source_sha256_prefixes": sorted(matched_source_prefixes),
                "covered_by_verified_source": verified_equivalent == len(entries),
                "already_recorded": row is not None, "reservation_created": reserved}

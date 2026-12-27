import argparse
import errno
import hashlib
import heapq
import json
import logging
import math
import os
import re
import shutil
import socket
import stat
import sys
import time
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack, closing, contextmanager, nullcontext, suppress
from dataclasses import dataclass, field
from datetime import datetime, timezone
from itertools import zip_longest
from logging.handlers import RotatingFileHandler
from pathlib import Path, PurePosixPath
from tempfile import NamedTemporaryFile, TemporaryDirectory
from threading import Lock, RLock
from typing import BinaryIO, Dict, Iterator, List, Optional, Sequence, Set, TextIO, Tuple, TypedDict, Union
from weakref import WeakValueDictionary

if os.name == "nt":
    import msvcrt
else:
    import fcntl


__version__ = "1.0.0"
DEFAULT_BLOCK_SIZE = 64 * 1024
DEFAULT_INTERVAL = 1.0
DEFAULT_DEBOUNCE = 2.0
DEFAULT_PORT = 8765
DEFAULT_WORKERS = 4
MAX_WORKERS = 32
MAX_HEADER_SIZE = 64 * 1024
TCP_TIMEOUT = 60
LOG_MAX_BYTES = 5 * 1024 * 1024
LOG_BACKUPS = 3
PARTIAL_DIR = ".sync-partials"
STATE_DIR = ".sync-state"
HISTORY_DIR = ".sync-history"
HISTORY_NAME = re.compile(r"[0-9]{8}T[0-9]{6}\.[0-9]{6}Z(?:-[0-9]{6})?")
DISK_FULL_ERRORS = {errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC)}
CONFLICT_COPY = re.compile(r"\.conflict-\d{8}-\d{6}(?:-\d+)?(?:\.[^.]+)?$")
SHA256_HEX = re.compile("[0-9a-f]{64}")
CONFLICT_POLICIES = ("both", "source", "target")
CONFLICT_ACTIONS = {
    "both": "保留两份", "source": "保留源", "target": "保留目标", "delete": "按源端删除", "archive": "改名保留",
}
IGNORE_FILE = ".syncignore"
RECORD_SIZE = hashlib.sha256().digest_size * 2 + 1
IgnoreRules = Tuple[Tuple[str, bool], ...]
FileVersion = Dict[str, int]
PushFiles = List[Tuple[str, FileVersion]]
_PATH_LOCKS = WeakValueDictionary()
_LOCK_GUARD = Lock()


def _path_lock(path: Path):
    with _LOCK_GUARD:
        lock = _PATH_LOCKS.get(path)
        if lock is None:
            lock = RLock()
            _PATH_LOCKS[path] = lock
        return lock


class SourceChangedError(OSError):
    pass


class SyncLog:
    def __init__(self, path: Optional[Path] = None, verbose: bool = False):
        self.logger = logging.Logger("sync", logging.INFO)
        self.verbose = verbose
        if path is not None:
            if path.exists():
                metadata = path.stat()
                if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink > 1:
                    raise ValueError(f"--log-file 需要独立的普通文件：{path}")
            path.parent.mkdir(parents=True, exist_ok=True)
            self.logger.addHandler(RotatingFileHandler(
                path, maxBytes=LOG_MAX_BYTES, backupCount=LOG_BACKUPS, encoding="utf-8", errors="backslashreplace",
            ))
        if verbose:
            self.logger.addHandler(logging.StreamHandler(sys.stderr))

    def close(self) -> None:
        for handler in self.logger.handlers[:]:
            self.logger.removeHandler(handler)
            handler.close()

    @property
    def enabled(self) -> bool:
        return bool(self.logger.handlers)

    def event(self, operation: str, file: Union[Path, str], result: str, **details) -> None:
        if not self.enabled:
            return
        self.logger.info(json.dumps({
            "time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "operation": operation, "file": str(file), "result": result, **details,
        }, ensure_ascii=False, default=str))

    @contextmanager
    def operation(self, operation: str, file: Union[Path, str], result: str = "success", **details):
        try:
            yield
        except (Exception, KeyboardInterrupt) as error:
            status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"
            self.event(operation, file, status, error=str(error), **details)
            raise
        else:
            self.event(operation, file, result, **details)


NO_LOG = SyncLog()


class TransferProgress:
    def __init__(self, stream: TextIO):
        self.stream = stream
        self.total = self.done = self.processed = 0
        self._lock = Lock()
        self._width = max(1, shutil.get_terminal_size().columns - 1)
        self._line_length = 0

    def start(self, total: int) -> None:
        self.total = total
        if total:
            self._started = self._last = time.monotonic()
            self._render(self._started)

    def advance(self, size: int, *, skipped: bool = False) -> None:
        with self._lock:
            self.done += size
            if not skipped:
                self.processed += size
            now = time.monotonic()
            if self.total and now - self._last >= 0.2:
                self._last = now
                self._render(now)

    def _render(self, now: float, *, finished: bool = False) -> None:
        elapsed = now - self._started
        rate = self.processed / elapsed if elapsed > 0 else 0
        percent = 100 if finished else min(99, self.done * 100 // self.total)
        eta = "--:--:--"
        if finished or rate:
            seconds = 0 if finished else math.ceil(max(0, self.total - self.done) / rate)
            hours, remainder = divmod(seconds, 3600)
            eta = f"{hours:02}:{remainder // 60:02}:{remainder % 60:02}"
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if rate < 1000 or unit == "TB":
                break
            rate /= 1000
        line = f"{percent:3}%  {rate:6.2f} {unit}/s  ETA {eta}"[:self._width]
        self._line_length = max(self._line_length, len(line))
        print("\r" + line.ljust(self._line_length), end="\n" if finished else "", file=self.stream, flush=True)

    def close(self, success: bool) -> None:
        if self.total and success:
            self._render(time.monotonic(), finished=True)
        elif self._line_length:
            print("\r" + " " * self._line_length, end="\r", file=self.stream, flush=True)


@contextmanager
def terminal_progress(*, verbose: bool = False):
    if verbose or not sys.stdout.isatty():
        yield None
        return
    meter = TransferProgress(sys.stdout)
    success = False
    try:
        yield meter
        success = True
    finally:
        meter.close(success)


class FileState(TypedDict):
    sha256: str
    source: FileVersion
    target: FileVersion


@dataclass(frozen=True)
class FileInfo:
    path: str
    size: int
    mtime_ns: int
    link_target: Optional[str] = None
    mode: Optional[int] = None


@dataclass
class VerificationResult:
    checked: int = 0
    differences: Dict[str, str] = field(default_factory=dict)


@dataclass
class DirectoryDiff:
    added: List[str]
    modified: List[str]
    extra: List[str]
    added_dirs: List[str] = field(default_factory=list)
    bytes_written: int = field(default=0, compare=False)
    bytes_resumed: int = field(default=0, compare=False)
    bytes_reused: int = field(default=0, compare=False)
    renamed: List[Tuple[str, str]] = field(default_factory=list)
    conflicts: List[str] = field(default_factory=list)
    delete_modify_conflicts: Dict[str, str] = field(default_factory=dict, compare=False)
    two_way: bool = field(default=False, compare=False)
    reverse_added: List[str] = field(default_factory=list)
    reverse_modified: List[str] = field(default_factory=list)
    reverse_added_dirs: List[str] = field(default_factory=list)
    conflict_actions: Dict[str, str] = field(default_factory=dict, compare=False)
    conflict_copies: Dict[str, str] = field(default_factory=dict, compare=False)
    report_path: Optional[Path] = field(default=None, compare=False)
    state_warning: Optional[str] = field(default=None, compare=False)
    source_count: int = field(default=0, compare=False)
    target_count: int = field(default=0, compare=False)
    _baseline: Dict[str, FileState] = field(default_factory=dict, compare=False, repr=False)
    _next_state: Dict[str, FileState] = field(default_factory=dict, compare=False, repr=False)
    _versions: Dict[Path, FileVersion] = field(default_factory=dict, compare=False, repr=False)
    _rename_hashes: Dict[str, str] = field(default_factory=dict, compare=False, repr=False)
    _mode_only: Dict[str, str] = field(default_factory=dict, compare=False, repr=False)
    _ignore_rules: IgnoreRules = field(default=(), compare=False, repr=False)


@dataclass(frozen=True)
class BlockInfo:
    index: int
    offset: int
    size: int
    digest: bytes


@dataclass
class BlockDiff:
    changed: List[BlockInfo]
    truncate_to: Optional[int] = None


def state_path(source: Path, target: Path) -> Path:
    pair = os.fsencode(source.resolve()) + b"\0" + os.fsencode(target.resolve())
    return target / STATE_DIR / (hashlib.sha256(pair).hexdigest() + ".json")


def _sync_roots(source: Path, target: Path) -> Tuple[Path, Path]:
    source = source.resolve()
    target = target.resolve()
    if source == target or source in target.parents or target in source.parents:
        raise ValueError("源目录和目标目录不能相同或互相包含")
    return source, target


@contextmanager
def _sync_process_lock(source: Path, target: Path):
    _, target = _sync_roots(source, target)
    directory = target / STATE_DIR
    directory.mkdir(mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(directory.lstat().st_mode) or (os.name == "nt" and directory.resolve() != directory):
        raise OSError(f"不安全的同步状态目录：{directory}")
    path = directory / "sync.lock"
    if path.is_symlink():
        raise OSError(f"不安全的同步锁文件：{path}")
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1 or not os.path.samestat(metadata, path.lstat()):
            raise OSError(f"不安全的同步锁文件：{path}")
        try:
            if os.name == "nt":
                msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES, errno.EDEADLK):
                raise
            raise OSError(f"已有同步实例正在运行，已跳过本次同步：{target}") from error
        yield
    finally:
        os.close(descriptor)


def _encode_files(files: Dict[str, FileState]) -> bytes:
    return json.dumps(files, sort_keys=True, separators=(",", ":")).encode()


def state_checksum(files: Dict[str, FileState]) -> str:
    return hashlib.sha256(_encode_files(files)).hexdigest()


def _state_prefix(checksum: str) -> bytes:
    return f'{{"version":2,"checksum":"{checksum}","files":'.encode("ascii")


def _valid_state_checksum(raw: bytes, state: dict) -> bool:
    checksum = state.get("checksum")
    if not isinstance(checksum, str) or not SHA256_HEX.fullmatch(checksum):
        return False
    prefix = _state_prefix(checksum)
    if raw.startswith(prefix) and raw.endswith(b"}"):
        payload = memoryview(raw)[len(prefix):-1]
        if hashlib.sha256(payload).hexdigest() == checksum:
            return True
    return state_checksum(state["files"]) == checksum


def load_state(path: Path) -> Dict[str, FileState]:
    try:
        if not stat.S_ISDIR(path.parent.lstat().st_mode):
            raise OSError(f"不安全的同步状态目录：{path.parent}")
        metadata = path.lstat()
    except FileNotFoundError:
        return {}
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise OSError(f"不安全的同步状态文件：{path}")
    try:
        raw = path.read_bytes()
        state = json.loads(raw)
        if not isinstance(state, dict) or not isinstance(state.get("files"), dict):
            raise ValueError
        if state.get("version") == 2:
            if not _valid_state_checksum(raw, state):
                raise ValueError
        elif state.get("version") != 1 or "checksum" in state:
            raise ValueError
        for entry in state["files"].values():
            if not isinstance(entry, dict) or not isinstance(entry.get("sha256"), str):
                raise ValueError
            if not SHA256_HEX.fullmatch(entry["sha256"]):
                raise ValueError
            if not isinstance(entry.get("source"), dict) or not isinstance(entry.get("target"), dict):
                raise ValueError
    except (ValueError, RecursionError) as error:
        raise ValueError(f"同步状态损坏或版本不支持：{path}") from error
    return state["files"]


def save_state(path: Path, files: Dict[str, FileState]) -> None:
    with _path_lock(path):
        payload = _encode_files(files)
        checksum = hashlib.sha256(payload).hexdigest()
        _write_atomic(path, _state_prefix(checksum), payload, b"}")


def write_json(path: Path, payload: dict) -> None:
    _write_atomic(path, json.dumps(payload, sort_keys=True).encode())


def _write_atomic(path: Path, *chunks: bytes) -> None:
    path.parent.mkdir(mode=0o700, exist_ok=True)
    if path.parent.is_symlink():
        raise OSError(f"不安全的同步状态目录：{path.parent}")
    temporary = NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with temporary:
            temporary.writelines(chunks)
            temporary.flush()
            os.fsync(temporary.fileno())
        os.replace(temporary.name, path)
    finally:
        Path(temporary.name).unlink(missing_ok=True)


def _read_ignore_patterns(root: Path) -> List[str]:
    config = root / IGNORE_FILE
    try:
        mode = config.lstat().st_mode
    except FileNotFoundError:
        return []
    if not stat.S_ISREG(mode):
        return []
    return config.read_text(encoding="utf-8-sig").splitlines()


def load_ignore_rules(root: Path, *, exclude: Sequence[str] = (), peer: Optional[Path] = None) -> IgnoreRules:
    patterns = _read_ignore_patterns(root)
    if peer is not None:
        patterns.extend(_read_ignore_patterns(peer))
    patterns.extend(exclude)
    rules = []
    for line in patterns:
        line = line.strip()
        pattern = line.rstrip("/")
        if not pattern or pattern == "." or pattern.startswith("#"):
            continue
        if "/" in pattern:
            pattern = "/" + pattern.lstrip("/")
        rules.append((pattern, line.endswith("/")))
    return tuple(rules)


def is_ignored(relative: str, is_dir: bool, rules: IgnoreRules) -> bool:
    if not rules or relative == IGNORE_FILE:
        return False
    candidate = PurePosixPath("/") / relative
    return any((is_dir or not dirs_only) and candidate.match(pattern) for pattern, dirs_only in rules)


def scan_directory(
    root: Path, *, directories: Optional[Set[str]] = None, ignore_rules: Optional[IgnoreRules] = None,
) -> Iterator[FileInfo]:
    rules = load_ignore_rules(root) if ignore_rules is None else ignore_rules
    for relative, metadata in _walk_files(root, rules, directories):
        link = os.readlink(root / relative) if stat.S_ISLNK(metadata.st_mode) else None
        mode = metadata.st_mode & 0o777 if link is None else None
        yield FileInfo(relative, metadata.st_size, metadata.st_mtime_ns, link, mode)


def _walk_files(
    root: Path, rules: IgnoreRules, directories: Optional[Set[str]], partial_dirs: Optional[Set[str]] = None,
) -> Iterator[Tuple[str, os.stat_result]]:
    def visit(directory: str, parent: str) -> Iterator[Tuple[str, os.stat_result]]:
        with os.scandir(directory) as entries:
            children = sorted(entries, key=lambda entry: entry.name)
        for child in children:
            relative = f"{parent}/{child.name}" if parent else child.name
            if relative == STATE_DIR or child.name == HISTORY_DIR:
                continue
            metadata = os.lstat(child.path) if os.name == "nt" else child.stat(follow_symlinks=False)
            is_dir = stat.S_ISDIR(metadata.st_mode)
            is_link = stat.S_ISLNK(metadata.st_mode)
            if child.name == PARTIAL_DIR and is_dir and partial_dirs is not None:
                partial_dirs.add(parent)
            if (is_dir or is_link) and child.name in (PARTIAL_DIR, STATE_DIR):
                continue
            if relative == IGNORE_FILE and not stat.S_ISREG(metadata.st_mode):
                continue
            if is_ignored(relative, is_dir, rules):
                continue
            if is_dir:
                if directories is not None:
                    directories.add(relative)
                yield from visit(child.path, relative)
            elif (is_link or stat.S_ISREG(metadata.st_mode)) and not CONFLICT_COPY.search(child.name):
                yield relative, metadata

    yield from visit(os.fspath(root), "")


def _iter_file_versions(
    root: Path, rules: IgnoreRules, directories: Set[str], partial_dirs: Optional[Set[str]] = None,
) -> Iterator[Tuple[str, FileVersion]]:
    for relative, metadata in _walk_files(root, rules, directories, partial_dirs):
        yield relative, stat_identity(metadata)


def read_blocks(stream: BinaryIO, block_size: int, remaining: Optional[int] = None) -> Iterator[bytes]:
    if remaining is None:
        remaining = os.fstat(stream.fileno()).st_size - stream.tell()
    while remaining > 0:
        data = stream.read(min(remaining, block_size))
        if not data:
            break
        remaining -= len(data)
        yield data


def iter_blocks(path: Union[Path, str], block_size: int = DEFAULT_BLOCK_SIZE) -> Iterator[bytes]:
    if block_size <= 0:
        raise ValueError("块大小必须是正整数")
    metadata = os.lstat(path)
    if not stat.S_ISREG(metadata.st_mode):
        raise ValueError(f"不是普通文件：{path}")
    with open(path, "rb", buffering=0 if metadata.st_size <= block_size else -1) as stream:
        yield from read_blocks(stream, block_size, metadata.st_size)


def sha256_file(path: Union[Path, str]) -> bytes:
    digest = hashlib.sha256()
    for chunk in iter_blocks(path, 1024 * 1024):
        digest.update(chunk)
    return digest.digest()


def iter_block_hashes(path: Path, block_size: int = DEFAULT_BLOCK_SIZE) -> Iterator[BlockInfo]:
    for index, data in enumerate(iter_blocks(path, block_size)):
        yield BlockInfo(index, index * block_size, len(data), hashlib.sha256(data).digest())


def compare_blocks(source: Path, target: Path, block_size: int = DEFAULT_BLOCK_SIZE) -> BlockDiff:
    source_blocks = iter_block_hashes(source, block_size)
    target_blocks = iter_block_hashes(target, block_size)
    changed = []
    source_size = target_size = 0
    for source_block, target_block in zip_longest(source_blocks, target_blocks):
        if source_block is not None:
            source_size += source_block.size
            if source_block != target_block:
                changed.append(source_block)
        if target_block is not None:
            target_size += target_block.size
    return BlockDiff(changed, truncate_to=source_size if target_size > source_size else None)


def _link_hash(text: str) -> str:
    return hashlib.sha256(b"symlink\0" + os.fsencode(text)).hexdigest()


def _checked_hash(path: Path, version: FileVersion) -> str:
    link = "symlink" in version
    digest = _link_hash(os.readlink(path)) if link else sha256_file(path).hex()
    if file_identity(path, link=link) != version:
        raise SourceChangedError(f"对比期间文件已变化：{path}")
    return digest


def verify_directories(source: Path, target: Path, *, exclude: Sequence[str] = ()) -> VerificationResult:
    rules = load_ignore_rules(source, exclude=exclude)

    def inventory(root: Path) -> Dict[str, Optional[FileVersion]]:
        directories = set()
        entries: Dict[str, Optional[FileVersion]] = dict(_iter_file_versions(root, rules, directories))
        entries.update(dict.fromkeys(directories))
        return entries

    source_entries = inventory(source)
    target_entries = inventory(target)
    result = VerificationResult()
    for path in sorted(source_entries.keys() | target_entries.keys()):
        if path not in target_entries:
            result.differences[path if source_entries[path] is not None else path + "/"] = "目标缺失"
            continue
        if path not in source_entries:
            result.differences[path if target_entries[path] is not None else path + "/"] = "目标多余"
            continue
        left, right = source_entries[path], target_entries[path]
        if left is None or right is None:
            if left is not right:
                result.differences[path] = "类型不一致"
            continue
        if left.get("symlink") != right.get("symlink") or left.get("link_dir") != right.get("link_dir"):
            result.differences[path] = "类型不一致"
            continue
        result.checked += 1
        if _checked_hash(source / path, left) != _checked_hash(target / path, right):
            result.differences[path] = "链接指向不一致" if "symlink" in left else "内容不一致（SHA-256）"
        elif left.get("mode") != right.get("mode"):
            result.differences[path] = "权限不一致"
    return result


def fingerprint(path: Path, version: FileVersion, previous: Optional[FileState], side: str, checksum: bool) -> str:
    if not checksum and previous and previous[side] == version:
        return previous["sha256"]
    return _checked_hash(path, version)


def _mode_changed(version: FileVersion, previous: FileVersion) -> bool:
    return "mode" in previous and previous["mode"] != version.get("mode")


def _rename_candidates(
    root: Path, files: Dict[str, FileVersion], paths: Set[str], common_sizes: Set[int], known_hashes: Dict[str, str],
) -> Dict[Tuple[int, str], List[str]]:
    candidates = defaultdict(list)
    for path in paths:
        version = files[path]
        if path == IGNORE_FILE or "symlink" in version or version["size"] not in common_sizes:
            continue
        digest = known_hashes.get(path) or _checked_hash(root / path, version)
        candidates[version["size"], digest].append(path)
    return candidates


def compare_directories(
    source: Path, target: Path, checksum: bool = False, *, two_way: bool = False, exclude: Sequence[str] = (),
) -> DirectoryDiff:
    state_warning = None
    try:
        baseline = load_state(state_path(source, target))
    except ValueError as error:
        state_warning = f"{error}，按首次同步保守对比"
        baseline = {}
    next_state = baseline.copy()
    source_dirs = set()
    target_dirs = set()
    partial_dirs = set()
    rules = load_ignore_rules(source, exclude=exclude, peer=target if two_way else None)
    source_files = dict(_iter_file_versions(source, rules, source_dirs))
    target_files = dict(_iter_file_versions(target, rules, target_dirs, partial_dirs))

    added = source_files.keys() - target_files.keys()
    extra = target_files.keys() - source_files.keys()
    conflicts = []
    modified = []
    reverse_modified = []
    mode_only = {}
    versions = {
        root / name: version for root, files in ((source, source_files), (target, target_files))
        for name, version in files.items() if "symlink" in version
    }
    for path in baseline.keys() - source_files.keys() - target_files.keys():
        if is_ignored(path, False, rules) or any(
            is_ignored(parent.as_posix(), True, rules) for parent in PurePosixPath(path).parents
        ):
            continue
        del next_state[path]

    def record_conflict(path: str) -> None:
        versions[source / path] = source_files[path]
        versions[target / path] = target_files[path]
        conflicts.append(path)

    for path, source_version in source_files.items():
        target_version = target_files.get(path)
        if target_version is None:
            continue
        previous = baseline.get(path)
        is_link = "symlink" in source_version
        if is_link != ("symlink" in target_version):
            raise OSError(f"普通文件与符号链接类型不一致：{path}")
        check_content = checksum or path == IGNORE_FILE or is_link
        needs_refresh = not two_way and not is_link and (
            (not check_content and source_version["mtime_ns"] != target_version["mtime_ns"])
            or (
                bool(partial_dirs) and path.rpartition("/")[0] in partial_dirs
                and partial_paths(target / path)[1].is_file()
            )
        )
        if (
            previous and not check_content and not needs_refresh
            and source_version == previous["source"] and target_version == previous["target"]
        ):
            continue
        if previous is None and not is_link and source_version["size"] != target_version["size"]:
            record_conflict(path)
            continue

        source_hash = fingerprint(source / path, source_version, previous, "source", check_content)
        target_hash = fingerprint(target / path, target_version, previous, "target", check_content)
        same_content = source_hash == target_hash
        same_mode = source_version.get("mode") == target_version.get("mode")
        source_changed = not same_content and (previous is None or source_hash != previous["sha256"])
        target_changed = not same_content and (previous is None or target_hash != previous["sha256"])
        if two_way and not same_mode and previous:
            source_changed |= _mode_changed(source_version, previous["source"])
            target_changed |= _mode_changed(target_version, previous["target"])
        if source_changed and target_changed:
            record_conflict(path)
            continue
        if same_content and same_mode:
            next_state[path] = FileState(sha256=source_hash, source=source_version, target=target_version)
            if not needs_refresh:
                continue
        elif same_content and not needs_refresh:
            mode_only[path] = source_hash
            versions[source / path] = source_version
            versions[target / path] = target_version
        if two_way and target_changed:
            reverse_modified.append(path)
            versions[source / path] = source_version
            continue
        modified.append(path)
        versions[target / path] = target_version
        if previous and target_hash != previous["sha256"]:
            versions[source / path] = source_version

    delete_modify_conflicts = {}
    surviving_hashes = {}
    for paths, root, files, side in ((added, source, source_files, "source"), (extra, target, target_files, "target")):
        for path in paths & baseline.keys():
            previous = baseline[path]
            version = files[path]
            digest = fingerprint(root / path, version, previous, side, checksum or path == IGNORE_FILE)
            versions[root / path] = version
            if digest == previous["sha256"] and not _mode_changed(version, previous[side]):
                if not two_way:
                    surviving_hashes[path] = digest
            else:
                conflicts.append(path)
                paths.remove(path)
                if two_way:
                    delete_modify_conflicts[path] = side

    reverse_added = []
    renamed = []
    rename_hashes = {}
    if two_way:
        reverse_added = sorted(extra)
        extra.clear()
    elif added and extra:
        common_sizes = {source_files[path]["size"] for path in added} & {target_files[path]["size"] for path in extra}
        new_files = _rename_candidates(source, source_files, added, common_sizes, surviving_hashes)
        old_files = _rename_candidates(target, target_files, extra, common_sizes, surviving_hashes)
        for key in new_files.keys() & old_files.keys():
            if len(new_files[key]) != 1 or len(old_files[key]) != 1:
                continue
            old, new = old_files[key][0], new_files[key][0]
            renamed.append((old, new))
            rename_hashes[new] = key[1]
            versions[target / old] = target_files[old]
            versions[source / new] = source_files[new]
            extra.remove(old)
            added.remove(new)

    return DirectoryDiff(
        added=sorted(added),
        modified=sorted(modified),
        extra=sorted(extra),
        added_dirs=sorted(source_dirs - target_dirs),
        two_way=two_way,
        reverse_added=reverse_added,
        reverse_modified=sorted(reverse_modified),
        reverse_added_dirs=sorted(target_dirs - source_dirs) if two_way else [],
        renamed=sorted(renamed),
        conflicts=sorted(conflicts),
        delete_modify_conflicts=delete_modify_conflicts,
        state_warning=state_warning,
        source_count=len(source_files),
        target_count=len(target_files),
        _baseline=baseline,
        _next_state=next_state,
        _versions=versions,
        _rename_hashes=rename_hashes,
        _mode_only=mode_only,
        _ignore_rules=rules,
    )


def target_path(root: Path, relative: str, *, link: bool = False) -> Path:
    path = root
    parts = Path(relative).parts
    for part in parts[:-1] if link else parts:
        path = path / part
        if path.is_symlink():
            raise OSError(f"目标路径包含符号链接：{path}")
    return path / parts[-1] if link else path


def target_file(root: Path, relative: str) -> Path:
    path = target_path(root, relative)
    if path.exists() and not path.is_file():
        raise OSError(f"目标路径不是普通文件：{path}")
    return path


def partial_paths(destination: Path, *, remote: bool = False) -> Tuple[Path, Path]:
    staging = destination.parent / PARTIAL_DIR
    key = hashlib.sha256(os.fsencode(destination.name)).hexdigest()
    if remote:
        key = f"push-{key}"
    return staging / f"{key}.part", staging / f"{key}.progress"


def _prepare_partials(destination: Path, *, remote: bool = False) -> Tuple[Path, Path]:
    partial, progress = partial_paths(destination, remote=remote)
    staging = partial.parent
    staging.mkdir(mode=0o700, exist_ok=True)
    if staging.is_symlink() or (os.name == "nt" and staging.resolve() != destination.parent.resolve() / PARTIAL_DIR):
        raise OSError(f"续传目录不能是符号链接：{staging}")
    return partial, progress


def _finish_progress(progress: Path) -> None:
    with _path_lock(progress.parent):
        progress.unlink(missing_ok=True)
        try:
            progress.parent.rmdir()
        except OSError as error:
            if error.errno != errno.ENOTEMPTY:
                raise


def _discard_partials(destination: Path, *, remote: bool = False) -> None:
    staging = destination.parent / PARTIAL_DIR
    with _path_lock(staging):
        if staging.is_dir():
            partial, progress = _prepare_partials(destination, remote=remote)
            partial.unlink(missing_ok=True)
            _finish_progress(progress)


def open_partial(path: Path) -> BinaryIO:
    try:
        metadata = path.lstat()
    except FileNotFoundError:
        return path.open("x+b", buffering=0)
    if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
        raise OSError(f"不安全的续传文件：{path}")
    path.chmod(0o600)
    return path.open("r+b", buffering=0)


@contextmanager
def _open_partials(destination: Path, *, remote: bool = False):
    with ExitStack() as streams:
        with _path_lock(destination.parent / PARTIAL_DIR):
            partial, progress = _prepare_partials(destination, remote=remote)
            output = streams.enter_context(open_partial(partial))
            journal = streams.enter_context(open_partial(progress))
        yield partial, progress, output, journal


def file_identity(path: Path, *, link: bool = False) -> FileVersion:
    metadata = path.lstat()
    if link and not stat.S_ISLNK(metadata.st_mode):
        raise OSError(f"不是符号链接：{path}")
    if not link and not stat.S_ISREG(metadata.st_mode):
        raise OSError(f"不是普通文件：{path}")
    return stat_identity(metadata)


def stat_identity(metadata: os.stat_result) -> FileVersion:
    identity = {
        "size": metadata.st_size,
        "mtime_ns": metadata.st_mtime_ns, "ctime_ns": metadata.st_ctime_ns,
        "device": metadata.st_dev, "inode": metadata.st_ino,
    }
    if stat.S_ISLNK(metadata.st_mode):
        identity["symlink"] = 1
        if os.name == "nt" and metadata.st_file_attributes & stat.FILE_ATTRIBUTE_DIRECTORY:
            identity["link_dir"] = 1
    else:
        identity["mode"] = metadata.st_mode & 0o777
    return identity


def progress_header(source: Path, block_size: int) -> bytes:
    identity = {"version": 1, "block_size": block_size, **file_identity(source)}
    return json.dumps(identity).encode() + b"\n"


def block_record(data: bytes) -> bytes:
    return hashlib.sha256(data).hexdigest().encode() + b"\n"


def append_progress(progress: BinaryIO, record: bytes) -> None:
    if progress.write(record) != len(record):
        raise OSError(errno.EIO, "续传进度写入不完整")


def resume_offset(partial: BinaryIO, progress: BinaryIO, header: bytes, block_size: int) -> int:
    offset = 0
    if progress.read(len(header)) != header:
        progress.seek(0)
        progress.truncate()
        append_progress(progress, header)
    checkpoint = progress.tell()
    while True:
        recorded = progress.read(RECORD_SIZE)
        if len(recorded) != RECORD_SIZE:
            break
        data = partial.read(block_size)
        if not data or recorded != block_record(data):
            break
        offset += len(data)
        checkpoint = progress.tell()
    progress.seek(checkpoint)
    progress.truncate()
    partial.truncate(offset)
    return offset


def write_at(stream: BinaryIO, offset: int, data: bytes) -> int:
    stream.seek(offset)
    written = stream.write(data)
    if written != len(data):
        raise OSError(errno.EIO, f"偏移 {offset} 处写入不完整")
    return written


def reuse_block(previous: BinaryIO, writer: BinaryIO, offset: int, data: bytes) -> None:
    if hasattr(os, "copy_file_range"):
        try:
            copied = os.copy_file_range(previous.fileno(), writer.fileno(), len(data), offset, offset)
            if copied == len(data):
                return
        except OSError as error:
            if error.errno not in (errno.EXDEV, errno.ENOSYS, errno.EOPNOTSUPP, errno.EINVAL):
                raise
    write_at(writer, offset, data)


def move_to_backup(destination: Path, backup: Path) -> None:
    with backup.open("xb"):
        pass
    try:
        destination.replace(backup)
    except OSError:
        backup.unlink()
        raise


def _check_history_limits(keep_versions: int, history_max_count: int, history_max_bytes: int) -> None:
    for option, value in (("--keep-versions", keep_versions), ("--history-max-count", history_max_count),
                          ("--history-max-bytes", history_max_bytes)):
        if type(value) is not int or value < 0:
            raise ValueError(f"{option} 必须是非负整数")


def _copy_version(source: Path, staged: Path, original: FileVersion) -> os.stat_result:
    with source.open("rb") as reader, staged.open("xb") as writer:
        metadata = os.fstat(reader.fileno())
        if stat_identity(metadata) != original:
            raise OSError(f"复制历史版本前文件已变化：{source}")
        for block in read_blocks(reader, 1024 * 1024, original["size"]):
            writer.write(block)
        if writer.tell() != original["size"]:
            raise OSError(errno.EIO, f"历史版本写入不完整：{source}")
        writer.flush()
        shutil.copystat(source, staged, follow_symlinks=False)
        os.fsync(writer.fileno())
    if file_identity(source) != original:
        raise OSError(f"复制历史版本期间文件已变化：{source}")
    return metadata


@dataclass(frozen=True)
class _VersionHistory:
    root: Path
    limit: Optional[int] = None

    def _directory(self, destination: Path, *, create: bool = False) -> Path:
        directory = self.root
        for part in (HISTORY_DIR, *destination.relative_to(self.root).parts):
            directory /= part
            if create:
                directory.mkdir(mode=0o700, exist_ok=True)
            if not stat.S_ISDIR(directory.lstat().st_mode) or (os.name == "nt" and directory.resolve() != directory):
                raise OSError(f"不安全的历史目录：{directory}")
        return directory

    @staticmethod
    def _entries(directory: Path) -> List[Path]:
        return sorted((entry for entry in directory.iterdir()
                       if HISTORY_NAME.fullmatch(entry.name) and stat.S_ISREG(entry.lstat().st_mode)), reverse=True)

    def versions(self, destination: Path) -> List[Path]:
        try:
            directory = self._directory(destination)
        except FileNotFoundError:
            return []
        return self._entries(directory)

    @staticmethod
    def _stored_versions(base: Path) -> Iterator[Tuple[str, Path, int]]:
        pending = [base]
        while pending:
            directory = pending.pop()
            with os.scandir(directory) as entries:
                for entry in entries:
                    metadata = entry.stat(follow_symlinks=False)
                    if stat.S_ISDIR(metadata.st_mode):
                        child = Path(entry.path)
                        if os.name != "nt" or child.resolve() == child:
                            pending.append(child)
                    elif directory != base and stat.S_ISREG(metadata.st_mode) and HISTORY_NAME.fullmatch(entry.name):
                        yield entry.name, Path(entry.path), metadata.st_size

    def prune(self, max_count: int, max_bytes: int) -> None:
        if not (max_count or max_bytes):
            return
        with _path_lock(self.root / HISTORY_DIR):
            try:
                base = self._directory(self.root)
            except FileNotFoundError:
                return
            versions = list(self._stored_versions(base))
            total = sum(size for _, _, size in versions)
            heapq.heapify(versions)
            while len(versions) > 1 and (0 < max_count < len(versions) or 0 < max_bytes < total):
                _, path, size = heapq.heappop(versions)
                path.unlink()
                total -= size
                with suppress(OSError):
                    while path.parent != base:
                        path = path.parent
                        path.rmdir()

    @contextmanager
    def preserve(self, destination: Path, new_digest: Optional[bytes] = None):
        original = file_identity(destination)
        if new_digest is not None and sha256_file(destination) == new_digest:
            yield
            return
        with _path_lock(self.root / HISTORY_DIR):
            directory = self._directory(destination, create=True)
            previous = self._entries(directory)
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S.%fZ")
            if previous and previous[0].name >= stamp:
                latest, _, sequence = previous[0].name.partition("-")
                stamp = f"{latest}-{int(sequence or 0) + 1:06d}"
            saved = directory / stamp
            if os.path.lexists(saved):
                raise FileExistsError(f"历史版本路径已被占用：{saved}")
            with TemporaryDirectory(dir=directory) as temporary:
                staged = Path(temporary) / "version"
                metadata = _copy_version(destination, staged, original)
                staged.replace(saved)
            try:
                yield saved
            except (OSError, KeyboardInterrupt):
                with suppress(FileNotFoundError):
                    if os.path.samestat(metadata, destination.lstat()):
                        saved.unlink(missing_ok=True)
                raise
            if self.limit is not None:
                for old in previous[self.limit - 1:]:
                    old.unlink()


def restore_file(root: Path, relative: str, version: Optional[str] = None) -> None:
    root = root.resolve(strict=True)
    path = Path(relative)
    if path.anchor or not path.parts or any(
        part == ".." or part.casefold() in (STATE_DIR, PARTIAL_DIR, HISTORY_DIR) for part in path.parts
    ):
        raise ValueError("恢复路径必须是目录内的相对文件路径，不能包含 .. 或保留目录")
    destination = target_file(root, relative)
    if os.name == "nt" and destination.resolve() != destination:
        raise ValueError(f"不安全的恢复路径：{relative}")
    history = _VersionHistory(root)
    with _path_lock(destination), _path_lock(root / HISTORY_DIR):
        versions = history.versions(destination)
        if version is None:
            if not versions:
                print(f"暂无历史版本：{relative}")
                return
            print(f"{relative} 的历史版本（UTC，最新在前）：")
            for index, entry in enumerate(versions, 1):
                print(f"  {index}  {entry.name}  {entry.stat().st_size} 字节")
            return
        selected = next((entry for index, entry in enumerate(versions, 1)
                         if version in (str(index), entry.name)), None)
        if selected is None:
            raise ValueError(f"找不到历史版本：{relative}（{version}）。请先列出版本，使用序号或完整时间戳。")
        original = file_identity(destination) if os.path.lexists(destination) else None
        destination.parent.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=destination.parent) as temporary:
            staged = Path(temporary) / "restored"
            _copy_version(selected, staged, file_identity(selected))
            with history.preserve(destination) if original is not None else nullcontext() as saved:
                current = file_identity(destination) if os.path.lexists(destination) else None
                if current != original:
                    raise OSError(f"恢复期间目标文件已变化：{destination}")
                _replace_file(staged, destination)
        print(f"已恢复：{relative}（{selected.name}）")
        if saved is not None:
            print(f"恢复前版本已保存：{saved.name}")


@contextmanager
def _staged_link(destination: Path, text: str, directory: bool):
    with TemporaryDirectory(dir=destination.parent) as temporary:
        staged = Path(temporary) / "link"
        staged.symlink_to(text, target_is_directory=directory)
        yield staged


def _replace_file(staged: Path, destination: Path) -> None:
    try:
        staged.replace(destination)
    except PermissionError as error:
        try:
            original = destination.lstat()
        except FileNotFoundError:
            raise error
        mode = stat.S_IMODE(original.st_mode)
        if not stat.S_ISREG(original.st_mode) or original.st_nlink != 1 or mode & stat.S_IWUSR:
            raise
        destination.chmod(mode | stat.S_IWUSR)
        try:
            staged.replace(destination)
        except (OSError, KeyboardInterrupt):
            with suppress(FileNotFoundError):
                if os.path.samestat(original, destination.lstat()):
                    destination.chmod(mode)
            raise


def _commit_entry(
    source: Path, destination: Path, staged: Path, version: FileVersion, diff: DirectoryDiff, backup: Optional[Path],
) -> FileVersion:
    link = "symlink" in version
    if destination in diff._versions:
        if file_identity(destination, link=link) != diff._versions[destination]:
            raise OSError(f"同步期间目标文件已变化：{destination}")
        if backup is None and source in diff._versions and version != diff._versions[source]:
            raise OSError(f"目标文件已修改，同步期间源文件也已变化：{source}")
    elif os.path.lexists(destination):
        raise FileExistsError(f"同步期间目标文件已出现：{destination}")
    if backup is not None:
        move_to_backup(destination, backup)
    try:
        if link:
            staged.replace(destination)
        else:
            _replace_file(staged, destination)
    except OSError:
        if backup is not None:
            backup.replace(destination)
        raise
    return file_identity(destination, link=link)


def transfer_link(source: Path, destination: Path, diff: DirectoryDiff, backup: Optional[Path]) -> FileState:
    version = diff._versions[source]
    text = os.readlink(source)
    with _staged_link(destination, text, bool(version.get("link_dir"))) as staged:
        if file_identity(source, link=True) != version:
            raise SourceChangedError(f"同步期间源链接已变化：{source}")
        target_version = _commit_entry(source, destination, staged, version, diff, backup)
    return FileState(sha256=_link_hash(text), source=version, target=target_version)


def _sync_mode(source: Path, destination: Path, digest: str, diff: DirectoryDiff, block_size: int) -> FileState:
    version = diff._versions[source]
    if file_identity(source) != version:
        raise SourceChangedError(f"同步权限前源文件已变化：{source}")
    with destination.open("rb") as stream:
        metadata = os.fstat(stream.fileno())
        if stat_identity(metadata) != diff._versions[destination]:
            raise OSError(f"同步权限前目标文件已变化：{destination}")
        if metadata.st_nlink == 1 and hasattr(os, "fchmod"):
            try:
                os.fchmod(stream.fileno(), version["mode"])
            except PermissionError:
                pass
            else:
                if not os.path.samestat(metadata, destination.lstat()):
                    raise OSError(f"同步权限期间目标文件已变化：{destination}")
                return FileState(sha256=digest, source=version, target=stat_identity(os.fstat(stream.fileno())))
    return transfer_file(source, destination, block_size, diff)


def transfer_file(
    source: Path, destination: Path, block_size: int, diff: DirectoryDiff, *,
    reuse_from: Optional[Path] = None, backup: Optional[Path] = None,
    meter: Optional[TransferProgress] = None, history: Optional[_VersionHistory] = None,
) -> FileState:
    before = meter.done if meter else 0
    for attempt in range(2):
        try:
            return _transfer_once(source, destination, block_size, diff, reuse_from, backup, meter, history)
        except SourceChangedError as error:
            if attempt == 1:
                raise SourceChangedError(f"同步期间源文件已变化，重试一次后仍不稳定：{source}") from error
            if meter:
                meter.done = before
            reuse_from = None
        except OSError as error:
            if error.errno in DISK_FULL_ERRORS:
                reason = "磁盘空间不足"
            elif error.errno == errno.EIO:
                reason = "磁盘读写失败"
            else:
                raise
            message = f"{reason}（{error.strerror}）"
            try:
                _discard_partials(destination)
            except OSError as cleanup_error:
                message += f"；清理临时文件失败：{cleanup_error}"
            raise OSError(error.errno, message, str(destination)) from error


def _transfer_once(
    source: Path, destination: Path, block_size: int, diff: DirectoryDiff, reuse_from: Optional[Path],
    backup: Optional[Path], meter: Optional[TransferProgress], history: Optional[_VersionHistory],
) -> FileState:
    header = progress_header(source, block_size)
    with (
        (reuse_from or source).open("rb") as reader,
        destination.open("rb") if destination.exists() else nullcontext() as previous,
        _open_partials(destination) as (partial, progress, writer, journal),
    ):
        def check_source() -> None:
            if progress_header(source, block_size) != header:
                journal.truncate(0)
                raise SourceChangedError(f"同步期间源文件已变化：{source}")

        offset = resume_offset(writer, journal, header, block_size)
        diff.bytes_resumed += offset
        if meter and offset:
            meter.advance(offset, skipped=True)
        reader.seek(offset)
        if previous is not None:
            previous.seek(offset)
        for data in read_blocks(reader, block_size):
            existing = previous.read(len(data)) if previous is not None else None
            if reuse_from is not None:
                reuse_block(reader, writer, offset, data)
                diff.bytes_reused += len(data)
            elif existing == data:
                reuse_block(previous, writer, offset, existing)
                diff.bytes_reused += len(data)
            else:
                diff.bytes_written += write_at(writer, offset, data)
            append_progress(journal, block_record(data))
            offset += len(data)
            if meter:
                meter.advance(len(data))
        writer.truncate(offset)
        check_source()
        digest = sha256_file(partial)
        verified = digest == sha256_file(source)
        check_source()
        if not verified:
            journal.truncate(0)
            raise OSError(f"文件校验失败：{source}")
        shutil.copystat(source, partial)
        os.fsync(writer.fileno())
        source_version = file_identity(source)
        check_source()

    with history.preserve(destination, digest) if history and previous is not None else nullcontext():
        if history and file_identity(source) != source_version:
            raise SourceChangedError(f"保存历史版本期间源文件已变化：{source}")
        target_version = _commit_entry(source, destination, partial, source_version, diff, backup)
    _finish_progress(progress)
    return FileState(sha256=digest.hex(), source=source_version, target=target_version)


def apply_rename(
    source: Path, old: Path, new: Path, block_size: int, diff: DirectoryDiff, *, delete: bool, digest: str,
    meter: Optional[TransferProgress] = None,
) -> Tuple[bool, FileState]:
    if new.exists():
        raise FileExistsError(f"重命名目标已存在：{new}")
    if file_identity(source) != diff._versions[source]:
        raise SourceChangedError(f"重命名前源文件已变化：{source}")
    if file_identity(old) != diff._versions[old]:
        raise OSError(f"重命名前目标文件已变化：{old}")

    if delete and old.stat().st_nlink == 1 and not any(path.exists() for path in partial_paths(new)):
        try:
            old.rename(new)
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
        else:
            try:
                shutil.copystat(source, new)
                if file_identity(source) != diff._versions[source]:
                    raise SourceChangedError(f"重命名期间源文件已变化：{source}")
            except OSError:
                new.rename(old)
                raise
            diff.bytes_reused += diff._versions[source]["size"]
            if meter:
                meter.advance(diff._versions[source]["size"], skipped=True)
            return True, FileState(sha256=digest, source=diff._versions[source], target=file_identity(new))

    return False, transfer_file(source, new, block_size, diff, reuse_from=old, meter=meter)


def _conflict_copy_path(destination: Path, stamp: str) -> Path:
    limit = 255
    if hasattr(os, "pathconf"):
        with suppress(OSError, ValueError):
            maximum = os.pathconf(destination.parent, "PC_NAME_MAX")
            if maximum > 0:
                limit = maximum
    counter = 0
    while True:
        marker = f".conflict-{stamp}" + (f"-{counter}" if counter else "")
        name = destination.stem + marker + destination.suffix
        if len(os.fsencode(name)) > limit:
            name = hashlib.sha256(os.fsencode(destination.name)).hexdigest()[:16] + marker
            if len(os.fsencode(name + destination.suffix)) <= limit:
                name += destination.suffix
        candidate = destination.with_name(name)
        if not os.path.lexists(candidate):
            return candidate
        counter += 1


def plan_conflicts(diff: DirectoryDiff, source: Path, target: Path, policy: str, delete: bool, now: datetime) -> None:
    stamp = now.strftime("%Y%m%d-%H%M%S")
    if delete and not diff._baseline:
        for relative in diff.extra:
            if target / relative not in diff._versions:
                diff._versions[target / relative] = file_identity(target_file(target, relative))
        diff.conflicts = sorted(diff.conflicts + diff.extra)
        diff.extra = []
    for relative in diff.conflicts:
        destination = target / relative
        if relative in diff.delete_modify_conflicts:
            action = diff.delete_modify_conflicts[relative]
        elif source / relative not in diff._versions:
            action = "delete" if policy == "source" and delete else "target"
            if policy == "both" and delete and relative not in diff._baseline:
                action = "archive"
        elif destination not in diff._versions:
            action = "target" if policy == "target" else "source"
        else:
            action = policy
        diff.conflict_actions[relative] = action
        if action in ("both", "archive"):
            candidate = _conflict_copy_path(destination, stamp)
            diff.conflict_copies[relative] = candidate.relative_to(target).as_posix()


def sync_directories(
    source: Path, target: Path, *, checksum: bool = False, delete: bool = False,
    dry_run: bool = False, block_size: int = DEFAULT_BLOCK_SIZE, conflict: str = "both", two_way: bool = False,
    exclude: Sequence[str] = (), keep_versions: int = 0, history_max_count: int = 0, history_max_bytes: int = 0,
    meter: Optional[TransferProgress] = None, log: SyncLog = NO_LOG,
) -> DirectoryDiff:
    _check_history_limits(keep_versions, history_max_count, history_max_bytes)
    if two_way and delete:
        raise ValueError("双向同步不支持 --delete")
    if conflict not in CONFLICT_POLICIES:
        raise ValueError(f"无效的冲突策略：{conflict}")
    if block_size <= 0:
        raise ValueError("块大小必须是正整数")
    source, target = _sync_roots(source, target)
    state = state_path(source, target)
    roots = (target, source) if two_way else (target,)
    histories = {root: _VersionHistory(root, keep_versions) for root in roots if keep_versions}
    with _path_lock(state):
        diff = _sync_locked(source, target, state, checksum=checksum, delete=delete, dry_run=dry_run, exclude=exclude,
                            block_size=block_size, conflict=conflict, two_way=two_way, histories=histories,
                            meter=meter, log=log)
        if not dry_run:
            for history in histories.values():
                history.prune(history_max_count, history_max_bytes)
            if diff.state_warning or diff._next_state != diff._baseline or not state.exists():
                save_state(state, diff._next_state)
            else:
                os.utime(state, follow_symlinks=False)
        return diff


def _sync_locked(
    source: Path, target: Path, state: Path, *, checksum: bool, delete: bool, dry_run: bool, exclude: Sequence[str],
    block_size: int, conflict: str, two_way: bool, histories: Dict[Path, _VersionHistory],
    meter: Optional[TransferProgress], log: SyncLog,
) -> DirectoryDiff:
    diff = compare_directories(source, target, checksum=checksum, two_way=two_way, exclude=exclude)
    now = datetime.now(timezone.utc)
    plan_conflicts(diff, source, target, conflict, delete, now)
    if diff.state_warning:
        log.event("state", state, "warning", reason=diff.state_warning)
    for relative, action in diff.conflict_actions.items():
        result = "skipped" if action == "target" and not two_way else "planned"
        log.event("conflict", relative, "dry-run" if dry_run else result,
                  action=action, backup=diff.conflict_copies.get(relative))
    if not delete and log.enabled:
        for relative in diff.extra:
            log.event("keep", relative, "dry-run" if dry_run else "skipped")

    def check_ignore_rules() -> None:
        if load_ignore_rules(source, exclude=exclude) != diff._ignore_rules:
            raise SourceChangedError(f"同步期间忽略规则已变化，已停止清理：{source / IGNORE_FILE}")

    def copy_jobs():
        for origin, destination, added, modified in (
            (source, target, diff.added, diff.modified), (target, source, diff.reverse_added, diff.reverse_modified),
        ):
            for operation, names in (("copy", added), ("update", modified)):
                for relative in names:
                    link = "symlink" in diff._versions.get(origin / relative, {})
                    action = "chmod" if relative in diff._mode_only else operation
                    yield "symlink" if link else action, origin, destination, relative, None
        for relative, action in diff.conflict_actions.items():
            if action in ("both", "source"):
                origin, destination = source, target
            elif two_way and action == "target":
                origin, destination = target, source
            else:
                continue
            link = "symlink" in diff._versions.get(origin / relative, {})
            yield "symlink" if link else "resolve", origin, destination, relative, diff.conflict_copies.get(relative)

    directories = ((target, diff.added_dirs), (source, diff.reverse_added_dirs))
    rename_action = "rename" if delete else "copy-local"
    if dry_run:
        if log.enabled:
            for root, names in directories:
                for relative in names:
                    log.event("mkdir", relative, "dry-run", destination=root)
            for operation, _, destination, relative, _ in copy_jobs():
                log.event(operation, relative, "dry-run", destination=destination)
            for old, new in diff.renamed:
                log.event(rename_action, new, "dry-run", old=old)
            if delete:
                for relative in diff.extra:
                    log.event("delete", relative, "dry-run")
        return diff

    if meter:
        total = sum(file_identity(origin / name)["size"] for operation, origin, _, name, _ in copy_jobs()
                    if operation not in ("symlink", "chmod"))
        meter.start(total + sum(diff._versions[source / new]["size"] for _, new in diff.renamed))

    for root, names in directories:
        for relative in names:
            with log.operation("mkdir", relative, destination=root):
                target_path(root, relative).mkdir(parents=True, exist_ok=True)
    for operation, origin, destination, relative, backup_name in copy_jobs():
        with log.operation(operation, relative, destination=destination):
            backup = target_file(target, backup_name) if backup_name else None
            if operation == "symlink":
                entry = transfer_link(origin / relative, target_path(destination, relative, link=True), diff, backup)
            elif operation == "chmod":
                entry = _sync_mode(origin / relative, target_file(destination, relative), diff._mode_only[relative],
                                   diff, block_size)
            else:
                entry = transfer_file(
                    origin / relative, target_file(destination, relative), block_size, diff, backup=backup, meter=meter,
                    history=histories.get(destination),
                )
        if origin == target:
            entry["source"], entry["target"] = entry["target"], entry["source"]
        diff._next_state[relative] = entry
    copied = []
    if delete and diff.renamed:
        check_ignore_rules()
    for old, new in diff.renamed:
        with log.operation(rename_action, new, old=old):
            moved, diff._next_state[new] = apply_rename(
                source / new, target_file(target, old), target_file(target, new), block_size, diff, delete=delete,
                digest=diff._rename_hashes[new], meter=meter,
            )
        if moved:
            diff._next_state.pop(old, None)
        if delete and not moved:
            copied.append(old)
    removals = diff.extra + copied + [
        path for path, action in diff.conflict_actions.items() if action in ("delete", "archive")
    ]
    if delete and removals:
        check_ignore_rules()
        for relative in removals:
            archive = diff.conflict_actions.get(relative) == "archive"
            with log.operation("archive" if archive else "delete", relative):
                version = diff._versions.get(target / relative)
                link = version is not None and "symlink" in version
                destination = target_path(target, relative, link=True) if link else target_file(target, relative)
                if version is not None and file_identity(destination, link=link) != version:
                    raise OSError(f"删除前目标文件已变化：{destination}")
                if archive:
                    move_to_backup(destination, target_file(target, diff.conflict_copies[relative]))
                else:
                    destination.unlink()
            diff._next_state.pop(relative, None)
    if diff.state_warning:
        with state.open("rb") as damaged, NamedTemporaryFile(
            dir=state.parent, prefix=state.stem + ".corrupt-", delete=False,
        ) as saved:
            shutil.copyfileobj(damaged, saved)
        diff.state_warning += f"；原状态已备份至 {saved.name}"
    if diff.conflicts:
        diff.report_path = state.with_suffix(".conflicts.json")
        entries = []
        for path, action in diff.conflict_actions.items():
            entry = {"path": path, "action": action, "copy": diff.conflict_copies.get(path)}
            if path in diff.delete_modify_conflicts:
                entry["type"] = "delete_modify"
                entry["deleted_side"] = "target" if action == "source" else "source"
            entries.append(entry)
        write_json(diff.report_path, {
            "time": now.isoformat(), "policy": conflict, "two_way": two_way,
            "conflicts": entries,
        })
    return diff


def source_snapshot(
    source: Path, checksum: bool, rules: Optional[IgnoreRules] = None,
) -> Tuple[Set[str], Dict[FileInfo, Optional[bytes]], IgnoreRules]:
    directories = set()
    if rules is None:
        rules = load_ignore_rules(source)
    root = os.fspath(source)
    files = {
        entry: sha256_file(os.path.join(root, entry.path))
        if entry.link_target is None and (checksum or entry.path == IGNORE_FILE) else None
        for entry in scan_directory(source, directories=directories, ignore_rules=rules)
    }
    return directories, files, rules


def watch_directories(
    source: Path, target: Path, *, interval: float = DEFAULT_INTERVAL, debounce: float = DEFAULT_DEBOUNCE,
    checksum: bool = False, delete: bool = False, dry_run: bool = False, block_size: int = DEFAULT_BLOCK_SIZE,
    conflict: str = "both", two_way: bool = False, exclude: Sequence[str] = (), keep_versions: int = 0,
    history_max_count: int = 0, history_max_bytes: int = 0, log: SyncLog = NO_LOG,
) -> None:
    _check_history_limits(keep_versions, history_max_count, history_max_bytes)
    if two_way and delete:
        raise ValueError("双向同步不支持 --delete")
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("轮询间隔必须是大于 0 的有限秒数")
    if not math.isfinite(debounce) or debounce < 0:
        raise ValueError("防抖时间必须是非负的有限秒数")
    observed = None
    deadline = None
    arrow = "↔" if two_way else "→"
    print(f"监听：{source} {arrow} {target}，每 {interval:g} 秒扫描一次，防抖 {debounce:g} 秒，按 Ctrl+C 退出。", flush=True)
    try:
        while True:
            delay = interval
            try:
                rules = load_ignore_rules(source, exclude=exclude, peer=target if two_way else None)
                if two_way:
                    current = source_snapshot(source, checksum, rules), source_snapshot(target, checksum, rules)
                else:
                    current = source_snapshot(source, checksum, rules)
                now = time.monotonic()
                if current != observed:
                    deadline = now if observed is None else now + debounce
                    observed = current
                if deadline is not None and now >= deadline:
                    with terminal_progress(verbose=log.verbose) as meter:
                        diff = sync_directories(
                            source, target, checksum=checksum, delete=delete, dry_run=dry_run,
                            block_size=block_size, conflict=conflict, two_way=two_way, exclude=exclude,
                            keep_versions=keep_versions, history_max_count=history_max_count,
                            history_max_bytes=history_max_bytes, meter=meter, log=log,
                        )
                    deadline = None
                    log.event("sync", source, "dry-run" if dry_run else "success", target=target)
                    print_sync_result(source, target, diff, delete=delete, dry_run=dry_run)
                    sys.stdout.flush()
                elif deadline is not None:
                    delay = min(interval, deadline - now)
            except (FileNotFoundError, SourceChangedError) as error:
                log.event("watch", source, "retry", error=str(error))
                print(f"本轮未完成，下次扫描重试：{error}", file=sys.stderr)
            time.sleep(delay)
    except KeyboardInterrupt:
        print("\n已停止监听。", flush=True)


class TokenBucket:
    def __init__(self, rate: int):
        if type(rate) is not int or not 1 <= rate < 2**63:
            raise ValueError("--rate-limit 必须是正整数（字节/秒）")
        self.rate = rate
        self.capacity = max(1, rate // 100)
        self._tokens = 0.0
        self._updated = time.monotonic()
        self._lock = Lock()

    def acquire(self, size: int) -> None:
        with self._lock:
            now = time.monotonic()
            available = self._tokens + (now - self._updated) * self.rate
            self._updated = now
            self._tokens = min(self.capacity, available) - size
            delay = -self._tokens / self.rate
        if delay > 0:
            time.sleep(delay)


@dataclass
class _LimitedWriter:
    stream: BinaryIO
    bucket: TokenBucket

    def write(self, data: bytes) -> int:
        view = memoryview(data)
        step = self.bucket.capacity
        for offset in range(0, len(view), step):
            chunk = view[offset:offset + step]
            self.bucket.acquire(len(chunk))
            self.stream.write(chunk)
            self.stream.flush()
        return len(data)

    def flush(self) -> None:
        self.stream.flush()


def _write_header(stream: BinaryIO, kind: str, **fields) -> None:
    data = json.dumps({"type": kind, **fields}, separators=(",", ":")).encode("utf-8")
    if len(data) > MAX_HEADER_SIZE:
        raise ValueError("协议头过长")
    stream.write(len(data).to_bytes(4, "big") + data)


def _read_exact(stream: BinaryIO, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        chunk = stream.read(size - len(data))
        if not chunk:
            raise ConnectionError("推送连接提前关闭")
        data.extend(chunk)
    return bytes(data)


def _read_header(stream: BinaryIO) -> dict:
    length = int.from_bytes(_read_exact(stream, 4), "big")
    if not 0 < length <= MAX_HEADER_SIZE:
        raise ValueError("协议头长度无效")
    try:
        header = json.loads(_read_exact(stream, length).decode("utf-8"))
    except (ValueError, RecursionError) as error:
        raise ValueError("JSON 协议头无效") from error
    if not isinstance(header, dict) or not isinstance(header.get("type"), str):
        raise ValueError("缺少消息类型")
    return header


def _push_reply(reader: BinaryIO) -> dict:
    reply = _read_header(reader)
    if reply["type"] == "error":
        raise OSError(f"服务端拒绝推送：{reply.get('message', '未知错误')}")
    return reply


def _valid_push_offset(offset: object, size: int) -> bool:
    return type(offset) is int and 0 <= offset <= size and (offset == size or offset % DEFAULT_BLOCK_SIZE == 0)


def _begin_push_file(reader: BinaryIO, writer: BinaryIO, name: str, version: FileVersion) -> int:
    size = version["size"]
    fields = {"path": name, "size": size, "mtime_ns": version["mtime_ns"], "mode": version["mode"]}
    if size <= DEFAULT_BLOCK_SIZE:
        _write_header(writer, "file", **fields)
        return 0
    source_id = hashlib.sha256(json.dumps(version, sort_keys=True).encode()).hexdigest()
    _write_header(writer, "resume_file", **fields, source_id=source_id)
    writer.flush()
    reply = _push_reply(reader)
    offset = reply.get("offset")
    if reply["type"] != "resume" or not _valid_push_offset(offset, size):
        raise ValueError("服务端续传偏移无效")
    return offset


def _plan_push(source: Path, *, exclude: Sequence[str] = ()) -> Tuple[List[str], PushFiles]:
    directories = set()
    files = list(_iter_file_versions(source, load_ignore_rules(source, exclude=exclude), directories))
    return sorted(directories), files


def send_push(
    source: Path, reader: BinaryIO, writer: BinaryIO, *, rate_limit: Optional[int] = None, exclude: Sequence[str] = (),
) -> Tuple[int, int]:
    bucket = TokenBucket(rate_limit) if rate_limit is not None else None
    return _send_batch(source, reader, writer, *_plan_push(source, exclude=exclude), bucket)


def _send_batch(
    source: Path, reader: BinaryIO, writer: BinaryIO, directories: List[str], files: PushFiles,
    bucket: Optional[TokenBucket], meter: Optional[TransferProgress] = None,
) -> Tuple[int, int]:
    chunk_size = DEFAULT_BLOCK_SIZE
    if bucket is not None:
        writer = _LimitedWriter(writer, bucket)
        if meter:
            chunk_size = min(chunk_size, bucket.capacity)
    _write_header(writer, "push", version=1)
    for name in directories:
        _write_header(writer, "dir", path=name)
    total = resumed = 0
    for name, version in files:
        path = source / name
        if "symlink" in version:
            text = os.readlink(path)
            if file_identity(path, link=True) != version:
                raise SourceChangedError(f"推送前源链接已变化：{path}")
            _write_header(writer, "symlink", path=name, target=text, directory=bool(version.get("link_dir")))
            continue
        size = version["size"]
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            if stat_identity(os.fstat(stream.fileno())) != version:
                raise SourceChangedError(f"推送前源文件已变化：{path}")
            offset = _begin_push_file(reader, writer, name, version)
            resumed += offset
            if offset:
                if meter:
                    meter.advance(offset, skipped=True)
                for chunk in read_blocks(stream, DEFAULT_BLOCK_SIZE, offset):
                    digest.update(chunk)
            for chunk in read_blocks(stream, chunk_size, size - offset):
                digest.update(chunk)
                writer.write(chunk)
                if meter:
                    meter.advance(len(chunk))
            if stream.tell() != size or file_identity(path) != version:
                raise SourceChangedError(f"推送期间源文件已变化：{path}")
        _write_header(writer, "end_file", sha256=digest.hexdigest())
        total += size
    _write_header(writer, "done")
    writer.flush()
    reply = _push_reply(reader)
    if reply != {"type": "ok", "files": len(files), "bytes": total}:
        raise ValueError("服务端推送确认不匹配")
    return len(files), total - resumed


def _push_path(target: Path, name: object, *, link: bool = False) -> Path:
    if not isinstance(name, str) or any(char in name for char in ("\\", ":", "\0")):
        raise ValueError("推送路径无效")
    parts = name.split("/")
    if name.startswith("/") or ".." in parts:
        raise ValueError("推送路径必须是没有 .. 分量的相对路径")
    for part in parts:
        if part in ("", ".") or part.casefold() in (STATE_DIR, PARTIAL_DIR, HISTORY_DIR):
            raise ValueError("推送路径无效或为保留路径")
        if os.name == "nt" and part.endswith((" ", ".")):
            raise ValueError("推送路径无效")
    path = target_path(target, name, link=link)
    resolved = path.parent.resolve() / path.name if link else path.resolve()
    if target not in resolved.parents:
        raise ValueError("推送路径超出接收目录")
    return path


def _receive_link(path: Path, header: dict) -> None:
    text = header.get("target")
    directory = header.get("directory", False)
    if not isinstance(text, str) or not text or "\0" in text or type(directory) is not bool:
        raise ValueError("符号链接参数无效")
    if CONFLICT_COPY.search(path.name) or header["path"] == IGNORE_FILE:
        raise ValueError("不能向保留路径写入符号链接")
    if os.path.lexists(path) and not path.is_symlink():
        raise ValueError("不能用符号链接覆盖普通文件或目录")
    with _staged_link(path, text, directory) as staged:
        staged.replace(path)


def _install_received_file(
    staged: Path, path: Path, header: dict, digest: bytes, history: Optional[_VersionHistory],
) -> None:
    mtime = header["mtime_ns"]
    os.utime(staged, ns=(mtime, mtime))
    if "mode" in header:
        staged.chmod(header["mode"])
    try:
        with history.preserve(path, digest) if history and path.exists() else nullcontext():
            _replace_file(staged, path)
    except OSError:
        if os.name == "nt" and staged.is_file():
            staged.chmod(stat.S_IWRITE)
        raise


def _receive_resumable(
    reader: BinaryIO, writer: BinaryIO, path: Path, header: dict, history: Optional[_VersionHistory],
) -> None:
    size, mtime = header["size"], header["mtime_ns"]
    source_id = header.get("source_id")
    if not isinstance(source_id, str) or not SHA256_HEX.fullmatch(source_id):
        raise ValueError("续传源文件标识无效")
    checkpoint = f"push-v1 {source_id} {size} {mtime} {DEFAULT_BLOCK_SIZE}\n".encode("ascii")
    with _open_partials(path, remote=True) as (partial, progress, output, journal):
        offset = resume_offset(output, journal, checkpoint, DEFAULT_BLOCK_SIZE)
        if not _valid_push_offset(offset, size):
            journal.truncate(len(checkpoint))
            journal.seek(len(checkpoint))
            output.truncate(0)
            offset = 0
        _write_header(writer, "resume", offset=offset)
        writer.flush()
        while offset < size:
            chunk = _read_exact(reader, min(DEFAULT_BLOCK_SIZE, size - offset))
            offset += write_at(output, offset, chunk)
            append_progress(journal, block_record(chunk))
        trailer = _read_header(reader)
        digest = sha256_file(partial)
        if trailer != {"type": "end_file", "sha256": digest.hex()}:
            journal.truncate(0)
            raise ValueError("文件 SHA-256 校验失败")
        os.fsync(output.fileno())
    _install_received_file(partial, path, header, digest, history)
    _finish_progress(progress)


def _receive_file(
    reader: BinaryIO, writer: BinaryIO, path: Path, header: dict, history: Optional[_VersionHistory],
) -> int:
    size, mtime = header.get("size"), header.get("mtime_ns")
    if type(size) is not int or not 0 <= size < 2**63:
        raise ValueError("文件大小无效")
    if type(mtime) is not int or not -(2**63) <= mtime < 2**63:
        raise ValueError("文件修改时间无效")
    if "mode" in header and (type(header["mode"]) is not int or not 0 <= header["mode"] <= 0o777):
        raise ValueError("文件权限无效")
    if CONFLICT_COPY.search(path.name) or path.is_symlink() or (path.exists() and not path.is_file()):
        raise ValueError("目标不是可写入的普通文件")
    if header["type"] == "resume_file":
        _receive_resumable(reader, writer, path, header, history)
        return size
    temporary = NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with temporary:
            digest = hashlib.sha256()
            for chunk in read_blocks(reader, DEFAULT_BLOCK_SIZE, size):
                digest.update(chunk)
                temporary.write(chunk)
            if temporary.tell() != size:
                raise ConnectionError("文件内容不完整")
            if _read_header(reader) != {"type": "end_file", "sha256": digest.hexdigest()}:
                raise ValueError("文件 SHA-256 校验失败")
            temporary.flush()
            os.fsync(temporary.fileno())
        _install_received_file(Path(temporary.name), path, header, digest.digest(), history)
    finally:
        Path(temporary.name).unlink(missing_ok=True)
    _discard_partials(path, remote=True)
    return size


def receive_push(
    target: Path, reader: BinaryIO, writer: BinaryIO, *, keep_versions: int = 0,
    history_max_count: int = 0, history_max_bytes: int = 0, log: SyncLog = NO_LOG,
) -> None:
    count = total = 0
    name = None
    try:
        target = target.resolve(strict=True)
        _check_history_limits(keep_versions, history_max_count, history_max_bytes)
        history = _VersionHistory(target, keep_versions) if keep_versions else None
        hello = _read_header(reader)
        if hello["type"] != "push" or type(hello.get("version")) is not int or hello["version"] != 1:
            raise ValueError("不支持的推送协议版本")
        while True:
            name = None
            header = _read_header(reader)
            kind = header["type"]
            if kind == "done":
                break
            if kind not in ("dir", "file", "resume_file", "symlink"):
                raise ValueError("未知推送消息")
            name = header.get("path")
            with _path_lock(target):
                path = _push_path(target, name, link=kind == "symlink")
                if kind == "dir":
                    path.mkdir(parents=True, exist_ok=True)
                    log.event("mkdir", name, "success")
                    continue
                path.parent.mkdir(parents=True, exist_ok=True)
            with _path_lock(path):
                if kind == "symlink":
                    with _path_lock(target):
                        _receive_link(path, header)
                else:
                    total += _receive_file(reader, writer, path, header, history)
                count += 1
                log.event("receive", name, "success")
        if history:
            history.prune(history_max_count, history_max_bytes)
    except (OSError, ValueError, OverflowError, RecursionError) as error:
        log.event("receive", name if isinstance(name, str) else target, "failed", error=str(error))
        _write_header(writer, "error", message=str(error)[:512])
    else:
        _write_header(writer, "ok", files=count, bytes=total)
    writer.flush()


def _check_workers(workers: int) -> None:
    if type(workers) is not int or not 1 <= workers <= MAX_WORKERS:
        raise ValueError(f"--workers 必须是 1 到 {MAX_WORKERS} 之间的整数")


def _serve_connection(target: Path, connection: socket.socket, log: SyncLog, history_options: dict) -> None:
    try:
        with connection:
            connection.settimeout(TCP_TIMEOUT)
            with connection.makefile("rb") as reader, connection.makefile("wb") as writer:
                receive_push(target, reader, writer, log=log, **history_options)
    except OSError as error:
        log.event("connection", target, "failed", error=str(error))
        print(f"推送连接异常：{error}", file=sys.stderr)


def serve(
    target: Path, host: str, port: int, workers: int = DEFAULT_WORKERS, *, keep_versions: int = 0,
    history_max_count: int = 0, history_max_bytes: int = 0, log: SyncLog = NO_LOG,
) -> None:
    _check_workers(workers)
    history_options = dict(keep_versions=keep_versions, history_max_count=history_max_count,
                           history_max_bytes=history_max_bytes)
    _check_history_limits(**history_options)
    if not 0 <= port <= 65535:
        raise ValueError("监听端口必须在 0 到 65535 之间")
    target = target.resolve(strict=True)
    with socket.create_server((host, port)) as listener, ThreadPoolExecutor(max_workers=workers) as pool:
        print(f"TCP {host}:{listener.getsockname()[1]} → {target}，按 Ctrl+C 停止", flush=True)
        pending = {}
        try:
            while True:
                if len(pending) >= workers:
                    finished, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for future in finished:
                        del pending[future]
                        future.result()
                connection, _ = listener.accept()
                pending[pool.submit(_serve_connection, target, connection, log, history_options)] = connection
        except KeyboardInterrupt:
            print("\n已停止监听。")
        finally:
            for connection in pending.values():
                with suppress(OSError):
                    connection.shutdown(socket.SHUT_RDWR)


def push_directory(
    source: Path, host: str, port: int, workers: int = DEFAULT_WORKERS, *, rate_limit: Optional[int] = None,
    exclude: Sequence[str] = (), meter: Optional[TransferProgress] = None, log: SyncLog = NO_LOG,
) -> Tuple[int, int]:
    _check_workers(workers)
    if not 1 <= port <= 65535:
        raise ValueError("推送端口必须在 1 到 65535 之间")
    bucket = TokenBucket(rate_limit) if rate_limit is not None else None
    directories, files = _plan_push(source, exclude=exclude)
    if meter:
        meter.start(sum(version["size"] for _, version in files if "symlink" not in version))
    count = min(workers, max(1, len(files)))

    def send_batch(index: int) -> Tuple[int, int]:
        batch = files[index::count] if count > 1 else files
        folders = directories if index == 0 else []

        def record_batch(status: str, **details) -> None:
            if not log.enabled:
                return
            for name in folders:
                log.event("push-dir", name, status, **details)
            for name, _ in batch:
                log.event("push", name, status, **details)

        try:
            with socket.create_connection((host, port), timeout=TCP_TIMEOUT) as connection:
                with connection.makefile("rb") as reader, connection.makefile("wb") as writer:
                    result = _send_batch(source, reader, writer, folders, batch, bucket, meter)
        except (OSError, ValueError) as error:
            record_batch("unconfirmed", error=str(error))
            raise
        record_batch("success")
        return result

    if count == 1:
        return send_batch(0)
    files.sort(key=lambda item: item[1]["size"], reverse=True)
    with ThreadPoolExecutor(max_workers=count) as pool:
        results = list(pool.map(send_batch, range(count)))
    return sum(number for number, _ in results), sum(size for _, size in results)


def print_scan(root: Path, *, exclude: Sequence[str] = ()) -> None:
    print(f"{'SIZE (B)':>10}  {'MODIFIED (UTC)':<19}  PATH")
    for entry in scan_directory(root, ignore_rules=load_ignore_rules(root, exclude=exclude)):
        modified = datetime.fromtimestamp(entry.mtime_ns // 1_000_000_000, timezone.utc)
        label = entry.path if entry.link_target is None else f"{entry.path} → {entry.link_target}"
        print(f"{entry.size:>10}  {modified:%Y-%m-%d %H:%M:%S}  {label}")


def print_conflicts(diff: DirectoryDiff, *, dry_run: bool) -> None:
    if diff.state_warning:
        print(f"警告：{diff.state_warning}", file=sys.stderr)
    if diff.conflicts:
        print(f"冲突报告（{len(diff.conflicts)}）：")
        for path in diff.conflicts:
            if path in diff.delete_modify_conflicts:
                modified, deleted = ("源端", "目标端") if diff.delete_modify_conflicts[path] == "source" else ("目标端", "源端")
                restore = "将补回" if dry_run else "已补回"
                print(f"  {path}：删改冲突，保留{modified}修改，{restore}{deleted}删除的文件")
                continue
            action = CONFLICT_ACTIONS.get(diff.conflict_actions.get(path), "双边变化或缺少共同版本")
            copy = f"，冲突副本：{diff.conflict_copies[path]}" if path in diff.conflict_copies else ""
            print(f"  {path}：{action}{copy}")
        if diff.report_path:
            print(f"报告文件：{diff.report_path}")


def print_status(diff: DirectoryDiff, state: Path) -> None:
    pending = sum(len(paths) for paths in (
        diff.added, diff.modified, diff.renamed, diff.reverse_added, diff.reverse_modified,
    ))
    if diff.state_warning:
        print(f"警告：{diff.state_warning}", file=sys.stderr)
        last_sync = "未知"
    else:
        try:
            timestamp = state.lstat().st_mtime
        except FileNotFoundError:
            last_sync = "从未同步"
        else:
            last_sync = datetime.fromtimestamp(timestamp, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"源文件：{diff.source_count}  目标文件：{diff.target_count}  待同步：{pending}  "
          f"冲突：{len(diff.conflicts)}  上次同步：{last_sync}")


def _change_counts(directories: List[str], added: List[str], modified: List[str]) -> str:
    return f"新增目录 {len(directories)}，新增文件 {len(added)}，修改文件 {len(modified)}"


def print_diff_summary(diff: DirectoryDiff) -> None:
    if diff.state_warning:
        print(f"警告：{diff.state_warning}", file=sys.stderr)
    forward = _change_counts(diff.added_dirs, diff.added, diff.modified)
    if diff.two_way:
        reverse = _change_counts(diff.reverse_added_dirs, diff.reverse_added, diff.reverse_modified)
        print(f"源 → 目标：{forward}")
        print(f"目标 → 源：{reverse}")
        print(f"冲突 {len(diff.conflicts)}")
    else:
        print(f"{forward}，重命名 {len(diff.renamed)}，目标多余 {len(diff.extra)}，冲突 {len(diff.conflicts)}")


def print_diff(diff: DirectoryDiff, *, delete: bool, dry_run: bool) -> None:
    print_conflicts(diff, dry_run=dry_run)
    if diff.two_way:
        for direction, directories, added, modified in (
            ("源 → 目标", diff.added_dirs, diff.added, diff.modified),
            ("目标 → 源", diff.reverse_added_dirs, diff.reverse_added, diff.reverse_modified),
        ):
            print(f"{direction}：{_change_counts(directories, added, modified)}")
            for directory in directories:
                print(f"  新增目录：{directory}/")
            for path in added:
                print(f"  新增：{path}")
            for path in modified:
                print(f"  修改：{path}")
        return
    if diff.added_dirs:
        print(f"新增目录（{len(diff.added_dirs)}）：")
        for directory in diff.added_dirs:
            print(f"  {directory}/")
    if diff.renamed:
        action = "将重命名" if dry_run else "已重命名"
        if not delete:
            action = "重命名匹配，本地复制并保留旧名"
        print(f"{action}（{len(diff.renamed)}）：")
        for old, new in diff.renamed:
            print(f"  {old} → {new}")
    extra_action = "保留"
    if delete:
        extra_action = "将删除" if dry_run else "已删除"
    for label, paths in (
        ("新增", diff.added),
        ("修改", diff.modified),
        (f"目标多余，{extra_action}", diff.extra),
    ):
        print(f"{label}（{len(paths)}）：")
        for path in paths:
            print(f"  {path}")


def print_sync_result(source: Path, target: Path, diff: DirectoryDiff, *, delete: bool, dry_run: bool) -> None:
    arrow = "↔" if diff.two_way else "→"
    if dry_run:
        print(f"仅预览：{source} {arrow} {target}")
        print_diff(diff, delete=delete, dry_run=True)
        return
    label = "双向实际写入" if diff.two_way else "源文件实际写入"
    rename = "已重命名" if delete else "重命名匹配，本地复制并保留旧名"
    summary = f"，{rename}（{len(diff.renamed)}）" if diff.renamed else ""
    print(f"同步完成：{source} {arrow} {target}{summary}，{label}：{diff.bytes_written} 字节，"
          f"断点续传跳过：{diff.bytes_resumed} 字节，目标本地复用：{diff.bytes_reused} 字节")
    print_conflicts(diff, dry_run=False)


def print_block_diff(diff: BlockDiff, block_size: int) -> None:
    total_bytes = sum(block.size for block in diff.changed)
    print(f"只读块对比：每块 {block_size} 字节，块号从 0 开始")
    print(f"待传块（{len(diff.changed)}），共 {total_bytes} 字节")
    for block in diff.changed:
        print(f"  #{block.index}  偏移 {block.offset}  长度 {block.size}")
    if diff.truncate_to is not None:
        print(f"目标文件需截短至 {diff.truncate_to} 字节")


def _os_error_message(error: OSError, fallback: Union[str, Path], *, address: Optional[str] = None) -> str:
    path = error.filename2 or error.filename or fallback
    if address and error.errno == errno.EADDRINUSE:
        return f"端口已被占用：{address}。请停止占用该端口的服务，或用 --port 指定其他端口。"
    if isinstance(error, PermissionError):
        if address and not error.filename:
            return f"权限不足，无法使用网络地址 {address}。请检查网络和端口访问权限。"
        return f"权限不足，无法访问 {path}。请检查文件和上级目录的读写权限。"
    if isinstance(error, FileNotFoundError):
        return f"路径不存在：{path}。请检查路径是否正确。"
    if isinstance(error, NotADirectoryError):
        return f"路径中包含非目录项：{path}。请检查各级目录。"
    if isinstance(error, IsADirectoryError):
        return f"需要文件，但提供的是目录：{path}。"
    return str(error)


def existing_directory(value: str) -> Path:
    directory = Path(value)
    try:
        metadata = directory.stat()
    except FileNotFoundError as error:
        raise argparse.ArgumentTypeError(f"目录不存在：{directory}。请检查路径或先创建该目录。") from error
    except OSError as error:
        raise argparse.ArgumentTypeError(_os_error_message(error, directory)) from error
    if not stat.S_ISDIR(metadata.st_mode):
        raise argparse.ArgumentTypeError(f"不是目录：{directory}。请指定已有目录。")
    return directory


def parse_rate_limit(value: str) -> int:
    units = {"B": 1, "KB": 1000, "MB": 1000**2, "GB": 1000**3,
             "KIB": 1024, "MIB": 1024**2, "GIB": 1024**3}
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)\s*(B|[KMG]I?B)?(?:/S)?", value.strip().upper())
    if match:
        rate = float(match[1]) * units[match[2] or "B"]
        if 1 <= rate < 2**63:
            return int(rate)
    raise argparse.ArgumentTypeError("速率须为正数，例如 1MB/s、512KiB/s 或每秒字节数")


CLI_DEFAULTS = {
    "host": "127.0.0.1", "port": DEFAULT_PORT, "workers": DEFAULT_WORKERS, "rate_limit": None,
    "interval": DEFAULT_INTERVAL, "debounce": DEFAULT_DEBOUNCE, "block_size": DEFAULT_BLOCK_SIZE,
    "two_way": False, "delete": False, "checksum": False, "conflict": "both", "dry_run": False, "summary": False,
    "log_file": None, "verbose": False, "exclude": (), "keep_versions": 0,
    "history_max_count": 0, "history_max_bytes": 0,
}


def _config_value(command: str, key: str, value: object, base: Path):
    if key == "exclude":
        if not isinstance(value, list) or not all(isinstance(pattern, str) for pattern in value):
            raise ValueError("exclude 必须是字符串数组")
        return value
    if key in ("source", "target", "directory", "log_file"):
        if not isinstance(value, str) or not value:
            raise ValueError(f"{key} 必须是非空路径")
        path = base / value
        return path if key == "log_file" or command == "block-diff" else existing_directory(str(path))
    if key == "rate_limit":
        if type(value) not in (str, int):
            raise ValueError("rate_limit 必须是正整数或速率字符串，例如 1MB/s")
        return parse_rate_limit(str(value))
    if key in ("interval", "debounce") and type(value) in (int, float):
        return float(value)
    expected = type(CLI_DEFAULTS[key])
    if type(value) is not expected:
        types = {bool: "布尔值 true 或 false（不加引号）", int: "整数", float: "数字", str: "字符串"}
        raise ValueError(f"{key} 必须是{types[expected]}")
    if key == "conflict" and value not in CONFLICT_POLICIES:
        raise ValueError("conflict 必须为 both、source 或 target")
    if key == "host" and not value.strip():
        raise ValueError("host 不能为空")
    return value


def _read_config(path: Path, command: str, fields: set, commands: set) -> dict:
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError("配置文件顶层必须是 JSON 对象")
    if commands.intersection(data):
        for name, section in data.items():
            if name not in commands or not isinstance(section, dict):
                raise ValueError(f"无效的子命令配置：{name}")
        data = data.get(command, {})
    options = {}
    for name, value in data.items():
        key = name.replace("-", "_")
        if key not in fields or key in options:
            raise ValueError(f"{command} 未知或重复的配置项：{name}")
        options[key] = value
    return options


class SyncArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, f"{self.prog}：{message}\n用 python3 {self.prog} --help 查看用法。\n")

    def parse_args(self, args=None, namespace=None):
        parsed = super().parse_args(args, namespace)
        fields = vars(parsed).keys() - {"command", "config"}
        if parsed.command == "restore":
            fields -= {"relative", "version", "list_versions"}
        path = getattr(parsed, "config", Path("sync.json"))
        if parsed.command in ("sync", "watch"):
            if parsed.two_way and parsed.delete is None:
                parsed.delete = False
            if parsed.delete and parsed.two_way is None:
                parsed.two_way = False
        try:
            options = {}
            if path is not None and (hasattr(parsed, "config") or path.exists()):
                options = _read_config(path, parsed.command, fields, set(self.commands.choices))
            for key, value in options.items():
                if getattr(parsed, key) is None:
                    setattr(parsed, key, _config_value(parsed.command, key, value, path.parent))
        except json.JSONDecodeError as error:
            self.error(f"配置文件 {path}：JSON 格式错误（第 {error.lineno} 行，第 {error.colno} 列）。请检查引号、逗号和括号。")
        except UnicodeDecodeError:
            self.error(f"配置文件 {path}：编码错误，请保存为 UTF-8。")
        except FileNotFoundError:
            self.error(f"配置文件不存在：{path}。请检查 --config 指定的路径。")
        except OSError as error:
            self.error(f"无法读取配置文件：{_os_error_message(error, path)}")
        except (ValueError, OverflowError, RecursionError, argparse.ArgumentTypeError) as error:
            self.error(f"配置文件 {path}：{error}")
        for key in sorted(fields):
            if getattr(parsed, key) is None:
                if key not in CLI_DEFAULTS:
                    self.error(f"缺少参数 {key.upper()}，请在命令行或配置文件中提供")
                setattr(parsed, key, CLI_DEFAULTS[key])
        if parsed.command in ("sync", "watch") and parsed.two_way and parsed.delete:
            self.error("--two-way 与 --delete 不能同时启用")
        if hasattr(parsed, "keep_versions"):
            try:
                _check_history_limits(parsed.keep_versions, parsed.history_max_count, parsed.history_max_bytes)
            except ValueError as error:
                self.error(str(error))
        return parsed


def build_parser() -> argparse.ArgumentParser:
    parser = SyncArgumentParser(
        description="增量文件同步工具。sync 和 watch 默认单向，加 --two-way 后可写入两边。\n目录或文件路径须在命令行或 JSON 配置中提供。",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例：\n"
            "  python3 %(prog)s scan ./source\n"
            "  python3 %(prog)s status ./source ./target\n"
            "  python3 %(prog)s diff ./source ./target --checksum --summary\n"
            "  python3 %(prog)s block-diff ./source/data.bin ./target/data.bin\n"
            "  python3 %(prog)s sync ./source ./target --dry-run --delete\n"
            "  python3 %(prog)s sync ./source ./target --two-way\n"
            "  python3 %(prog)s verify ./source ./target\n"
            "  python3 %(prog)s restore ./target docs/note.txt --list\n"
            "  python3 %(prog)s restore ./target docs/note.txt --version 1\n"
            "  python3 %(prog)s watch ./source ./target --interval 0.5 --debounce 2\n"
            "  python3 %(prog)s serve ./target --port 8765\n"
            "  python3 %(prog)s push ./source 127.0.0.1 --port 8765\n\n"
            "用 python3 %(prog)s 子命令 --help 查看参数。"
        ),
        allow_abbrev=False,
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}", help="显示工具版本号并退出")
    commands = parser.add_subparsers(dest="command", required=True, title="子命令")
    parser.commands = commands
    scan = commands.add_parser(
        "scan", help="递归列出普通文件和符号链接", allow_abbrev=False,
        description="列出相对路径、大小（字节）和修改时间（UTC）。符号链接另显示指向，不跟随。",
    )
    scan.add_argument("directory", nargs="?", type=existing_directory, metavar="DIR", help="要扫描的目录")

    restore = commands.add_parser(
        "restore", help="列出或恢复单个文件的历史版本", allow_abbrev=False,
        description="默认只列出历史版本。指定 --version ID 恢复选中的版本；若当前文件存在，先保存它。不会更新同步基线。",
    )
    restore.add_argument("directory", nargs="?", type=existing_directory, metavar="DIR", help="保存历史的同步根目录")
    restore.add_argument("relative", metavar="FILE", help="相对于根目录的文件路径，须在命令行指定")
    selection = restore.add_mutually_exclusive_group()
    selection.add_argument("--list", dest="list_versions", action="store_true", help="只列出版本（默认）")
    selection.add_argument("--version", metavar="ID", help="恢复列表中的序号（1 为最新）或完整 UTC 时间戳")

    server = commands.add_parser(
        "serve", help="接收 TCP 目录推送", allow_abbrev=False,
        description="接收 TCP 推送，覆盖同名普通文件，保留接收端多余文件。无认证和加密，仅适用于可信网络。",
    )
    server.add_argument("target", nargs="?", type=existing_directory, metavar="TARGET", help="已存在的接收目录")
    server.add_argument("--host", help=f"监听地址（默认 {CLI_DEFAULTS['host']}，仅本机）")
    server.add_argument("--port", type=int, help=f"监听端口 0–65535，0 自动分配（默认 {DEFAULT_PORT}）")
    push = commands.add_parser(
        "push", help="向 TCP 服务单向推送目录", allow_abbrev=False,
        description=f"向 serve 全量推送，覆盖同名普通文件，不删除远端多余文件。大于 {DEFAULT_BLOCK_SIZE // 1024} KiB 的文件可续传。仅用于可信网络。",
    )
    push.add_argument("source", nargs="?", type=existing_directory, metavar="SOURCE", help="要推送的源目录")
    push.add_argument("host", nargs="?", metavar="HOST", help=f"服务端地址（默认 {CLI_DEFAULTS['host']}）")
    push.add_argument("--port", type=int, help=f"服务端端口 1–65535（默认 {DEFAULT_PORT}）")
    push.add_argument(
        "--rate-limit", type=parse_rate_limit, metavar="RATE",
        help="所有连接共享的上传速率上限，如 1MB/s、512KiB/s 或每秒字节数（默认不限速）",
    )
    for command in (server, push):
        command.add_argument(
            "--workers", type=int, metavar="N",
            help=f"并发连接数上限（1–{MAX_WORKERS}，默认 {DEFAULT_WORKERS}，1 为串行）",
        )

    status = commands.add_parser(
        "status", help="查看两端文件数、待同步数、冲突数和上次同步时间", allow_abbrev=False,
        description="只读汇总两端文件数、待同步文件数、冲突数和上次同步时间（UTC）。待同步不含冲突、目录和单向保留的目标多余文件。",
    )
    diff = commands.add_parser(
        "diff", help="只读对比两个目录", allow_abbrev=False,
        description="只读列出新增目录、文件变更和冲突。单向识别重命名并列出目标多余文件，双向按方向列出变更。",
    )
    diff.add_argument("--summary", action=argparse.BooleanOptionalAction, help="只显示各类差异数量，不列路径明细")
    verify = commands.add_parser(
        "verify", help="逐文件重新计算 SHA-256，列出差异", allow_abbrev=False,
        description="只读校验目录结构、文件内容（重新计算 SHA-256）、文件权限和链接指向，不比较修改时间。一致返回 0，有差异返回 1。",
    )
    block_diff = commands.add_parser(
        "block-diff", help="按固定大小的块对比两个文件", allow_abbrev=False,
        description="只读对比两个普通文件。按相同偏移比较块的 SHA-256，列出待传块（从 0 编号），目标较长时提示截短长度。",
    )
    block_diff.add_argument("source", nargs="?", type=Path, metavar="SOURCE", help="源文件")
    block_diff.add_argument("target", nargs="?", type=Path, metavar="TARGET", help="目标文件")
    sync = commands.add_parser(
        "sync", help="创建缺少的目录和文件，按块更新已有文件", allow_abbrev=False,
        description="默认单向增量同步，支持断点续传，保留目标多余文件。非预览模式下，目标已被其他 sync 或 watch 实例锁定时立即退出（返回 1）。",
    )
    watch = commands.add_parser(
        "watch", help="轮询目录，有变化时自动同步", allow_abbrev=False,
        description="启动时先同步一次，之后轮询源目录，双向模式轮询两边。非预览模式在监听期间持有目标锁。按 Ctrl+C 退出。",
    )
    watch.add_argument(
        "--interval", type=float, metavar="SECONDS",
        help=f"轮询间隔，单位为秒，须大于 0，支持小数（默认 {DEFAULT_INTERVAL}）",
    )
    watch.add_argument(
        "--debounce", type=float, metavar="SECONDS",
        help=f"最后一次变化后等待的秒数，非负，0 关闭防抖（默认 {DEFAULT_DEBOUNCE}）",
    )
    for command in (block_diff, sync, watch):
        command.add_argument(
            "--block-size", type=int, metavar="BYTES",
            help=f"每块的字节数，须为正整数（默认 {DEFAULT_BLOCK_SIZE}）",
        )
    for command in (status, diff, verify, sync, watch):
        command.add_argument("source", nargs="?", type=existing_directory, metavar="SOURCE", help="已存在的源目录")
        command.add_argument("target", nargs="?", type=existing_directory, metavar="TARGET", help="已存在的目标目录")
    for command in (scan, status, diff, verify, sync, watch, push):
        command.add_argument("--exclude", action="append", metavar="PATTERN",
                             help="临时排除文件或目录，可重复指定，与 .syncignore 合并")
    for command in (status, diff, sync, watch):
        two_way_help = ("按双向同步规则只读对比，计入反向新增和修改" if command in (status, diff)
                        else "双向同步新增和修改，补回缺失文件，不传播删除；与 --delete 互斥")
        command.add_argument("--two-way", "--bidirectional", action=argparse.BooleanOptionalAction, help=two_way_help)
        if command in (sync, watch):
            command.add_argument("--delete", action=argparse.BooleanOptionalAction,
                                 help="优先重命名匹配文件，清理目标多余文件和链接，不删目录；无基线时默认改名保留")
        command.add_argument(
            "--checksum", action=argparse.BooleanOptionalAction,
            help="对比时重新计算 SHA-256，不复用基线摘要；仅修改时间不同不触发复制",
        )
    for command in (sync, watch, server):
        command.add_argument("--keep-versions", type=int, metavar="N",
                             help="普通文件内容被覆盖前保存历史，每个路径最多保留 N 份（默认 0，关闭）")
        command.add_argument("--history-max-count", type=int, metavar="N",
                             help="启用历史后，每个根目录的总份数上限，超限先删最旧版本（默认 0，不限）")
        command.add_argument("--history-max-bytes", type=int, metavar="BYTES",
                             help="启用历史时，每个根目录的历史总字节上限，至少留最新一份（默认 0，不限）")
    for command in (sync, watch):
        command.add_argument(
            "--conflict", choices=CONFLICT_POLICIES,
            help="同路径冲突：both 保留两份（默认），source 源优先，target 目标优先；双向删改冲突始终保留修改版",
        )
        command.add_argument("--dry-run", action=argparse.BooleanOptionalAction, help="只预览，不改动同步目录，不加锁；指定的日志仍会写入")
    for command in (parser, *commands.choices.values()):
        default = None if command is parser else argparse.SUPPRESS
        command.add_argument("--log-file", type=Path, default=default, metavar="FILE",
                             help="追加 JSON 行日志，须放在同步目录外；5 MiB 轮转，保留 3 份备份（默认关闭）")
        command.add_argument("--verbose", action=argparse.BooleanOptionalAction, default=default,
                             help="将操作日志输出到标准错误，关闭单行进度显示")
        config = command.add_mutually_exclusive_group()
        config.add_argument("--config", type=Path, default=argparse.SUPPRESS, metavar="FILE",
                            help="读取指定 JSON 配置文件（默认当前目录的 sync.json）")
        config.add_argument("--no-config", dest="config", action="store_const", const=None,
                            default=argparse.SUPPRESS, help="不读取配置文件")
    return parser


def run_command(args: argparse.Namespace, log: SyncLog) -> None:
    if args.command in ("sync", "watch", "serve"):
        history_options = dict(keep_versions=args.keep_versions, history_max_count=args.history_max_count,
                               history_max_bytes=args.history_max_bytes)
    if args.command == "scan":
        print_scan(args.directory, exclude=args.exclude)
    elif args.command == "restore":
        restore_file(args.directory, args.relative, args.version)
    elif args.command == "serve":
        serve(args.target, args.host, args.port, workers=args.workers, log=log, **history_options)
    elif args.command == "push":
        with terminal_progress(verbose=log.verbose) as meter:
            count, total = push_directory(
                args.source, args.host, args.port, workers=args.workers, rate_limit=args.rate_limit,
                exclude=args.exclude, meter=meter, log=log,
            )
        print(f"推送完成：{count} 个文件，本次发送 {total} 字节 → {args.host}:{args.port}")
    elif args.command in ("status", "diff"):
        diff = compare_directories(args.source, args.target, checksum=args.checksum, two_way=args.two_way,
                                   exclude=args.exclude)
        if args.command == "status":
            print_status(diff, state_path(args.source, args.target))
            return
        if args.summary:
            print_diff_summary(diff)
            return
        arrow = "↔" if args.two_way else "→"
        print(f"仅对比：{args.source} {arrow} {args.target}")
        print_diff(diff, delete=False, dry_run=True)
    elif args.command == "verify":
        result = verify_directories(args.source, args.target, exclude=args.exclude)
        for path, reason in result.differences.items():
            print(f"{reason}：{path}")
            log.event("verify", path, "mismatch", reason=reason)
        if result.differences:
            raise ValueError(f"校验发现 {len(result.differences)} 处不一致")
        print(f"校验通过：两边一致，已比对 {result.checked} 个文件或链接的 SHA-256。")
    elif args.command == "block-diff":
        block_diff = compare_blocks(args.source, args.target, args.block_size)
        print_block_diff(block_diff, args.block_size)
    elif args.command == "watch":
        watch_directories(
            args.source, args.target, interval=args.interval, debounce=args.debounce,
            checksum=args.checksum, delete=args.delete, dry_run=args.dry_run, block_size=args.block_size,
            conflict=args.conflict, two_way=args.two_way, exclude=args.exclude, log=log, **history_options,
        )
    else:
        with terminal_progress(verbose=log.verbose) as meter:
            diff = sync_directories(
                args.source, args.target, checksum=args.checksum, delete=args.delete, dry_run=args.dry_run,
                block_size=args.block_size, conflict=args.conflict, two_way=args.two_way,
                exclude=args.exclude, meter=meter, log=log, **history_options,
            )
        print_sync_result(args.source, args.target, diff, delete=args.delete, dry_run=args.dry_run)


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    paths = [getattr(args, key) for key in ("source", "target", "directory") if hasattr(args, key)]
    details = {}
    if len(paths) == 2:
        details["target"] = paths[1]
    if hasattr(args, "host"):
        details["address"] = f"{args.host}:{args.port}"
    try:
        path = args.log_file
        if path is not None:
            path = path.resolve()
            backups = {path.with_name(f"{path.name}.{index}") for index in range(1, LOG_BACKUPS + 1)}
            if any(path.is_relative_to(root) or root in backups for root in map(Path.resolve, paths)):
                raise ValueError("--log-file 必须位于同步目录之外，且不能覆盖输入文件")
        with closing(SyncLog(path, args.verbose)) as log:
            log.event(args.command, paths[0], "started", **details)
            result = "dry-run" if getattr(args, "dry_run", False) else "success"
            writing = args.command in ("sync", "watch") and not args.dry_run
            lock = _sync_process_lock(args.source, args.target) if writing else nullcontext()
            with log.operation(args.command, paths[0], result, **details), lock:
                run_command(args, log)
    except (OSError, ValueError) as error:
        message = str(error)
        if isinstance(error, OSError):
            message = _os_error_message(error, "、".join(map(str, paths)), address=details.get("address"))
        parser.exit(1, f"操作失败：{message}\n")


if __name__ == "__main__":
    main()

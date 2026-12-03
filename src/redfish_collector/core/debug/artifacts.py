"""Opt-in, bounded, target-isolated debug artifacts (`contracts/deployment-profile-contract.md`
`Tuning.Debug.*`, FR-041). Disabled by default; writes are atomic and
no-follow, under a target/config-hashed directory beneath `RootDirectory`.
"""

from __future__ import annotations

import errno
import json
import os
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from ..security.containment import ContainmentError, debug_artifact_dirname


class DebugArtifactError(Exception):
    pass


_TARGET_OPEN_STAGE = "target_directory"


def describe_write_failure(exc: BaseException, canonical_server_address: str, config: str) -> tuple[str, str]:
    """Returns `(errno_name, stage)` for a failed `DebugArtifactStore.write`
    so the warning can say WHICH directory is unwritable without logging the
    raw path. A failure opening an existing hashed target dir is tagged at
    its source (`_open_or_create_subdir`) as `target_directory`. Otherwise
    `stage` is derived from `exc.filename`, the dirent the failing `*at()`
    call was given: the hashed target dir name means `RootDirectory` itself
    rejected the mkdir; a `.tmp-` name means the existing target dir is
    unwritable (e.g. left by another UID); anything else is a component of
    the `RootDirectory` path. `("-", "-")` for non-`OSError` failures."""
    if not isinstance(exc, OSError) or exc.errno is None:
        return "-", "-"
    errno_name = errno.errorcode.get(exc.errno, str(exc.errno))
    name = exc.filename
    if getattr(exc, "debug_artifact_stage", None) == _TARGET_OPEN_STAGE:
        stage = _TARGET_OPEN_STAGE
    elif name == debug_artifact_dirname(canonical_server_address, config):
        stage = "root_directory"
    elif isinstance(name, str) and name.startswith(".tmp-"):
        stage = "target_directory"
    elif name is not None:
        stage = "root_directory_path"
    else:
        stage = "-"
    return errno_name, stage


@dataclass
class DebugArtifactStore:
    root_directory: str
    write_raw_data: bool = False
    write_normalized_data: bool = False
    max_file_bytes: int = 5242880
    max_files_per_target: int = 4
    max_total_bytes: int = 104857600
    retention_seconds: int = 3600
    _total_bytes: int = field(default=0, init=False)
    _files: dict[str, tuple[float, int]] = field(default_factory=dict, init=False)  # path -> (mtime, size)

    def enabled(self) -> bool:
        return self.write_raw_data or self.write_normalized_data

    def _target_dir(self, canonical_server_address: str, config: str) -> Path:
        root = Path(self.root_directory)
        if not root.is_absolute():
            raise ContainmentError(f"Debug.RootDirectory must be absolute: {self.root_directory!r}")
        return root / debug_artifact_dirname(canonical_server_address, config)

    def write(self, canonical_server_address: str, config: str, filename: str, data: Any, *, now: Optional[float] = None) -> Optional[Path]:
        """Atomically writes `data` (JSON-serialized) under this target's
        isolated, hashed directory. Returns the path written, or `None` if
        disabled. Enforces per-file/per-target/process-wide bounds and
        purges entries older than `retention_seconds` first.

        Round-of-repair: root containment and no-follow semantics are now
        enforced AT THE ACTUAL FILE OPERATIONS, not by a separate
        `Path.resolve()` check performed before the real open/rename — that
        older check-then-use shape left a TOCTOU window: anything replacing
        a directory component (or the target/filename itself) with a
        symlink between the check and the later `mkstemp`/`os.replace` call
        could redirect the write outside `root_directory` undetected. Every
        path component here — including `RootDirectory` itself and every
        one of its parent components, via `_open_root_dir_fd` — is opened
        relative to its own already-open parent directory FD with
        `O_NOFOLLOW` (`openat`/`mkdirat` semantics) — a symlink swapped in
        at any point (before this call starts, or during it) fails closed
        (`OSError`) instead of being silently followed."""
        if not self.enabled():
            return None
        if not filename or "/" in filename or filename in (".", ".."):
            raise ContainmentError(f"invalid debug artifact filename: {filename!r}")

        current_time = time.time() if now is None else now
        self._purge_expired(current_time)

        root = Path(self.root_directory)
        if not root.is_absolute():
            raise ContainmentError(f"Debug.RootDirectory must be absolute: {self.root_directory!r}")
        dirname = debug_artifact_dirname(canonical_server_address, config)
        target_dir = root / dirname
        final_path = target_dir / filename

        encoded = json.dumps(data, separators=(",", ":")).encode("utf-8")
        if len(encoded) > self.max_file_bytes:
            raise DebugArtifactError(f"artifact for {filename!r} exceeds MaxFileBytes ({len(encoded)} > {self.max_file_bytes})")

        if len(encoded) > self.max_total_bytes:
            raise DebugArtifactError("artifact exceeds MaxTotalBytes")

        existing_files_for_target = [k for k in self._files if k.startswith(str(target_dir) + os.sep)]
        if final_path not in [Path(p) for p in existing_files_for_target] and len(existing_files_for_target) >= self.max_files_per_target:
            self._evict_oldest_for_target(target_dir)

        key = str(final_path)
        # An overwrite replaces existing bytes rather than adding another file.
        # Re-read the credit after each eviction: the old destination may itself
        # have been evicted, in which case its bytes are already subtracted.
        while (self._total_bytes - self._files.get(key, (0, 0))[1] + len(encoded)
               > self.max_total_bytes and self._files):
            self._evict_oldest_global()

        root_fd = self._open_root_dir_fd(root)
        try:
            target_fd = self._open_or_create_subdir(root_fd, dirname)
            try:
                tmp_name = f".tmp-{uuid.uuid4().hex}"
                fd = os.open(
                    tmp_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=target_fd,
                )
                try:
                    with os.fdopen(fd, "wb") as handle:
                        handle.write(encoded)
                    # Atomic rename, no partial file ever visible — both
                    # ends resolved relative to the SAME already-open
                    # directory FD, never re-walked from a path string.
                    os.replace(tmp_name, filename, src_dir_fd=target_fd, dst_dir_fd=target_fd)
                except BaseException:
                    try:
                        os.unlink(tmp_name, dir_fd=target_fd)
                    except OSError:
                        pass
                    raise
            finally:
                os.close(target_fd)
        finally:
            os.close(root_fd)

        old_size = self._files.get(key, (0, 0))[1]
        self._total_bytes += len(encoded) - old_size
        self._files[key] = (current_time, len(encoded))
        return final_path

    @staticmethod
    def _open_root_dir_fd(root: Path) -> int:
        """Opens/creates `root` (an absolute path) as a directory FD by
        walking it component-by-component from the filesystem root, each
        step an `openat`/`mkdirat` with `O_NOFOLLOW` relative to the
        previous already-open directory FD. A single pathname
        `Path.mkdir(parents=True)`/`os.open(str(root))` instead resolves
        the WHOLE path in one kernel call, following any symlink along the
        way — including one planted as `RootDirectory` itself, or as any
        of its parent components, before this call ever runs. Walking
        component-by-component with `O_NOFOLLOW` at each step means a
        symlink anywhere on the path fails this closed (`OSError`) instead
        of silently redirecting where debug artifacts land."""
        fd = os.open(os.sep, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            for part in root.parts[1:]:
                try:
                    os.mkdir(part, dir_fd=fd)
                except FileExistsError:
                    pass
                next_fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = next_fd
            return fd
        except BaseException:
            os.close(fd)
            raise

    @staticmethod
    def _open_or_create_subdir(parent_fd: int, name: str) -> int:
        """Creates (if needed) and opens `name` directly under the
        directory `parent_fd` refers to — `O_NOFOLLOW` means a symlink
        planted at that name (before or after `mkdir`, which itself
        detects an existing dirent of any kind via `FileExistsError`)
        is never traversed; the open fails closed instead."""
        try:
            os.mkdir(name, dir_fd=parent_fd)
        except FileExistsError:
            pass
        try:
            return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
        except OSError as exc:
            # The mkdir above succeeded or found an existing dirent, so the
            # parent accepted it — `name` itself is the obstruction (regular
            # file or symlink -> ENOTDIR/ELOOP, another UID's 0700 dir ->
            # EACCES). Same `filename` as a mkdir refused by the parent, so
            # `describe_write_failure` cannot tell them apart without this.
            exc.debug_artifact_stage = _TARGET_OPEN_STAGE
            raise

    def _evict_oldest_for_target(self, target_dir: Path) -> None:
        candidates = [k for k in self._files if k.startswith(str(target_dir) + os.sep)]
        if not candidates:
            return
        oldest = min(candidates, key=lambda k: self._files[k][0])
        self._remove(oldest)

    def _evict_oldest_global(self) -> None:
        if not self._files:
            return
        oldest = min(self._files, key=lambda k: self._files[k][0])
        self._remove(oldest)

    def _remove(self, path_str: str) -> None:
        _mtime, size = self._files.pop(path_str, (0, 0))
        self._total_bytes -= size
        # Same no-follow-at-the-actual-operation posture as `write()`: open
        # the parent directory with `O_NOFOLLOW` and unlink relative to
        # that FD, rather than `os.unlink(path_str)` re-walking the path
        # string (which a symlink swapped in after eviction was decided
        # could redirect).
        path = Path(path_str)
        try:
            parent_fd = os.open(str(path.parent), os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        except OSError:
            return
        try:
            os.unlink(path.name, dir_fd=parent_fd)
        except OSError:
            pass
        finally:
            os.close(parent_fd)

    def _purge_expired(self, now: float) -> None:
        expired = [k for k, (mtime, _size) in self._files.items() if (now - mtime) > self.retention_seconds]
        for k in expired:
            self._remove(k)

"""T052: debug-artifact atomic-write, isolation, containment, eviction,
redaction tests (SC-018).
"""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path

import pytest

from redfish_collector.core.debug.artifacts import DebugArtifactError, DebugArtifactStore, describe_write_failure
from redfish_collector.core.security.containment import ContainmentError, debug_artifact_dirname


def _store(tmp_path: Path, **overrides) -> DebugArtifactStore:
    defaults = dict(root_directory=str(tmp_path), write_raw_data=True, write_normalized_data=True)
    defaults.update(overrides)
    return DebugArtifactStore(**defaults)


class TestDisabledByDefault:
    def test_disabled_store_writes_nothing(self, tmp_path: Path) -> None:
        store = DebugArtifactStore(root_directory=str(tmp_path))
        result = store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})
        assert result is None
        assert list(tmp_path.iterdir()) == []


class TestAtomicWrite:
    def test_write_produces_readable_file_no_partial_state(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        path = store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})
        assert path is not None
        assert json.loads(path.read_text()) == {"a": 1}
        # No leftover temp files.
        assert not any(p.name.startswith(".tmp-") for p in path.parent.iterdir())


class TestTargetConfigIsolation:
    def test_different_targets_get_different_directories(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        path_a = store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})
        path_b = store.write("192.0.2.20", "sample", "RawFastData.json", {"a": 2})
        assert path_a.parent != path_b.parent

    def test_different_configs_same_address_get_different_directories(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        path_a = store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})
        path_b = store.write("192.0.2.10", "other", "RawFastData.json", {"a": 2})
        assert path_a.parent != path_b.parent

    def test_directory_name_is_not_raw_address_or_config(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        path = store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})
        assert "192.0.2.10" not in path.parent.name
        assert "sample" not in path.parent.name


class TestRootContainment:
    def test_relative_root_rejected(self, tmp_path: Path) -> None:
        store = _store(tmp_path, root_directory="relative/path")
        with pytest.raises(ContainmentError):
            store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})


class TestPerFileBound:
    def test_oversized_artifact_rejected(self, tmp_path: Path) -> None:
        store = _store(tmp_path, max_file_bytes=10)
        with pytest.raises(DebugArtifactError):
            store.write("192.0.2.10", "sample", "RawFastData.json", {"a": "x" * 1000})


class TestPerTargetFileCountEviction:
    def test_oldest_file_evicted_when_max_files_per_target_exceeded(self, tmp_path: Path) -> None:
        store = _store(tmp_path, max_files_per_target=2)
        store.write("192.0.2.10", "sample", "f1.json", {"n": 1}, now=1000)
        store.write("192.0.2.10", "sample", "f2.json", {"n": 2}, now=1001)
        store.write("192.0.2.10", "sample", "f3.json", {"n": 3}, now=1002)
        remaining = {p.name for p in store._target_dir("192.0.2.10", "sample").iterdir()}
        assert "f1.json" not in remaining
        assert "f3.json" in remaining


class TestTotalByteBound:
    @pytest.mark.parametrize("replacement_length", [10, 20, 30, 50])
    @pytest.mark.parametrize("destination_oldest", [False, True])
    def test_overwrite_budget_counts_only_replacement_growth(
        self, tmp_path: Path, replacement_length: int, destination_oldest: bool,
    ) -> None:
        store = _store(tmp_path, max_total_bytes=70, max_file_bytes=70)
        other = store.write("192.0.2.10", "sample", "NormalizedData.json", {"a": "x" * 20}, now=1000)
        raw = store.write("192.0.2.20", "sample", "RawFastData.json", {"a": "x" * 20},
                          now=999 if destination_oldest else 1001)
        replacement = {"a": "y" * replacement_length}
        store.write("192.0.2.20", "sample", "RawFastData.json", replacement, now=1002)
        assert json.loads(raw.read_text()) == replacement
        assert other.exists() == (replacement_length <= 30)
        assert store._total_bytes == sum(p.stat().st_size for p in tmp_path.glob("*/*.json"))
        assert store._total_bytes <= 70

    def test_oldest_evicted_globally_when_max_total_bytes_exceeded(self, tmp_path: Path) -> None:
        store = _store(tmp_path, max_total_bytes=50, max_file_bytes=100, max_files_per_target=100)
        store.write("192.0.2.10", "sample", "f1.json", {"a": "x" * 20}, now=1000)
        store.write("192.0.2.20", "sample", "f2.json", {"a": "x" * 20}, now=1001)
        assert store._total_bytes <= 50


class TestRetentionEviction:
    def test_expired_artifacts_purged_on_next_write(self, tmp_path: Path) -> None:
        store = _store(tmp_path, retention_seconds=100)
        store.write("192.0.2.10", "sample", "f1.json", {"n": 1}, now=1000)
        store.write("192.0.2.20", "sample", "f2.json", {"n": 2}, now=1000 + 200)
        target_dir_1 = store._target_dir("192.0.2.10", "sample")
        assert not (target_dir_1 / "f1.json").exists()


class TestConcurrentWritesDoNotCorrupt:
    def test_sequential_writes_to_same_file_stay_consistent(self, tmp_path: Path) -> None:
        store = _store(tmp_path)
        for i in range(5):
            store.write("192.0.2.10", "sample", "RawFastData.json", {"n": i})
        path = store._target_dir("192.0.2.10", "sample") / "RawFastData.json"
        assert json.loads(path.read_text()) == {"n": 4}


class TestSymlinkRaceResistantWrite:
    """Round-of-repair regression: the old `write()` resolved the target
    path with `Path.resolve()`, checked it against `root_directory`, and
    only THEN performed the real `mkstemp`/`os.replace` against a path
    STRING re-walked from scratch — a classic TOCTOU (check different from
    use). Anything that could replace a directory component with a symlink
    between the check and the real filesystem operation could redirect the
    write outside `root_directory` undetected. These tests plant the
    symlink BEFORE calling `write()` (the strongest deterministic
    simulation of "the check already passed, then a swap happened") and
    prove the write fails closed instead of following it — `os.open(...,
    dir_fd=..., O_NOFOLLOW)` used for every real path component makes this
    true regardless of timing, not just when the symlink predates the
    call. This now also covers `RootDirectory` and its parent components,
    walked via `_open_root_dir_fd` — not just the path components built
    from request-derived values underneath it."""

    def test_hashed_target_subdir_is_a_symlink_write_fails_closed_not_through_it(
        self, tmp_path: Path
    ) -> None:
        from redfish_collector.core.security.containment import debug_artifact_dirname

        outside = tmp_path.parent / "outside-escape-target"
        outside.mkdir()
        root = tmp_path / "root"
        root.mkdir()
        dirname = debug_artifact_dirname("192.0.2.10", "sample")
        (root / dirname).symlink_to(outside, target_is_directory=True)

        store = _store(root)
        with pytest.raises(OSError):
            store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})

        # The escape target must never receive the write.
        assert list(outside.iterdir()) == []

    def test_root_directory_itself_a_symlink_fails_closed_not_followed(
        self, tmp_path: Path
    ) -> None:
        """Round-of-repair: `RootDirectory` was previously opened with a
        single pathname `Path.mkdir(parents=True)` / `os.open(str(root))`,
        which resolves the WHOLE path in one kernel call and follows any
        symlink along the way — including `RootDirectory` itself and every
        parent component, not just the request-derived path components
        underneath it. `_open_root_dir_fd` now walks the absolute root
        component-by-component from `/`, each step an `openat`/`mkdirat`
        with `O_NOFOLLOW` relative to the previous already-open directory
        FD, so a symlink anywhere on that path — including the root
        itself — fails closed instead of being silently followed. An
        operator who genuinely wants a mounted volume must point
        `RootDirectory` at that volume's real, pre-created path, not a
        symlink to it."""
        outside = tmp_path / "outside-escape-target"
        outside.mkdir()
        root_link = tmp_path / "root-is-a-symlink"
        root_link.symlink_to(outside, target_is_directory=True)

        store = _store(root_link)
        with pytest.raises(OSError):
            store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})

        # The symlink target must never receive the write.
        assert list(outside.iterdir()) == []

    def test_pre_existing_symlink_at_final_filename_replaced_not_followed(self, tmp_path: Path) -> None:
        """A pre-existing symlink at the artifact's own filename (planted
        before the target directory existed via a prior write, or by
        anything else with write access to the target dir) must be REPLACED
        by the atomic rename, never followed/written-through — `renameat`
        replaces the directory entry itself regardless of what it was."""
        outside = tmp_path.parent / "outside-escape-target-2"
        outside.mkdir()
        evil_file = outside / "leaked.json"

        store = _store(tmp_path)
        target_dir = store._target_dir("192.0.2.10", "sample")
        target_dir.mkdir(parents=True)
        (target_dir / "RawFastData.json").symlink_to(evil_file)

        path = store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})
        assert path is not None
        assert not path.is_symlink()
        assert json.loads(path.read_text()) == {"a": 1}
        assert not evil_file.exists()  # never written through the old symlink

    def test_parent_component_of_root_is_a_symlink_fails_closed_not_through_it(
        self, tmp_path: Path
    ) -> None:
        """A symlink swapped in for a PARENT directory of `RootDirectory`
        (not the root itself) must also fail closed — `_open_root_dir_fd`
        walks every component of the absolute path, not just the final
        one."""
        outside = tmp_path / "outside-escape-target-3"
        outside.mkdir()
        parent_link = tmp_path / "parent-is-a-symlink"
        parent_link.symlink_to(outside, target_is_directory=True)

        store = _store(parent_link / "debug-root")
        with pytest.raises(OSError):
            store.write("192.0.2.10", "sample", "RawFastData.json", {"a": 1})

        assert list(outside.iterdir()) == []


class TestNoSecretsWritten:
    def test_caller_controls_content_store_does_not_inject_secrets(self, tmp_path: Path) -> None:
        """The store itself never adds any field — it's a pure JSON
        serializer. Callers (lane jobs) are responsible for passing already-
        redacted data; this test documents that the store performs no
        implicit secret injection (e.g. no automatic credential/env dump)."""
        store = _store(tmp_path)
        path = store.write("192.0.2.10", "sample", "RawFastData.json", {"safe": "value"})
        content = path.read_text()
        assert "safe" in content
        assert "password" not in content.lower()
        assert "token" not in content.lower()


class TestWriteFailureDiagnostics:
    """An unwritable `RootDirectory` (e.g. a root-owned volume mount for
    the non-root UID 10001) surfaces only as a bare `PermissionError`; the
    classifier names WHICH directory needs fixing without logging raw paths."""

    def test_unwritable_root_directory(self) -> None:
        dirname = debug_artifact_dirname("192.0.2.10", "sample")
        exc = PermissionError(errno.EACCES, "Permission denied", dirname)
        assert describe_write_failure(exc, "192.0.2.10", "sample") == ("EACCES", "root_directory")

    def test_unwritable_target_directory(self) -> None:
        exc = PermissionError(errno.EACCES, "Permission denied", ".tmp-0123abcd")
        assert describe_write_failure(exc, "192.0.2.10", "sample") == ("EACCES", "target_directory")

    def test_root_directory_component_cannot_be_created(self) -> None:
        exc = OSError(errno.EROFS, "Read-only file system", "redfish-data")
        assert describe_write_failure(exc, "192.0.2.10", "sample") == ("EROFS", "root_directory_path")

    def test_non_os_error_has_no_errno_or_stage(self) -> None:
        exc = DebugArtifactError("artifact exceeds MaxFileBytes")
        assert describe_write_failure(exc, "192.0.2.10", "sample") == ("-", "-")

    def test_real_unwritable_root_is_classified(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        real_mkdir = os.mkdir
        dirname = debug_artifact_dirname("192.0.2.10", "sample")

        def deny_target_mkdir(name, *args, **kwargs):
            if name == dirname:
                raise PermissionError(errno.EACCES, "Permission denied", name)
            return real_mkdir(name, *args, **kwargs)

        monkeypatch.setattr(os, "mkdir", deny_target_mkdir)
        store = _store(tmp_path)
        with pytest.raises(PermissionError) as excinfo:
            store.write("192.0.2.10", "sample", "NormalizedData.json", {"a": 1})
        assert describe_write_failure(excinfo.value, "192.0.2.10", "sample") == ("EACCES", "root_directory")

    def test_regular_file_at_hashed_target_path_is_target_directory(self, tmp_path: Path) -> None:
        """Same failing filename as an unwritable root (the hashed dir
        name), but RootDirectory is fine — the dirent itself is the
        obstruction, so the stage must point at the target directory."""
        dirname = debug_artifact_dirname("192.0.2.10", "sample")
        (tmp_path / dirname).write_text("not a directory")
        store = _store(tmp_path)
        with pytest.raises(NotADirectoryError) as excinfo:
            store.write("192.0.2.10", "sample", "NormalizedData.json", {"a": 1})
        assert excinfo.value.filename == dirname
        assert describe_write_failure(excinfo.value, "192.0.2.10", "sample") == ("ENOTDIR", "target_directory")

    def test_symlink_at_hashed_target_path_is_target_directory(self, tmp_path: Path) -> None:
        dirname = debug_artifact_dirname("192.0.2.10", "sample")
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        root = tmp_path / "root"
        root.mkdir()
        (root / dirname).symlink_to(elsewhere, target_is_directory=True)
        store = _store(root)
        with pytest.raises(OSError) as excinfo:
            store.write("192.0.2.10", "sample", "NormalizedData.json", {"a": 1})
        errno_name, stage = describe_write_failure(excinfo.value, "192.0.2.10", "sample")
        # Linux reports O_NOFOLLOW|O_DIRECTORY on a symlink as ENOTDIR; other
        # kernels may use ELOOP. The stage is what matters.
        assert errno_name in ("ENOTDIR", "ELOOP")
        assert stage == "target_directory"

    def test_unopenable_existing_target_directory_is_target_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """EACCES on opening an existing hashed dir (e.g. 0700, left by
        another UID) carries the same errno AND filename as an unwritable
        root's mkdir — only where it was raised tells them apart."""
        dirname = debug_artifact_dirname("192.0.2.10", "sample")
        (tmp_path / dirname).mkdir()
        real_open = os.open

        def deny_target_open(name, *args, **kwargs):
            if name == dirname:
                raise PermissionError(errno.EACCES, "Permission denied", name)
            return real_open(name, *args, **kwargs)

        monkeypatch.setattr(os, "open", deny_target_open)
        store = _store(tmp_path)
        with pytest.raises(PermissionError) as excinfo:
            store.write("192.0.2.10", "sample", "NormalizedData.json", {"a": 1})
        assert describe_write_failure(excinfo.value, "192.0.2.10", "sample") == ("EACCES", "target_directory")

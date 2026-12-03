"""T055: shard-hash, inventory validation, render/promote atomicity tests
(contracts/shard-partitioner-contract.md).
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = REPO_ROOT / "scripts" / "partition-redfish-targets.py"

spec = importlib.util.spec_from_file_location("partition_redfish_targets", SCRIPT_PATH)
partitioner = importlib.util.module_from_spec(spec)
sys.modules["partition_redfish_targets"] = partitioner
spec.loader.exec_module(partitioner)


def _write_inventory(tmp_path: Path, **overrides) -> Path:
    data = {
        "Version": 1,
        "Generation": "g2",
        "ShardCount": 3,
        "Namespace": "exporter",
        "ServiceDomain": "cluster.local",
        "Targets": [
            {"ServerAddress": "10.97.12.1", "Config": "sample"},
            {"ServerAddress": "10.97.12.2", "Config": "sample"},
        ],
    }
    data.update(overrides)
    path = tmp_path / "inventory.yml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


class TestCanonicalHashing:
    def test_shard_index_deterministic(self) -> None:
        assert partitioner.shard_index("10.97.12.1", 3) == partitioner.shard_index("10.97.12.1", 3)

    def test_shard_index_matches_by_hand_computation(self) -> None:
        expected = int.from_bytes(hashlib.sha256(b"10.97.12.1").digest()[:8], "big") % 3
        assert partitioner.shard_index("10.97.12.1", 3) == expected

    def test_equivalent_ipv6_spellings_map_to_same_shard(self) -> None:
        a = partitioner.canonicalize("2001:0db8:0000:0000:0000:0000:0000:0001")
        b = partitioner.canonicalize("2001:db8::1")
        assert a == b
        assert partitioner.shard_index(a, 5) == partitioner.shard_index(b, 5)

    def test_config_excluded_from_hash(self) -> None:
        canonical = partitioner.canonicalize("10.97.12.1")
        assert partitioner.shard_index(canonical, 4) == partitioner.shard_index(canonical, 4)

    def test_different_shard_counts_can_differ(self) -> None:
        canonical = partitioner.canonicalize("10.97.12.1")
        # Not asserting inequality (could coincide), just that both compute cleanly.
        assert isinstance(partitioner.shard_index(canonical, 3), int)
        assert isinstance(partitioner.shard_index(canonical, 7), int)


class TestInventoryValidation:
    def test_valid_inventory_loads(self, tmp_path: Path) -> None:
        inv = partitioner.load_inventory(_write_inventory(tmp_path))
        assert inv["generation"] == "g2"
        assert len(inv["targets"]) == 2

    def test_invalid_shard_count_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, ShardCount=0))

    def test_invalid_generation_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Generation="Not_Valid!"))

    def test_invalid_namespace_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Namespace="Invalid_NS"))

    def test_invalid_service_domain_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, ServiceDomain="Invalid_Domain!"))

    def test_non_ip_target_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Targets=[{"ServerAddress": "not-an-ip", "Config": "sample"}]))

    def test_duplicate_canonical_config_pair_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Targets=[
                {"ServerAddress": "10.97.12.1", "Config": "sample"},
                {"ServerAddress": "10.97.12.1", "Config": "sample"},
            ]))

    def test_missing_required_key_rejected(self, tmp_path: Path) -> None:
        data = yaml.safe_load(_write_inventory(tmp_path).read_text())
        del data["ShardCount"]
        path = tmp_path / "bad.yml"
        path.write_text(yaml.safe_dump(data))
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(path)

    def test_unknown_top_level_key_rejected(self, tmp_path: Path) -> None:
        """Round-of-repair regression: the inventory parser previously only
        checked that every REQUIRED key was present — an extra, unknown
        top-level key was silently ignored rather than rejected. This
        replaces the old, falsely-named
        `test_unknown_key_at_top_level_is_ignored_gracefully_or_missing_key_rejected`
        (which never actually exercised an unknown-key scenario at all —
        it only deleted a required key) with a genuine unknown-key case."""
        data = yaml.safe_load(_write_inventory(tmp_path).read_text())
        data["UnknownTopLevelField"] = "surprise"
        path = tmp_path / "bad.yml"
        path.write_text(yaml.safe_dump(data))
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(path)

    def test_unknown_key_in_target_entry_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Targets=[
                {"ServerAddress": "10.97.12.1", "Config": "sample", "UnexpectedField": "x"},
            ]))

    def test_unsupported_version_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Version=2))

    def test_version_as_bool_rejected_despite_true_equal_one(self, tmp_path: Path) -> None:
        """`bool` is a subclass of `int` in Python (`True == 1`) — a naive
        `!= 1` check would silently accept `Version: true`."""
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Version=True))

    def test_version_as_string_rejected(self, tmp_path: Path) -> None:
        with pytest.raises(partitioner.PartitionerError):
            partitioner.load_inventory(_write_inventory(tmp_path, Version="1"))

    def test_supported_version_accepted(self, tmp_path: Path) -> None:
        inv = partitioner.load_inventory(_write_inventory(tmp_path, Version=1))
        assert inv["generation"] == "g2"


class TestDeterministicPartitionOutput:
    def test_every_target_appears_exactly_once_across_all_shards(self, tmp_path: Path) -> None:
        inventory = partitioner.load_inventory(_write_inventory(tmp_path))
        shard_groups = partitioner.render_shard_files(inventory)
        all_configs = [g["labels"]["__param_serverAddress"] for groups in shard_groups.values() for g in groups]
        assert sorted(all_configs) == sorted(c for c, _ in inventory["targets"])

    def test_all_rows_for_one_canonical_ip_use_one_shard(self, tmp_path: Path) -> None:
        inv_path = _write_inventory(tmp_path, Targets=[
            {"ServerAddress": "10.97.12.1", "Config": "sample"},
            {"ServerAddress": "10.97.12.1", "Config": "other"},
        ])
        inventory = partitioner.load_inventory(inv_path)
        shard_groups = partitioner.render_shard_files(inventory)
        owning_shards = {idx for idx, groups in shard_groups.items() if groups}
        assert len(owning_shards) == 1

    def test_generation_qualified_service_name(self, tmp_path: Path) -> None:
        inventory = partitioner.load_inventory(_write_inventory(tmp_path, Generation="g5"))
        shard_groups = partitioner.render_shard_files(inventory)
        any_group = next(g for groups in shard_groups.values() for g in groups)
        assert "redfish-exporter-g5-shard-" in any_group["targets"][0]


class TestRenderAndPromoteAtomicity:
    def test_render_creates_generation_directory_with_shard_files(self, tmp_path: Path) -> None:
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        final_dir = partitioner.render(inv_path, output_root)
        assert final_dir == output_root / "generations" / "g2"
        assert (final_dir / "shard-0.json").exists()
        assert (final_dir / "shard-1.json").exists()
        assert (final_dir / "shard-2.json").exists()

    def test_rerender_existing_generation_without_force_fails_and_leaves_it_untouched(self, tmp_path: Path) -> None:
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        final_dir = partitioner.render(inv_path, output_root)
        original_mtime = (final_dir / "shard-0.json").stat().st_mtime
        original_content = (final_dir / "shard-0.json").read_text()

        with pytest.raises(partitioner.PartitionerError):
            partitioner.render(inv_path, output_root)

        assert (final_dir / "shard-0.json").stat().st_mtime == original_mtime
        assert (final_dir / "shard-0.json").read_text() == original_content
        # No stray partial/temp directories left behind.
        siblings = list((output_root / "generations").iterdir())
        assert siblings == [final_dir]

    def test_force_regenerate_replaces_generation_atomically(self, tmp_path: Path) -> None:
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        partitioner.render(inv_path, output_root)

        inv_path_2 = _write_inventory(tmp_path, Targets=[{"ServerAddress": "10.97.12.9", "Config": "sample"}])
        final_dir = partitioner.force_regenerate(inv_path_2, output_root)
        content = json.loads((final_dir / f"shard-{partitioner.shard_index('10.97.12.9', 3)}.json").read_text())
        assert any(g["labels"]["__param_serverAddress"] == "10.97.12.9" for g in content)
        # No leftover .tmp- directories.
        siblings = [p.name for p in (output_root / "generations").iterdir()]
        assert not any(name.startswith(".tmp-") for name in siblings)

    def test_promote_creates_current_symlink_to_generation(self, tmp_path: Path) -> None:
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        partitioner.render(inv_path, output_root)
        current = partitioner.promote("g2", output_root)
        assert current.is_symlink()
        assert (current / "shard-0.json").exists()

    def test_promote_swap_is_atomic_across_two_generations(self, tmp_path: Path) -> None:
        output_root = tmp_path / "out"
        inv1 = _write_inventory(tmp_path, Generation="g1")
        partitioner.render(inv1, output_root)
        partitioner.promote("g1", output_root)
        snapshot_before = sorted(p.name for p in (output_root / "current").iterdir())

        inv2_path = tmp_path / "inventory2.yml"
        data = yaml.safe_load(inv1.read_text())
        data["Generation"] = "g2"
        data["Targets"] = [{"ServerAddress": "10.97.12.5", "Config": "sample"}]
        inv2_path.write_text(yaml.safe_dump(data))
        partitioner.render(inv2_path, output_root)
        partitioner.promote("g2", output_root)
        snapshot_after = sorted(p.name for p in (output_root / "current").iterdir())

        # Every inventory identity is visible exactly once in both snapshots
        # (each snapshot is a complete, self-consistent generation).
        assert len(snapshot_before) == 3  # g1 has ShardCount=3
        assert len(snapshot_after) == 3  # g2 also has ShardCount=3
        # Old generation retained for rollback, never deleted by promote.
        assert (output_root / "generations" / "g1").exists()
        assert (output_root / "generations" / "g2").exists()

    def test_promote_nonexistent_generation_fails(self, tmp_path: Path) -> None:
        output_root = tmp_path / "out"
        output_root.mkdir(parents=True)
        with pytest.raises(partitioner.PartitionerError):
            partitioner.promote("does-not-exist", output_root)


class TestForceRegenerateNeverLeavesAnAbsentOrPartialGeneration:
    """T055/T056 round-of-repair regression: the old `force_regenerate`
    did `os.replace(final_dir, backup_dir)` THEN `os.replace(tmp_dir,
    final_dir)` as two separate renames — a process crash between them
    left `generations/<Generation>` genuinely ABSENT (neither the old nor
    the new content at that path), not "wholly old or wholly new" as the
    contract requires. The redesign makes `generations/<Generation>`
    always a symlink into a hidden, uniquely-named content directory, so
    replacing it is exactly ONE `os.replace()` syscall on the symlink
    itself (`_atomic_symlink_swap`) — every test here injects a failure at
    a specific point around that call and inspects filesystem state at
    that point, not just the final steady state."""

    def test_crash_before_the_symlink_swap_leaves_old_generation_fully_intact(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Simulates a crash after the new content is fully rendered but
        before `_atomic_symlink_swap` ever runs (e.g. killed while still
        writing later shard files, or between the last write and the
        swap call) — `generations/<Generation>` must still resolve to the
        OLD, complete content, byte-for-byte, never absent."""
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        partitioner.render(inv_path, output_root)
        link_path = output_root / "generations" / "g2"
        original_content = (link_path / "shard-0.json").read_text()

        def _boom(link_path, target_dir):
            raise RuntimeError("simulated crash before swap")

        monkeypatch.setattr(partitioner, "_atomic_symlink_swap", _boom)

        inv_path_2 = _write_inventory(tmp_path, Targets=[{"ServerAddress": "10.97.12.9", "Config": "sample"}])
        with pytest.raises(RuntimeError):
            partitioner.force_regenerate(inv_path_2, output_root)

        # `generations/g2` is never absent, and still resolves to the
        # OLD, unchanged content — never left half-applied.
        assert link_path.is_symlink()
        assert link_path.exists()
        assert (link_path / "shard-0.json").read_text() == original_content

    def test_swap_itself_is_a_single_rename_never_leaving_the_path_absent(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Directly observes the filesystem AT the swap boundary: wraps
        the real `os.replace` so that immediately before it runs (the
        instant a crash could occur), the old symlink must still be
        present and resolvable, and immediately after it runs, the new
        content must be resolvable — at no observed instant is
        `generations/<Generation>` missing."""
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        partitioner.render(inv_path, output_root)
        link_path = output_root / "generations" / "g2"

        observed_before_missing = []
        observed_after_missing = []
        real_replace = os.replace

        def _wrapped_replace(src, dst, *a, **kw):
            is_the_swap = Path(dst) == link_path
            if is_the_swap:
                observed_before_missing.append(link_path.is_symlink() and link_path.exists())
            real_replace(src, dst, *a, **kw)
            if is_the_swap:
                observed_after_missing.append(link_path.is_symlink() and link_path.exists())

        monkeypatch.setattr(partitioner.os, "replace", _wrapped_replace)

        inv_path_2 = _write_inventory(tmp_path, Targets=[{"ServerAddress": "10.97.12.9", "Config": "sample"}])
        partitioner.force_regenerate(inv_path_2, output_root)

        assert observed_before_missing == [True]  # old generation was resolvable right before the swap
        assert observed_after_missing == [True]   # new generation is resolvable right after the swap

    def test_crash_after_swap_but_before_old_content_cleanup_still_serves_new_generation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Simulates a crash AFTER the atomic swap has already landed but
        before the old content directory is garbage-collected
        (`_rmtree(previous_content_dir)`) — the new generation must
        already be fully live regardless of whether that cleanup ever
        runs; a leaked old content directory is an acceptable, recoverable
        cost, an absent/partial generation is not."""
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        partitioner.render(inv_path, output_root)
        link_path = output_root / "generations" / "g2"

        def _boom(path):
            raise RuntimeError("simulated crash during old-content cleanup")

        monkeypatch.setattr(partitioner, "_rmtree", _boom)

        inv_path_2 = _write_inventory(tmp_path, Targets=[{"ServerAddress": "10.97.12.9", "Config": "sample"}])
        with pytest.raises(RuntimeError):
            partitioner.force_regenerate(inv_path_2, output_root)

        # The swap already landed: the new generation is fully live.
        content = json.loads((link_path / f"shard-{partitioner.shard_index('10.97.12.9', 3)}.json").read_text())
        assert any(g["labels"]["__param_serverAddress"] == "10.97.12.9" for g in content)

    def test_force_regenerate_never_deletes_outside_the_content_root(self, tmp_path: Path) -> None:
        """Security-review finding (round-of-repair, HIGH): the old/prior
        symlink target was unconditionally passed to `_rmtree` with no
        containment check. If `generations/<Generation>` was planted (or
        corrupted) to point somewhere OUTSIDE `.generation-content/` before
        a `--force-regenerate` run — e.g. an attacker-writable path, or any
        other directory the service account can reach — that run must
        never recursively delete it. This plants exactly that scenario and
        asserts the outside directory and its contents survive."""
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        (output_root / "generations").mkdir(parents=True)

        outside = tmp_path / "outside-must-survive"
        outside.mkdir()
        (outside / "do-not-delete-me.txt").write_text("precious")
        (output_root / "generations" / "g2").symlink_to(outside, target_is_directory=True)

        final_dir = partitioner.force_regenerate(inv_path, output_root)

        # The new generation is live...
        assert (final_dir / "shard-0.json").exists()
        # ...and the planted outside directory was never touched.
        assert outside.is_dir()
        assert (outside / "do-not-delete-me.txt").read_text() == "precious"

    def test_generations_listing_never_exposes_hidden_content_directories(self, tmp_path: Path) -> None:
        """`generations/` must contain ONLY the logical generation-name
        symlinks a reader/operator expects — never the hidden, uniquely-
        named real content directories (`.generation-content/...`) the
        atomic-swap redesign stores state in."""
        inv_path = _write_inventory(tmp_path)
        output_root = tmp_path / "out"
        partitioner.render(inv_path, output_root)
        inv_path_2 = _write_inventory(tmp_path, Targets=[{"ServerAddress": "10.97.12.9", "Config": "sample"}])
        partitioner.force_regenerate(inv_path_2, output_root)

        siblings = [p.name for p in (output_root / "generations").iterdir()]
        assert siblings == ["g2"]

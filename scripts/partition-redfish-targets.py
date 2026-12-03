#!/usr/bin/env python3
"""Deploy-time canonical-IP shard partitioner (`contracts/shard-partitioner-contract.md`).

No sharding code belongs in the exporter runtime — this script is the sole
implementation of the external target-partitioning algorithm, run at deploy
time to produce Prometheus file-SD JSON per shard, plus atomic generation
promotion via a `current` symlink swap.

Usage:
    partition-redfish-targets.py render --inventory <file> --output <root>
    partition-redfish-targets.py promote --generation <name> --output <root>
"""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
import re
import sys
import uuid
from pathlib import Path
from typing import Any

import yaml

_GENERATION_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}$")
_NAMESPACE_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
_DOMAIN_LABEL_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
_CONFIG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


class PartitionerError(Exception):
    pass


def canonicalize(server_address: str) -> str:
    try:
        return str(ipaddress.ip_address(server_address))
    except ValueError as exc:
        raise PartitionerError(f"not a valid IP literal: {server_address!r}") from exc


def shard_index(canonical_server_address: str, shard_count: int) -> int:
    digest = hashlib.sha256(canonical_server_address.encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, "big") % shard_count


def _validate_domain(service_domain: str) -> None:
    if len(service_domain) > 253:
        raise PartitionerError(f"ServiceDomain too long: {service_domain!r}")
    labels = service_domain.split(".")
    if not labels or any(not _DOMAIN_LABEL_RE.match(label) for label in labels):
        raise PartitionerError(f"invalid ServiceDomain: {service_domain!r}")


_SUPPORTED_VERSION = 1
_TOP_LEVEL_KEYS = frozenset({"Version", "Generation", "ShardCount", "Namespace", "ServiceDomain", "Targets"})
_TARGET_ENTRY_KEYS = frozenset({"ServerAddress", "Config"})


def load_inventory(path: Path) -> dict[str, Any]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise PartitionerError("inventory must be a YAML mapping")

    # Round-of-repair: fail closed on the inventory's own shape, not only
    # its required fields — an inventory this parser doesn't fully
    # understand (a future/foreign `Version`, or an extra top-level key a
    # newer format might attach meaning to) must never be silently
    # partially interpreted.
    unknown_top_level = set(raw) - _TOP_LEVEL_KEYS
    if unknown_top_level:
        raise PartitionerError(f"unknown top-level inventory key(s): {sorted(unknown_top_level)}")

    for required in ("Version", "Generation", "ShardCount", "Namespace", "ServiceDomain", "Targets"):
        if required not in raw:
            raise PartitionerError(f"inventory missing required key: {required}")

    # `bool` is a subclass of `int` in Python — `True == 1` — so an exact
    # type check is required or `Version: true` would silently pass.
    if type(raw["Version"]) is not int or raw["Version"] != _SUPPORTED_VERSION:
        raise PartitionerError(f"unsupported inventory Version: {raw['Version']!r} (expected {_SUPPORTED_VERSION!r})")

    generation = raw["Generation"]
    if not _GENERATION_RE.match(str(generation)):
        raise PartitionerError(f"invalid Generation: {generation!r}")

    shard_count = raw["ShardCount"]
    if not isinstance(shard_count, int) or not (1 <= shard_count <= 1024):
        raise PartitionerError(f"ShardCount out of range [1,1024]: {shard_count!r}")

    namespace = raw["Namespace"]
    if not isinstance(namespace, str) or len(namespace) > 63 or not _NAMESPACE_RE.match(namespace):
        raise PartitionerError(f"invalid Namespace: {namespace!r}")

    _validate_domain(raw["ServiceDomain"])

    targets = raw["Targets"]
    if not isinstance(targets, list) or not targets:
        raise PartitionerError("Targets must be a non-empty list")

    seen: set[tuple[str, str]] = set()
    normalized_targets: list[tuple[str, str]] = []
    for entry in targets:
        if not isinstance(entry, dict) or "ServerAddress" not in entry or "Config" not in entry:
            raise PartitionerError(f"invalid target entry: {entry!r}")
        unknown_entry_keys = set(entry) - _TARGET_ENTRY_KEYS
        if unknown_entry_keys:
            raise PartitionerError(f"unknown key(s) in target entry {entry!r}: {sorted(unknown_entry_keys)}")
        config = entry["Config"]
        if not isinstance(config, str) or not _CONFIG_RE.match(config):
            raise PartitionerError(f"invalid Config in target entry: {config!r}")
        canonical = canonicalize(entry["ServerAddress"])
        key = (canonical, config)
        if key in seen:
            raise PartitionerError(f"duplicate (canonical IP, Config) pair: {key}")
        seen.add(key)
        normalized_targets.append(key)

    return {
        "generation": generation,
        "shard_count": shard_count,
        "namespace": namespace,
        "service_domain": raw["ServiceDomain"],
        "targets": normalized_targets,
    }


def render_shard_files(inventory: dict[str, Any]) -> dict[int, list[dict[str, Any]]]:
    """Returns `{shard_index: [file-SD group, ...]}`. Every canonical
    target/config row appears exactly once across all shard files; all rows
    for one canonical IP land in the same shard (Config is excluded from
    the hash by design)."""
    shard_groups: dict[int, list[dict[str, Any]]] = {i: [] for i in range(inventory["shard_count"])}
    generation = inventory["generation"]
    namespace = inventory["namespace"]
    domain = inventory["service_domain"]

    for canonical, config in inventory["targets"]:
        idx = shard_index(canonical, inventory["shard_count"])
        service_name = f"redfish-exporter-{generation}-shard-{idx}"
        target_host = f"{service_name}.{namespace}.svc.{domain}:9814"
        shard_groups[idx].append({
            "targets": [target_host],
            "labels": {
                "__metrics_path__": "/metrics",
                "__param_serverAddress": canonical,
                "__param_config": config,
                "redfish_target": canonical,
            },
        })
    return shard_groups


def _content_root(output_root: Path) -> Path:
    """Hidden side directory holding the real, uniquely-named generation
    content directories. `generations/<Generation>` is ALWAYS a symlink
    into here — never a real directory itself — so replacing a
    generation's content is always a single-syscall symlink `rename()`,
    the same genuinely atomic primitive `promote()` already uses for
    `current`, never a rename of a large non-empty directory (which POSIX
    `rename()`/`os.replace` cannot do atomically when the destination is
    also a non-empty directory — the prior two-step
    backup-then-replace dance around that limitation left a real window,
    between the two renames, where `generations/<Generation>` did not
    exist at all)."""
    return output_root / ".generation-content"


def _atomic_symlink_swap(link_path: Path, target_dir: Path) -> None:
    """Atomically creates or replaces the symlink at `link_path` to point
    at `target_dir`. A single `os.replace()` onto the final symlink name
    means any reader resolving `link_path` at ANY instant — including if
    this process is killed immediately before or after that one syscall —
    observes either the complete PRIOR target or the complete NEW target,
    never an absent path and never a partially-written one (the new
    target's content is fully written before this function is ever
    called)."""
    relative_target = os.path.relpath(target_dir, link_path.parent)
    tmp_link = link_path.parent / f".tmp-{link_path.name}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    if tmp_link.exists() or tmp_link.is_symlink():
        tmp_link.unlink()
    os.symlink(relative_target, tmp_link)
    os.replace(tmp_link, link_path)


def render(inventory_path: Path, output_root: Path, *, force: bool = False) -> Path:
    """Renders `inventory_path` to `<output_root>/generations/<Generation>`.

    Without `force`: fails before creating or writing anything if that
    generation already exists (checked BEFORE any content is rendered),
    leaving it byte-for-byte untouched.

    With `force`: always renders into a brand-new, uniquely-named content
    directory FIRST (the previously-published generation, if any, stays
    fully intact and fully SERVED — `generations/<Generation>` still
    resolves to it — for the entire duration of that render and write),
    then atomically swaps `generations/<Generation>` to point at the new
    content via `_atomic_symlink_swap`, then removes the old content
    directory. A crash at any point before the swap leaves the old
    generation exactly as it was; a crash at any point after the swap
    leaves the new generation exactly as it was — `generations/<Generation>`
    is never observably absent or partial either way."""
    inventory = load_inventory(inventory_path)
    generation = inventory["generation"]
    shard_groups = render_shard_files(inventory)

    generations_dir = output_root / "generations"
    content_root = _content_root(output_root)
    link_path = generations_dir / generation

    if link_path.exists() and not force:
        raise PartitionerError(
            f"generation {generation!r} already exists at {link_path} — "
            "use --force-regenerate to replace it"
        )

    generations_dir.mkdir(parents=True, exist_ok=True)
    content_root.mkdir(parents=True, exist_ok=True)

    new_content_dir = content_root / f"{generation}-{uuid.uuid4().hex}"
    new_content_dir.mkdir()
    try:
        for idx, groups in shard_groups.items():
            (new_content_dir / f"shard-{idx}.json").write_text(json.dumps(groups, indent=2), encoding="utf-8")
    except BaseException:
        _rmtree(new_content_dir)
        raise

    previous_content_dir = link_path.resolve() if link_path.is_symlink() else None
    _atomic_symlink_swap(link_path, new_content_dir)
    if previous_content_dir is not None and previous_content_dir != new_content_dir:
        # Security-review finding (round-of-repair): never recursively
        # delete wherever a pre-existing `generations/<Generation>`
        # symlink happened to resolve — if that entry had been planted
        # (or corrupted) to point outside this script's own hidden
        # content store before this run, following it here would delete
        # an attacker/operator-error-chosen directory. Only ever remove a
        # path genuinely contained under `content_root`; anything else is
        # left in place and reported, never silently deleted.
        resolved_content_root = content_root.resolve()
        if resolved_content_root == previous_content_dir or resolved_content_root in previous_content_dir.parents:
            _rmtree(previous_content_dir)
        else:
            print(
                f"WARNING: not removing old generation content at {previous_content_dir} "
                f"— it is outside the expected content root {resolved_content_root}; "
                "leaving it in place for manual review.",
                file=sys.stderr,
            )
    return link_path


def force_regenerate(inventory_path: Path, output_root: Path) -> Path:
    return render(inventory_path, output_root, force=True)


def _rmtree(path: Path) -> None:
    if not path.exists():
        return
    for child in path.iterdir():
        if child.is_dir():
            _rmtree(child)
        else:
            child.unlink()
    path.rmdir()


def promote(generation: str, output_root: Path) -> Path:
    if not _GENERATION_RE.match(generation):
        raise PartitionerError(f"invalid Generation: {generation!r}")
    generation_dir = output_root / "generations" / generation
    if not generation_dir.is_dir():
        raise PartitionerError(f"generation {generation!r} does not exist at {generation_dir}")

    current_link = output_root / "current"
    tmp_link = output_root / f".tmp-current-{os.getpid()}"
    relative_target = os.path.relpath(generation_dir, output_root)
    if tmp_link.exists() or tmp_link.is_symlink():
        tmp_link.unlink()
    os.symlink(relative_target, tmp_link)
    os.replace(tmp_link, current_link)  # atomic: current resolves wholly old or wholly new
    return current_link


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    render_parser = sub.add_parser("render")
    render_parser.add_argument("--inventory", type=Path, required=True)
    render_parser.add_argument("--output", type=Path, required=True)
    render_parser.add_argument("--force-regenerate", action="store_true")

    promote_parser = sub.add_parser("promote")
    promote_parser.add_argument("--generation", required=True)
    promote_parser.add_argument("--output", type=Path, required=True)

    args = parser.parse_args(argv)

    try:
        if args.command == "render":
            if args.force_regenerate:
                path = force_regenerate(args.inventory, args.output)
            else:
                path = render(args.inventory, args.output)
            print(f"rendered generation at {path}")
        elif args.command == "promote":
            path = promote(args.generation, args.output)
            print(f"promoted {args.generation!r} -> {path}")
    except PartitionerError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

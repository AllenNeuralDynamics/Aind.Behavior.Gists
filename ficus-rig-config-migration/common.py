"""Shared helpers for the AindBehavior.db -> ficus rig config migration."""

from __future__ import annotations

import copy
import fnmatch
import json
import logging
import math
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel

HERE = Path(__file__).parent
SNAPSHOT = HERE / "snapshot"  # local copy of \\allen\aind\scratch\AindBehavior.db (gitignored)
OUT = HERE / "out"  # generated ficus tree (gitignored)
RIG_MAP = HERE / "rig_map.yaml"  # hand-curated: computer folder -> ficus hostname id + source file
BACKUPS = HERE / "live-backup"  # `03_live.py backup` output, one folder per run (gitignored)
# The live ficus state the build reads (from_live rigs, newer calibrations). Pinned so rebuilds are reproducible:
# after a push, newer backups contain our own output. Change only on purpose.
LIVE_BACKUP = BACKUPS / "20261212T131909Z"

FICUS_URL = "http://aind-behavior.corp.alleninstitute.org/canopy/ficus/dev"

# aind-behavior-services logs a warning for every coerced version field; it is expected here.
logging.getLogger("aind_behavior_services").setLevel(logging.ERROR)
logging.basicConfig(level=logging.ERROR)


def _vrf():
    from aind_behavior_vr_foraging.rig import AindVrForagingRig

    return AindVrForagingRig


def _fip():
    from aind_physiology_fip.rig import AindPhysioFipRig

    return AindPhysioFipRig


def _olf():
    from aind_behavior_device_olfactometer.rig import OlfactometerCalibrationRig

    return OlfactometerCalibrationRig


@dataclass
class Namespace:
    name: str  # ficus namespace (== canopy registry key == clabe launcher namespace)
    folder: str  # folder under AindBehavior.db
    model: Callable[[], type[BaseModel]]
    # Paths (glob, dotted) that always stay at the rig scope, even if every rig agrees.
    rig_only: list[str] = field(default_factory=list)
    # A value goes to defaults only if at least this share of rigs agree on it.
    min_share: float = 0.5
    # Values imposed on every rig of the namespace (dotted path -> value), before validation.
    force: dict[str, Any] = field(default_factory=dict)
    # Dotted paths removed from every rig before validation, so the model default applies.
    reset: list[str] = field(default_factory=list)


_RIG_IDENTITY = ["computer_name", "rig_name", "*.serial_number", "*.port_name"]
# Calibrations that belong to the rig even when several rigs happen to share the same values.
_RIG_CALIBRATIONS = ["harp_olfactometer.calibration", "calibration.water_valve"]

# Every rig (all softwares, ND_Ephys included) writes its data to D:\data.
_DATA_ON_D = {"data_directory": "D:\\data"}

NAMESPACES: dict[str, Namespace] = {
    ns.name: ns
    for ns in [
        Namespace(
            "aind-behavior-vr-foraging",
            "AindVrForaging",
            _vrf,
            rig_only=_RIG_IDENTITY + _RIG_CALIBRATIONS,
            force=_DATA_ON_D,
        ),
        Namespace(
            "aind-physiology-fip",
            "AindPhysiologyFip",
            _fip,
            rig_only=_RIG_IDENTITY + ["camera_*.gain", "camera_*.offset"],  # camera tuning belongs to the rig
            force=_DATA_ON_D,
        ),
        Namespace(
            "aind-behavior-device-olfactometer",
            "AindBehaviorDeviceOlfactometer",
            _olf,
            rig_only=_RIG_IDENTITY + _RIG_CALIBRATIONS,
            reset=["harp_clock_generator.connected_clock_outputs"],
            force=_DATA_ON_D,
        ),
    ]
}


# ---------------------------------------------------------------- house rules applied to every rig

# Video writers use the model's defaults for container (mkv) and codec arguments.
VIDEO_WRITER_RESET = ("container_extension", "output_arguments", "input_arguments")


def apply_rules(data: dict, ns: Namespace) -> dict:
    """Return a copy of a raw rig dict with the house rules applied (validate it afterwards)."""
    data = copy.deepcopy(data)

    def walk(node):
        if isinstance(node, dict):
            if "video_writer_type" in node:
                for k in VIDEO_WRITER_RESET:
                    node.pop(k, None)
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(data)
    for path in ns.reset:
        node = data
        *parents, last = path.split(".")
        for k in parents:
            node = node.get(k) if isinstance(node, dict) else None
        if isinstance(node, dict):
            node.pop(last, None)
    for path, value in ns.force.items():
        node = data
        *parents, last = path.split(".")
        for k in parents:
            node = node.setdefault(k, {})
        node[last] = value
    return data


def to_utc(date: str) -> str:
    """ISO date string -> comparable ISO UTC string ("" if unparseable)."""
    from datetime import UTC, datetime

    try:
        dt = datetime.fromisoformat(date.replace("Z", "+00:00"))
    except ValueError:
        return ""
    return (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).astimezone(UTC).isoformat()


def take_latest_calibrations(rig: dict, other: dict, path=()) -> tuple[dict, list[str]]:
    """Every calibration block (a dict with a `date`) in `rig` is replaced by the one in `other` at the
    same place when `other`'s is newer. Returns (new rig dict, list of replaced paths)."""
    taken: list[str] = []

    def walk(a, b, p):
        dated_b = isinstance(b, dict) and isinstance(b.get("date"), str)
        undated_a = a is None or (isinstance(a, dict) and "date" in a and not isinstance(a["date"], str))
        if undated_a and dated_b:  # no (dated) calibration here, a dated one elsewhere: take it
            taken.append(".".join(p) + f" (none -> {b['date'][:10]})")
            return copy.deepcopy(b)
        if not (isinstance(a, dict) and isinstance(b, dict)):
            return a
        if isinstance(a.get("date"), str) and dated_b:
            if to_utc(b["date"]) > to_utc(a["date"]):
                taken.append(".".join(p) + f" ({a['date'][:10]} -> {b['date'][:10]})")
                return copy.deepcopy(b)
            return a
        return {k: walk(v, b.get(k), (*p, k)) for k, v in a.items()}

    return walk(rig, other, path), taken


# ---------------------------------------------------------------- io


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def dump_yaml(data: Any) -> str:
    return yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=120)


def load_rig_map() -> dict:
    return yaml.safe_load(RIG_MAP.read_text(encoding="utf-8")) or {}


def canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True)


# ---------------------------------------------------------------- ficus merge semantics


def deep_update(mapping: dict, *updates: dict) -> dict:
    """Same semantics as ficus.utils.dict_merge._deep_update: dicts merge, everything else replaces."""
    out = copy.deepcopy(mapping)
    for upd in updates:
        for k, v in upd.items():
            if k in out and isinstance(out[k], dict) and isinstance(v, dict):
                out[k] = deep_update(out[k], v)
            else:
                out[k] = copy.deepcopy(v)
    return out


def _override_reproduces(default: Any, value: Any) -> bool:
    """Would layering `value` on top of `default` give back exactly `value`?"""
    return canonical(deep_update({"x": default}, {"x": value})["x"]) == canonical(value)


# ---------------------------------------------------------------- default / override split

MISSING = object()


def _matches(path: str, patterns: list[str]) -> bool:
    return any(fnmatch.fnmatchcase(path, p) or fnmatch.fnmatchcase(path, f"*.{p}") for p in patterns)


def split(values: dict[str, Any], ns: Namespace, path: str = "") -> tuple[Any, dict[str, Any]]:
    """Split one node across rigs into (default, {rig: override}).

    `default` is MISSING when the node has no default; an override is MISSING when the rig
    takes the default as is.
    """
    rigs = list(values)
    if path and _matches(path, ns.rig_only) and any(v is not None for v in values.values()):
        return MISSING, dict(values)  # identity fields stay per rig (unless unset everywhere)

    # Recurse only through dicts that have the same keys on every rig (i.e. model fields).
    vs = list(values.values())
    if all(isinstance(v, dict) for v in vs) and vs and vs[0] and all(v.keys() == vs[0].keys() for v in vs):
        default: dict = {}
        overrides: dict[str, dict] = {r: {} for r in rigs}
        for key in vs[0]:
            d, o = split({r: values[r][key] for r in rigs}, ns, f"{path}.{key}" if path else key)
            if d is not MISSING:
                default[key] = d
            for r, ov in o.items():
                if ov is not MISSING:
                    overrides[r][key] = ov
        return (default if default else MISSING), {r: (o if o else MISSING) for r, o in overrides.items()}

    # Leaf (scalar, list, None, or a dict whose keys vary between rigs): majority vote.
    counts = Counter(canonical(v) for v in vs)
    top, n_top = counts.most_common(1)[0]
    needed = max(2, math.ceil(ns.min_share * len(vs)))
    candidate = json.loads(top)
    if n_top >= needed and all(_override_reproduces(candidate, v) for v in vs):
        return candidate, {r: (MISSING if canonical(v) == top else v) for r, v in values.items()}
    return MISSING, dict(values)


# ---------------------------------------------------------------- dropping model defaults


def discriminators(model: type[BaseModel]) -> set[str]:
    """Property names used as union discriminators: they must stay even when equal to their default."""
    names: set[str] = set()

    def walk(node):
        if isinstance(node, dict):
            if isinstance(node.get("discriminator"), dict):
                names.add(node["discriminator"]["propertyName"])
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(model.model_json_schema())
    return names


def sparse_dump(rig: BaseModel, keep: set[str]) -> dict:
    """model_dump without values equal to the model defaults (discriminator keys kept)."""
    full = rig.model_dump(mode="json")
    sparse = rig.model_dump(mode="json", exclude_defaults=True)

    def restore(s, f):
        if isinstance(s, dict) and isinstance(f, dict):
            for k in keep & f.keys():
                s.setdefault(k, f[k])
            for k in s:
                restore(s[k], f.get(k))
        elif isinstance(s, list) and isinstance(f, list):
            for a, b in zip(s, f):
                restore(a, b)

    restore(sparse, full)
    return sparse


def at_model_default(sparse: dict, path: tuple) -> bool:
    """True if `path` itself was dropped from this rig's sparse dump, i.e. equals its *field* default.

    Only when the parent is present: if a whole parent was dropped, its children hold the parent's
    factory values, which need not match the children's own field defaults.
    """
    node = sparse
    for k in path[:-1]:
        if not isinstance(node, dict) or k not in node:
            return False
        node = node[k]
    return isinstance(node, dict) and path[-1] not in node


def get_path(d: Any, path: tuple) -> Any:
    for k in path:
        if not isinstance(d, dict) or k not in d:
            return MISSING
        d = d[k]
    return d


def prune_defaults(default: dict, full: dict[str, dict], sparse: dict[str, dict], keep: set[str], path=()) -> dict:
    """Drop from the defaults layer every value that is just the model default."""
    out = {}
    for k, v in default.items():
        p = (*path, k)
        if k not in keep and any(
            at_model_default(sparse[r], p)
            and (fv := get_path(full[r], p)) is not MISSING
            and canonical(fv) == canonical(v)
            for r in full
        ):
            continue
        if isinstance(v, dict):
            v = prune_defaults(v, full, sparse, keep, p)  # may become {}: "present, all field defaults"
        out[k] = v
    return out


def minimal_override(full: Any, default: Any, sparse: Any, keep: set[str]) -> dict:
    """Smallest rig layer such that model(default <- layer) == full.

    Walks the rig's full dump. A key is left out when the defaults layer already gives the same value, or
    when the defaults layer doesn't set it and the rig is at the model's field default (absent from its
    sparse dump). `sparse=None` means "unknown" (parent was itself a factory default): be explicit.
    """
    out = {}
    for k, f in full.items():
        d = default.get(k, MISSING) if isinstance(default, dict) else MISSING
        s_node = sparse if isinstance(sparse, dict) else None
        if d is MISSING:
            if s_node is not None and k not in s_node and k not in keep:
                continue  # model default, nobody overrides it
            if isinstance(f, dict):
                out[k] = minimal_override(f, MISSING, s_node.get(k) if s_node else None, keep)  # {} = present
            else:
                out[k] = f
        elif canonical(d) == canonical(f):
            continue
        elif isinstance(d, dict) and isinstance(f, dict):
            sub = minimal_override(f, d, s_node.get(k) if s_node and k in s_node else None, keep)
            if sub:
                out[k] = sub
        else:
            out[k] = f
    return out


def sparsify_lists(layer: Any, full: dict[str, dict], sparse: dict[str, dict], path=()) -> Any:
    """Lists replace whole in ficus, but their items can still drop model defaults: use a rig's sparse list."""
    if isinstance(layer, dict):
        return {k: sparsify_lists(v, full, sparse, (*path, k)) for k, v in layer.items()}
    if isinstance(layer, list):
        for r in full:
            f, s = get_path(full[r], path), get_path(sparse[r], path)
            if isinstance(s, list) and canonical(f) == canonical(layer):
                return s
    return layer


def drop_redundant_empty(default: dict, overrides: list[dict]) -> dict:
    """Remove `{}` ("present, model defaults") from defaults when every rig override sets that key anyway
    (e.g. a device whose only rig value is its COM port)."""
    out = {}
    for k, v in default.items():
        subs = [o.get(k) if isinstance(o, dict) else None for o in overrides]
        if v == {} and subs and all(isinstance(s, dict) and s for s in subs):
            continue
        if isinstance(v, dict) and v:
            v = drop_redundant_empty(v, [s if isinstance(s, dict) else {} for s in subs])
        out[k] = v
    return out

"""Step 2: build the ficus tree (defaults + hostname overrides) from rig_map.yaml.

For each namespace:
  1. load the file rig_map.yaml picked for each computer that has a `hostname`,
  2. validate it with the pinned package model (old schemas are coerced or dropped) and set
     rig_name = <hostname id>, computer_name = <computer folder>,
  3. split the rigs into one defaults file + lean per-rig overrides (see common.split),
  4. verify: defaults <- override (ficus deep merge) == the full rig, and it validates,
  5. write out/<namespace>/defaults/default.yml and out/<namespace>/hostname/<id>/default.yml
     plus out/<namespace>/report.md (what varies between rigs).

Nothing is sent anywhere. Re-run freely.

    uv run 02_build.py [--min-share 0.5]
"""

from __future__ import annotations

import argparse
import json
import shutil
from collections import defaultdict

import yaml

from common import (
    LIVE_BACKUP,
    MISSING,
    NAMESPACES,
    OUT,
    SNAPSHOT,
    apply_rules,
    canonical,
    deep_update,
    discriminators,
    drop_redundant_empty,
    dump_yaml,
    load_json,
    load_rig_map,
    minimal_override,
    prune_defaults,
    sparse_dump,
    sparsify_lists,
    split,
    take_latest_calibrations,
)


def pinned_backup():
    if not LIVE_BACKUP.exists():
        raise SystemExit(f"pinned live backup {LIVE_BACKUP} missing (see LIVE_BACKUP in common.py)")
    return LIVE_BACKUP


def read_leaf(folder) -> dict:
    for f in folder.glob("default.*"):
        text = f.read_text(encoding="utf-8")
        return (json.loads(text) if f.suffix == ".json" else yaml.safe_load(text)) or {}
    return {}


def live_rig(backup, ns_name: str, host: str, model) -> dict | None:
    """Merged + normalized live config of a rig from the backup, or None (absent or invalid)."""
    base = backup / ns_name
    if not (base / "hostname" / host).exists():
        return None
    try:
        merged = deep_update(read_leaf(base / "defaults"), read_leaf(base / "hostname" / host))
        return model.model_validate(merged).model_dump(mode="json")
    except Exception:
        return None


def leaf_paths(d, prefix=""):
    if isinstance(d, dict) and d:
        for k, v in d.items():
            yield from leaf_paths(v, f"{prefix}.{k}" if prefix else k)
    else:
        yield prefix, d


def short(v, n=70):
    s = canonical(v)
    return s if len(s) <= n else s[: n - 3] + "..."


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-share", type=float, default=None, help="override Namespace.min_share for all namespaces")
    args = ap.parse_args()

    rig_map = load_rig_map()
    from_live = rig_map.pop("from_live", None) or {}
    backup = pinned_backup()  # live ficus: from_live rigs + newer calibrations
    ok = True
    for ns_name, entries in rig_map.items():
        ns = NAMESPACES[ns_name]
        if args.min_share is not None:
            ns.min_share = args.min_share
        model = ns.model()
        keep = discriminators(model)

        full: dict[str, dict] = {}
        sparse: dict[str, dict] = {}
        source: dict[str, str] = {}
        for computer, e in entries.items():
            if not e.get("hostname") or not e.get("file"):
                continue
            path = SNAPSHOT / ns.folder / "Rig" / computer / e["file"]
            raw = model.model_validate(load_json(path)).model_dump(mode="json")  # upgrade to current schema
            raw["rig_name"] = e["hostname"]
            raw["computer_name"] = computer
            # Calibrations: the latest one wins, wherever it lives (older duplicates of this rig, live ficus).
            others = {
                f"AindBehavior.db {src}": model.model_validate(
                    load_json(SNAPSHOT / ns.folder / "Rig" / src)
                ).model_dump(mode="json")
                for src in e.get("calibration_sources") or []
            }
            if (live := live_rig(backup, ns_name, e["hostname"], model)) is not None:
                others["ficus"] = live
            for name, other in others.items():
                raw, taken = take_latest_calibrations(raw, other)
                for t in taken:
                    print(f"   {ns_name}/{e['hostname']}: newer calibration from {name}: {t}")
            rig = model.model_validate(apply_rules(raw, ns))
            dumped = rig.model_dump(mode="json")
            if e["hostname"] in full:
                raise SystemExit(
                    f"{ns_name}: hostname {e['hostname']} mapped twice ({source[e['hostname']]}, {computer})"
                )
            full[e["hostname"]] = dumped
            sparse[e["hostname"]] = sparse_dump(rig, keep)
            source[e["hostname"]] = f"AindBehavior.db/{ns.folder}/Rig/{computer}/{e['file']}"

        # Rigs that only exist in ficus: merged live config (from the saved backup) taken as-is.
        for host in from_live.get(ns_name) or []:
            if host in full:
                continue  # AindBehavior.db wins
            base = backup / ns_name
            merged = deep_update(read_leaf(base / "defaults"), read_leaf(base / "hostname" / host))
            merged["rig_name"] = host
            rig = model.model_validate(apply_rules(merged, ns))
            full[host] = rig.model_dump(mode="json")
            sparse[host] = sparse_dump(rig, keep)
            source[host] = f"ficus live backup {backup.name} (defaults + hostname/{host})"

        ns_out = OUT / ns_name
        if ns_out.exists():  # generated output only; keep the folder itself (may be open in an editor)
            for child in ns_out.iterdir():
                shutil.rmtree(child) if child.is_dir() else child.unlink()
        if not full:
            print(f"== {ns_name}: no rigs mapped, skipped")
            continue

        default, overrides = split(full, ns)
        default = {} if default is MISSING else default
        overrides = {r: ({} if o is MISSING else o) for r, o in overrides.items()}
        # Only keep what deviates from the model's own defaults.
        default = prune_defaults(default, full, sparse, keep)
        # Stamp the schema versions once, in defaults (current package versions), and never per rig.
        stamp = {k: model.model_fields[k].default for k in ("aind_behavior_services_pkg_version", "version")}
        default = {**stamp, **{k: v for k, v in default.items() if k not in stamp}}
        overrides = {r: minimal_override(full[r], default, sparse[r], keep) for r in overrides}
        default = sparsify_lists(default, full, sparse)
        default = drop_redundant_empty(default, list(overrides.values()))
        overrides = {r: sparsify_lists(o, {r: full[r]}, {r: sparse[r]}) for r, o in overrides.items()}

        # Verify exactly as clabe/canopy will see it: merged layers -> model -> must equal the source rig.
        for r, o in overrides.items():
            merged = model.model_validate(deep_update(default, o)).model_dump(mode="json")
            if canonical(merged) != canonical(full[r]):
                ok = False
                bad = [p for p, v in leaf_paths(full[r]) if canonical(v) != canonical(dict(leaf_paths(merged)).get(p))]
                print(f"!! {ns_name}/{r}: merged config differs from the source at {bad[:5]}")

        (ns_out / "defaults").mkdir(parents=True, exist_ok=True)
        (ns_out / "defaults" / "default.yml").write_text(dump_yaml(default), encoding="utf-8")
        for r, o in overrides.items():
            d = ns_out / "hostname" / r
            d.mkdir(parents=True)
            (d / "default.yml").write_text(f"# source: {source[r]}\n" + dump_yaml(o), encoding="utf-8")

        # Report: which leaves are overridden where.
        varying = defaultdict(dict)
        for r, o in overrides.items():
            for p, v in leaf_paths(o):
                varying[p][r] = v
        n_def = sum(1 for _ in leaf_paths(default)) if default else 0
        lines = [
            f"# {ns_name}",
            "",
            f"{len(full)} rigs, model `{model.__module__}.{model.__name__}` "
            f"v{model.model_fields['version'].default}, min_share={ns.min_share}",
            "",
            f"defaults: {n_def} leaves",
            "",
            "| rig | source | override leaves |",
            "|---|---|---|",
        ]
        lines += [f"| {r} | {source[r]} | {sum(1 for _ in leaf_paths(o))} |" for r, o in sorted(overrides.items())]
        lines += [
            "",
            "## Overridden leaves",
            "",
            "| path | rigs overriding | default | example values |",
            "|---|---|---|---|",
        ]
        for p in sorted(varying):
            dv = default
            for k in p.split("."):
                dv = dv.get(k, MISSING) if isinstance(dv, dict) else MISSING
            vals = sorted({short(v, 40) for v in varying[p].values()})
            lines.append(
                f"| `{p}` | {len(varying[p])}/{len(full)} | {'-' if dv is MISSING else short(dv, 40)} | "
                f"{', '.join(vals[:4])}{' ...' if len(vals) > 4 else ''} |"
            )
        (ns_out / "report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

        sizes = sorted(sum(1 for _ in leaf_paths(o)) for o in overrides.values())
        print(
            f"== {ns_name}: {len(full)} rigs, defaults {n_def} leaves, override leaves/rig "
            f"min {sizes[0]} median {sizes[len(sizes) // 2]} max {sizes[-1]}, {len(varying)} varying paths"
        )

    if not ok:
        raise SystemExit("verification failed")
    print(f"\nall rigs verified (merge == source, model validates). Output in {OUT}")


if __name__ == "__main__":
    main()

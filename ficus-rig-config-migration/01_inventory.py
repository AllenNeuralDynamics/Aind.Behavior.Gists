"""Step 1: scan the AindBehavior.db snapshot and propose rig_map.yaml.

For every namespace and every computer folder under <folder>/Rig/<COMPUTERNAME>/ it:
  * lists candidate rig files (skips *.bak and *_old.json),
  * validates each one against the pinned package model,
  * picks the newest one that validates,
  * guesses the ficus `hostname` scope id (the aibs_comp_id, e.g. FRG.12-A) from rig_name / file name.

It writes rig_map.yaml ONLY if it does not exist yet (use --force to regenerate). rig_map.yaml is the
hand-curated source of truth for step 2: set `hostname: null` to skip a computer, or change `file`.

    uv run 01_inventory.py [--force]
"""

from __future__ import annotations

import argparse
import csv
import re
from collections import defaultdict
from pathlib import Path

from pydantic import ValidationError

from common import HERE, NAMESPACES, RIG_MAP, SNAPSHOT, dump_yaml, load_json

MTIMES = HERE / "snapshot_mtimes.csv"  # original LastWriteTimeUtc, exported from the robocopy snapshot


def load_mtimes() -> dict[str, str]:
    if not MTIMES.exists():
        return {}
    with MTIMES.open(encoding="utf-8-sig") as f:
        return {row[0].replace("\\", "/"): row[1] for row in csv.reader(f) if len(row) == 2}


def recency(c: dict) -> str:
    """When a rig file was really last edited. The 2026-12-10 bulk upgrade rewrote files and left the
    previous version as <file>.bak, so that .bak's mtime is the last real edit when it exists."""
    return c["edited"]


def guess_hostname(rig_name: str | None, stem: str) -> str | None:
    for s in (rig_name or "", stem):
        if m := re.fullmatch(r"(?:FRG\.)?(\d+)-?([A-D])", s, re.IGNORECASE):
            return f"FRG.{m[1]}-{m[2].upper()}"
        if m := re.fullmatch(r"(?:ND_)?Ephys\.?(\d+)(?:-Beh)?", s, re.IGNORECASE):
            return f"ND_Ephys.{m[1]}-Beh"
    return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="overwrite rig_map.yaml")
    args = ap.parse_args()

    mtimes = load_mtimes()
    proposal: dict = {}
    # computer -> hostname decided by the first namespace (vr-foraging: its rig files were all refreshed
    # together on 2026-12-10, so it is the most trustworthy). Later namespaces follow it for the same computer.
    computer_host: dict[str, str | None] = {}
    for ns in NAMESPACES.values():
        model = ns.model()
        rows = []
        for comp in sorted(p for p in (SNAPSHOT / ns.folder / "Rig").iterdir() if p.is_dir()):
            cands = []
            for f in sorted(comp.glob("*.json")):
                if f.stem.endswith("_old"):
                    continue
                rel = f.relative_to(SNAPSHOT).as_posix()
                d = load_json(f)
                try:
                    model.model_validate(d)
                    err = None
                except ValidationError as e:
                    err = f"{len(e.errors())} errors, e.g. {'.'.join(map(str, e.errors()[0]['loc']))}: {e.errors()[0]['type']}"
                cands.append(
                    dict(
                        file=f.name,
                        rel=rel,
                        mtime=mtimes.get(rel, ""),
                        edited=mtimes.get(rel + ".bak") or mtimes.get(rel, ""),
                        version=d.get("version"),
                        rig_name=d.get("rig_name"),
                        computer_name=d.get("computer_name"),
                        error=err,
                    )
                )
            valid = sorted((c for c in cands if c["error"] is None), key=recency, reverse=True)
            pick = valid[0] if valid else None
            notes = []
            if not cands:
                notes.append("no candidate .json (only .bak/_old)")
            if len([c for c in cands if c["error"] is None]) > 1:
                notes.append(f"{len(valid)} valid files, picked newest")
            for c in cands:
                if c["error"]:
                    notes.append(f"dropped {c['file']} ({c['version']}): {c['error']}")
            if pick and pick["computer_name"] and pick["computer_name"].upper() != comp.name.upper():
                notes.append(f"file says computer_name={pick['computer_name']}")
            hostname = guess_hostname(pick["rig_name"], Path(pick["file"]).stem) if pick else None
            if pick and comp.name in computer_host:
                if computer_host[comp.name] != hostname:
                    notes.append(f"hostname from {next(iter(NAMESPACES))} mapping (own guess: {hostname})")
                hostname = computer_host[comp.name]
            rows.append(dict(computer=comp.name, pick=pick, hostname=hostname, guess=hostname, notes=notes))

        # Same hostname claimed by several computers: keep the one whose file names itself.
        by_host = defaultdict(list)
        for r in rows:
            if r["hostname"]:
                by_host[r["hostname"]].append(r)
        for host, rs in by_host.items():
            if len(rs) > 1:
                keep = max(rs, key=lambda r: recency(r["pick"]))  # latest content wins
                for r in rs:
                    if r is not keep:
                        r["notes"].append(f"duplicate of {host}, older file (kept {keep['computer']})")
                        r["hostname"] = None
                        keep.setdefault("calibration_sources", []).append(f"{r['computer']}/{r['pick']['file']}")
        for r in rows:
            if r["pick"]:
                computer_host.setdefault(r["computer"], r["guess"])  # before de-duplication

        proposal[ns.name] = {
            r["computer"]: {
                "hostname": r["hostname"],
                "file": r["pick"]["file"] if r["pick"] else None,
                "source": {k: r["pick"][k] for k in ("version", "rig_name", "computer_name", "mtime", "edited")}
                if r["pick"]
                else None,
                "calibration_sources": r.get("calibration_sources", []),  # newer calibrations taken from here
                "notes": r["notes"],
            }
            for r in rows
        }

        print(f"\n== {ns.name}  ({ns.folder}/Rig)")
        for r in rows:
            p = r["pick"]
            print(
                f"  {r['computer']:<14} -> {r['hostname']!s:<16} {p['file'] if p else '-':<32} "
                f"{(p or {}).get('version') or '':<10} {'; '.join(r['notes'])}"
            )

    if RIG_MAP.exists() and not args.force:
        print(f"\n{RIG_MAP.name} exists; not overwritten (use --force).")
    else:
        header = "# Generated by 01_inventory.py, then hand-edited. hostname: null => computer is skipped.\n"
        if RIG_MAP.exists():  # keep the hand-written from_live block
            import yaml

            proposal["from_live"] = (yaml.safe_load(RIG_MAP.read_text(encoding="utf-8")) or {}).get("from_live") or {}
        RIG_MAP.write_text(header + dump_yaml(proposal), encoding="utf-8")
        print(f"\nwrote {RIG_MAP.name}")


if __name__ == "__main__":
    main()

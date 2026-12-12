"""Step 3: read-only comparison against the live ficus (dev by default). Never writes to ficus.

    uv run 03_live.py backup   # save every leaf of our namespaces to out/live-backup/<timestamp>/ (raw text + suffix)
    uv run 03_live.py diff     # merged live config vs merged out/ config, per hostname

`diff` also checks the rigs that exist live but are NOT part of this migration: their live hostname
override is layered on top of the NEW defaults and validated, since replacing defaults changes them too.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime

import httpx
import yaml
from pydantic import ValidationError

from common import BACKUPS, FICUS_URL, NAMESPACES, OUT, canonical, deep_update


def client() -> httpx.Client:
    return httpx.Client(base_url=os.environ.get("FICUS_URL", FICUS_URL), timeout=60)


def live_hostnames(c: httpx.Client, ns: str) -> list[str]:
    r = c.get("/v1/scopes/hostname", params={"namespace": ns})
    r.raise_for_status()
    return r.json()


def live_leaf(c: httpx.Client, ns: str, hostname: str | None) -> dict | None:
    """{'content': str, 'suffix': str} or None if the leaf does not exist."""
    params = {"scope": "hostname", "scope_identifier": hostname} if hostname else {}
    r = c.get(f"/v1/leaves/{ns}/raw", params=params)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


def parse(leaf: dict | None) -> dict:
    if not leaf:
        return {}
    return (json.loads if leaf["suffix"] == ".json" else yaml.safe_load)(leaf["content"]) or {}


def local_layer(ns: str, hostname: str | None) -> dict | None:
    p = OUT / ns / ("defaults" if hostname is None else f"hostname/{hostname}") / "default.yml"
    return (yaml.safe_load(p.read_text(encoding="utf-8")) or {}) if p.exists() else None


def leaves(d, prefix=""):
    if isinstance(d, dict) and d:
        for k, v in d.items():
            yield from leaves(v, f"{prefix}.{k}" if prefix else k)
    else:
        yield prefix, d


def diff_paths(a: dict, b: dict) -> list[str]:
    la, lb = dict(leaves(a)), dict(leaves(b))
    return sorted(
        p for p in la.keys() | lb.keys() if canonical(la.get(p, "<absent>")) != canonical(lb.get(p, "<absent>"))
    )


def backup() -> None:
    dest = BACKUPS / datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    with client() as c:
        for ns in NAMESPACES:
            for host in [None, *live_hostnames(c, ns)]:
                leaf = live_leaf(c, ns, host)
                if leaf is None:
                    continue
                d = dest / ns / ("defaults" if host is None else f"hostname/{host}")
                d.mkdir(parents=True, exist_ok=True)
                (d / f"default{leaf['suffix']}").write_text(leaf["content"], encoding="utf-8")
                print(f"saved {ns} {host or 'defaults'} ({leaf['suffix']})")
    print(f"backup in {dest}")


def tleaves(d, prefix=()):
    """Leaves keyed by tuple path (keys can contain dots, e.g. interval_average '0.025')."""
    if isinstance(d, dict) and d:
        for k, v in d.items():
            yield from tleaves(v, (*prefix, k))
    else:
        yield prefix, d


def tget(d, path):
    for k in path:
        if not isinstance(d, dict) or k not in d:
            return "<absent>"
        d = d[k]
    return d


def fmt(v, n=60):
    s = "<absent>" if v == "<absent>" else canonical(v)
    return s if len(s) <= n else s[: n - 3] + "..."


def spread(values) -> str:
    """'value (n rigs)' summary of a list of values."""
    from collections import Counter

    c = Counter(fmt(v, 40) for v in values)
    return "; ".join(f"{v} ({n})" for v, n in c.most_common(4)) + (" ..." if len(c) > 4 else "")


IGNORE = {("version",), ("aind_behavior_services_pkg_version",)}


def diff() -> None:
    report = ["# New build vs live ficus", "", f"ficus: {os.environ.get('FICUS_URL', FICUS_URL)}", ""]
    with client() as c:
        for ns_name, ns in NAMESPACES.items():
            model = ns.model()
            new_def = local_layer(ns_name, None)
            if new_def is None:
                continue
            live_def = parse(live_leaf(c, ns_name, None))
            hosts_live = set(live_hostnames(c, ns_name))
            hosts_new = {p.name for p in (OUT / ns_name / "hostname").iterdir()}
            report += [
                f"## {ns_name}",
                "",
                f"- migrated rigs: {len(hosts_new)}, live rigs: {len(hosts_live)}",
                f"- new (not in ficus yet): {', '.join(sorted(hosts_new - hosts_live)) or '-'}",
                f"- live only (override kept, layered on NEW defaults): "
                f"{', '.join(sorted(hosts_live - hosts_new)) or '-'}",
                "",
            ]

            live_norm, new_norm, notes = {}, {}, []
            for host in sorted(hosts_new | hosts_live):
                live_ov = parse(live_leaf(c, ns_name, host)) if host in hosts_live else None
                new_ov = local_layer(ns_name, host)
                new_merged = deep_update(new_def, new_ov if new_ov is not None else live_ov)
                try:
                    nn = model.model_validate(new_merged).model_dump(mode="json")
                except ValidationError as e:
                    notes.append(
                        f"- {host}: INVALID on new defaults ({len(e.errors())} errors, e.g. "
                        f"{'.'.join(map(str, e.errors()[0]['loc']))} {e.errors()[0]['type']})"
                    )
                    continue
                if live_ov is None:
                    continue
                try:
                    ln = model.model_validate(deep_update(live_def, live_ov)).model_dump(mode="json")
                except ValidationError as e:
                    notes.append(f"- {host}: live config already INVALID ({len(e.errors())} errors)")
                    continue
                live_norm[host], new_norm[host] = ln, nn
            common_hosts = sorted(live_norm)

            # 1. defaults layer, leaf by leaf, with what rigs effectively get.
            paths = sorted({p for p, _ in tleaves(live_def)} | {p for p, _ in tleaves(new_def)})
            rows = []
            for p in paths:
                lv, nv = tget(live_def, p), tget(new_def, p)
                if canonical(lv) == canonical(nv):
                    continue
                eff_l = [tget(live_norm[h], p) for h in common_hosts]
                eff_n = [tget(new_norm[h], p) for h in common_hosts]
                changed = sum(canonical(a) != canonical(b) for a, b in zip(eff_l, eff_n))
                if not common_hosts:
                    verdict = "no live rigs to compare"
                elif {canonical(lv), canonical(nv)} <= {canonical({}), canonical("<absent>")}:
                    verdict = "cosmetic (empty dict = model defaults)"
                elif changed:
                    verdict = f"**changes {changed}/{len(common_hosts)} rigs**"
                else:
                    verdict = "cosmetic (same effective value)"
                rows.append(
                    f"| `{'.'.join(p)}` | {fmt(lv)} | {fmt(nv)} | {verdict} | {spread(eff_l)} | {spread(eff_n)} |"
                )
            report += [
                "### Defaults layer",
                "",
                "`<absent>` in *new* = left to the model default (or moved to rig overrides).",
                "",
                "| path | live defaults | new defaults | effect | live, effective | new, effective |",
                "|---|---|---|---|---|---|",
                *rows,
                "",
            ]

            # 2. every effective change, grouped by setting.
            grouped = {}
            for h in common_hosts:
                ll, nl = dict(tleaves(live_norm[h])), dict(tleaves(new_norm[h]))
                for p in ll.keys() | nl.keys():
                    if p not in IGNORE and canonical(ll.get(p, "<absent>")) != canonical(nl.get(p, "<absent>")):
                        grouped.setdefault(p, []).append((h, ll.get(p, "<absent>"), nl.get(p, "<absent>")))
            report += [
                f"### Effective changes per setting ({len(common_hosts)} rigs in both)",
                "",
                "| path | rigs | live | new |",
                "|---|---|---|---|",
            ]
            for p, items in sorted(grouped.items(), key=lambda kv: (-len(kv[1]), kv[0])):
                rigs = ", ".join(h for h, _, _ in items) if len(items) <= 4 else f"{len(items)} rigs"
                report.append(
                    f"| `{'.'.join(p)}` | {rigs} | {spread(a for _, a, _ in items)} | {spread(b for _, _, b in items)} |"
                )
            report += ["", *notes, ""]
            print(
                f"== {ns_name}: {len(rows)} defaults-layer differences "
                f"({sum('changes' in r for r in rows)} with effect), {len(grouped)} settings change on some rig"
            )
    out = OUT / "diff_vs_live.md"
    out.write_text("\n".join(report), encoding="utf-8")
    print(f"report: {out}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["backup", "diff"])
    {"backup": backup, "diff": diff}[ap.parse_args().cmd]()

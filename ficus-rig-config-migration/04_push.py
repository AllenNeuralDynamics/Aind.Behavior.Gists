"""Step 4: push out/ to ficus. DRY RUN unless --apply.

Writes one leaf per request with POST /v1/leaves/{ns}/raw (the same call canopy uses), mode=default:
  * existing leaf  -> overwrite=true, keeping its suffix (.json stays .json: ficus wants unique stems),
  * missing leaf   -> overwrite=false, .yml,
  * identical data -> skipped.
Nothing is ever deleted. Run `03_live.py backup` right before --apply; the script refuses otherwise.

    uv run 04_push.py                       # dry run, all namespaces
    uv run 04_push.py --ns aind-physiology-fip --apply
    FICUS_URL=... uv run 04_push.py         # another ficus (default: dev)
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import UTC, datetime, timedelta
from importlib import import_module

import yaml

from common import BACKUPS, NAMESPACES, OUT, canonical, dump_yaml

live = import_module("03_live")


def layers(ns: str):
    root = OUT / ns
    yield None, root / "defaults" / "default.yml"
    for d in sorted((root / "hostname").iterdir()):
        yield d.name, d / "default.yml"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ns", action="append", choices=list(NAMESPACES), help="limit to namespace(s)")
    ap.add_argument("--apply", action="store_true", help="actually write")
    args = ap.parse_args()
    url = os.environ.get("FICUS_URL", live.FICUS_URL)

    if args.apply:
        backups = sorted((BACKUPS).glob("*")) if (BACKUPS).exists() else []
        fresh = backups and datetime.now(UTC) - datetime.strptime(backups[-1].name, "%Y%m%dT%H%M%SZ").replace(
            tzinfo=UTC
        ) < timedelta(hours=1)
        if not fresh:
            raise SystemExit("no live backup from the last hour: run `uv run 03_live.py backup` first")

    if args.apply:
        # Ficus main takes `content` as a query parameter and would silently write EMPTY files from our body;
        # only servers whose raw-leaf POST takes a text/plain body (the canopy fork, dev today) are safe.
        with live.client() as c:
            op = c.get("/openapi.json").json()["paths"]["/v1/leaves/{namespace}/raw"]["post"]
        if "text/plain" not in ((op.get("requestBody") or {}).get("content") or {}):
            raise SystemExit("this ficus's raw-leaf POST does not take a text/plain body: refusing to push")

    print(f"{'APPLY' if args.apply else 'DRY RUN'} -> {url}")
    with live.client() as c:
        for ns in args.ns or list(NAMESPACES):
            if not (OUT / ns / "defaults").exists():
                continue
            for host, path in layers(ns):
                data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
                existing = live.live_leaf(c, ns, host)
                where = f"{ns} {host or 'defaults'}"
                if existing is not None and canonical(live.parse(existing)) == canonical(data):
                    print(f"  same     {where}")
                    continue
                suffix = existing["suffix"] if existing else ".yml"
                text = json.dumps(data, indent=2) if suffix == ".json" else dump_yaml(data)
                params = {"suffix": suffix, "mode": "default", "overwrite": str(existing is not None).lower()}
                if host:
                    params |= {"scope": "hostname", "scope_identifier": host}
                print(f"  {'replace' if existing else 'create '}  {where} ({suffix})")
                if args.apply:
                    r = c.post(
                        f"/v1/leaves/{ns}/raw",
                        params=params,
                        content=text.encode("utf-8"),
                        headers={"Content-Type": "text/plain"},
                    )
                    if r.is_error:
                        raise SystemExit(f"    FAILED {r.status_code}: {r.text[:300]}")
    if not args.apply:
        print("\ndry run: nothing written (pass --apply)")
        return

    # Read every layer back and check ficus now holds exactly out/.
    bad = 0
    with live.client() as c:
        for ns in args.ns or list(NAMESPACES):
            if not (OUT / ns / "defaults").exists():
                continue
            for host, path in layers(ns):
                want = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
                got = live.live_leaf(c, ns, host)
                if got is None or canonical(live.parse(got)) != canonical(want):
                    bad += 1
                    print(f"  MISMATCH after push: {ns} {host or 'defaults'}")
    print("verified: ficus matches out/" if not bad else f"{bad} layer(s) differ from out/")


if __name__ == "__main__":
    main()

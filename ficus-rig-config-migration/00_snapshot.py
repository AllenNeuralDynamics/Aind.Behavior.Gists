r"""Step 0: take a read-only snapshot of AindBehavior.db into ./snapshot, plus snapshot_mtimes.csv.

The mtimes matter: 01_inventory.py uses them (and the .bak mtimes) to decide which file is the latest.
robocopy keeps them; plain copies/scp do not, which is why the CSV is written from the copy right away.

    uv run 00_snapshot.py                                  # robocopy \\allen\aind\scratch\AindBehavior.db
    uv run 00_snapshot.py --source D:\\elsewhere\\AindBehavior.db
    uv run 00_snapshot.py --mtimes-only                    # only rewrite the CSV from an existing ./snapshot

Never deletes or overwrites: refuses if ./snapshot already exists (move it away first).
If this machine cannot reach the share, run the robocopy on one that can (2026-12-12: tlanusi) and copy the
folder AND snapshot_mtimes.csv back.
"""

from __future__ import annotations

import argparse
import csv
import subprocess
from datetime import UTC, datetime

from common import HERE, SNAPSHOT

MTIMES = HERE / "snapshot_mtimes.csv"
DEFAULT_SOURCE = r"\\allen\aind\scratch\AindBehavior.db"


def write_mtimes() -> None:
    rows = []
    for f in sorted(p for p in SNAPSHOT.rglob("*") if p.is_file()):
        mtime = datetime.fromtimestamp(f.stat().st_mtime, UTC).strftime("%Y-%m-%dT%H:%M:%S.%f0Z")
        rows.append((str(f.relative_to(SNAPSHOT)).replace("/", "\\"), mtime))
    with MTIMES.open("w", newline="", encoding="utf-8") as fh:
        csv.writer(fh).writerows(rows)
    print(f"wrote {MTIMES.name} ({len(rows)} files)")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", default=DEFAULT_SOURCE)
    ap.add_argument("--mtimes-only", action="store_true")
    args = ap.parse_args()

    if not args.mtimes_only:
        if SNAPSHOT.exists():
            raise SystemExit(f"{SNAPSHOT} exists; move it away first (nothing is overwritten)")
        # /E all subfolders, /COPY:DAT + /DCOPY:T keep timestamps; source is only read.
        r = subprocess.run(
            [
                "robocopy",
                args.source,
                str(SNAPSHOT),
                "/E",
                "/COPY:DAT",
                "/DCOPY:T",
                "/R:1",
                "/W:1",
                "/NP",
                "/NFL",
                "/NDL",
            ],
            check=False,
        )
        if r.returncode >= 8:  # robocopy: < 8 means success
            raise SystemExit(f"robocopy failed ({r.returncode})")
    write_mtimes()


if __name__ == "__main__":
    main()

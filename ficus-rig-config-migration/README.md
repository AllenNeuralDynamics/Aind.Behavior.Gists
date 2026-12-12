# ficus-rig-config-migration

One-off migration of the rig configs in `\\allen\aind\scratch\AindBehavior.db` into
[ficus](https://github.com/AllenNeuralDynamics/ficus) (browsed and edited with
[canopy](https://github.com/AllenNeuralDynamics/canopy), read by [clabe](https://github.com/AllenNeuralDynamics/clabe)
launchers): one **defaults** file per software plus one lean **hostname** override per rig, mode `default` only.

| ficus namespace | AindBehavior.db folder | model (pinned) |
|---|---|---|
| `aind-behavior-vr-foraging` | `AindVrForaging/Rig` | `AindVrForagingRig` (aind-behavior-vr-foraging 1.4.0) |
| `aind-physiology-fip` | `AindPhysiologyFip/Rig` (+ live-only rigs) | `AindPhysioFipRig` (aind-physiology-fip 0.5.4) |
| `aind-behavior-device-olfactometer` | `AindBehaviorDeviceOlfactometer/Rig` | `OlfactometerCalibrationRig` (v0.3.0) |

Namespaces, the hostname scope (= `aibs_comp_id`, e.g. `FRG.12-A`, exact case) and the models match what the
clabe launchers (`Aind.Experiment.VrForaging`) and the canopy registry (`defaults/canopy/default.yml`) expect.
Versions are the latest releases, which is what canopy validates against.

## Steps

```bash
uv sync
uv run 00_snapshot.py           # robocopy AindBehavior.db -> ./snapshot + snapshot_mtimes.csv (read-only on the share)
uv run 01_inventory.py --force  # pick the latest file per computer -> rig_map.yaml (keeps its from_live block)
uv run 03_live.py backup        # save every live leaf of the 3 namespaces -> live-backup/<timestamp>/
uv run 02_build.py              # defaults + overrides -> out/<ns>/, verified, + out/<ns>/report.md
uv run 03_live.py diff          # what changes vs live ficus -> out/diff_vs_live.md
uv run 04_push.py               # dry run; --apply to write (needs a backup < 1 h old)
```

Everything except `04_push.py --apply` is read-only towards ficus. Nothing deletes anything.

### Reproducing a build

`02_build.py` is deterministic given three inputs, all gitignored (data, not code):

| input | what | made by |
|---|---|---|
| `snapshot/` | copy of `\\allen\aind\scratch\AindBehavior.db` | `00_snapshot.py` |
| `snapshot_mtimes.csv` | original file times (decide "latest") | `00_snapshot.py` |
| `live-backup/<LIVE_BACKUP>/` | live ficus state used for live-only rigs and newer calibrations | `03_live.py backup`; pinned in `common.py` |

With those in place, `01_inventory.py --force` + `02_build.py` reproduce `rig_map.yaml` and `out/` byte for byte.
`LIVE_BACKUP` is pinned on purpose: after a push, newer backups contain this migration's own output.

The 2026-12-12 snapshot was taken on tlanusi (this PC can't reach the scratch DFS target) with robocopy;
`snapshot_mtimes.csv` was exported there, because copying the folder back with scp lost the file times.

## How the split works (`common.split`)

- Every rig file is validated with the pinned model (old schemas are coerced; files that fail are dropped),
  `rig_name` is set to the ficus hostname id and `computer_name` to the Windows computer folder, then dumped in full.
- Dicts with the same keys on every rig (model fields) are split field by field. Anything else (scalars, lists,
  `dict[str, X]` with different keys, unions) is one value.
- A value goes to defaults when at least `min_share` (0.5) of rigs, and at least 2, agree on it **and** every rig's
  own value still survives ficus's deep merge on top of it (a rig override can replace a value but never remove a key).
- `rig_only` paths (`computer_name`, `rig_name`, `*.serial_number`, `*.port_name`) always stay per rig, unless unset everywhere.
- **Only deviations from the model are written.** Defaults drop every value equal to the model's field default
  (`prune_defaults`); each rig override is then recomputed as the minimal layer on top of those defaults
  (`minimal_override`); list items are written sparse too. Union discriminators (`device_type`,
  `video_writer_type`, ...) are always kept. `{}` means "present, all model defaults" (e.g. a required device).
- `02_build.py` checks `model(defaults <- override) == model(source)` for every rig.
- "Latest" means the last *real* edit: the 2026-12-10 bulk upgrade rewrote the VRF files and left a `.bak`, so
  a file's `.bak` mtime is its edit time when present. Duplicate rig ids (two computers claiming one rig): the
  latest file wins, and the losers are listed as `calibration_sources` in `rig_map.yaml`.
- Calibrations: every calibration block (a dict with a `date`) takes the newest one across the picked file, its
  `calibration_sources` and the live ficus backup; a missing/undated one counts as older (`take_latest_calibrations`).
- House rules (`apply_rules`): video writers drop `container_extension` / `output_arguments` / `input_arguments`
  so they use the model defaults (mkv, default codec); FIP `data_directory` is forced to `D:\data`.
- `03_live.py diff` writes `out/diff_vs_live.md`: defaults layer vs live (cosmetic vs effective) and every
  effective change grouped by setting.

Knobs: `Namespace.rig_only` / `min_share` in `common.py`, `--min-share` on `02_build.py`, and `rig_map.yaml`
(set `hostname: null` to skip a computer, change `file` to pick another one, `from_live` to fold in live-only rigs).

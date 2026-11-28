# fast-copy — agent notes

Local Web GUI for verified local transfers, `.torrent`/SFV/checksum verification & repair,
and multi-stream `rclone` + SSH block-level delta repair.

## Hard constraints

- **Pure Python 3 stdlib backend + one static HTML file. No npm, no pip, no
  build step.** If a feature seems to need a dependency, it doesn't belong.
- Server binds `127.0.0.1` only. Never expose it to the network.
- Keep `config.json` gitignored; never commit personal hostnames or paths.

## Architecture

- `server.py` — `ThreadingHTTPServer` + a single background **queue worker
  thread** that runs one job at a time (sequential queue).
  - Local-to-local `copy`, `repair`, and `verify` jobs route through `delta_repair.py`
    (4 MiB `blake2b` verified copy with `.fastcopy.ckpt` resume, `.torrent` SHA-1 piece
    repair, or SFV/MD5/SHA checksum verification/repair).
  - Remote transfers wrap `rclone` with `--use-json-log --stats 1s` and `--rc` for
    Pause/Resume. SSH remotes also support 4 MiB block-level delta repair.
- `delta_repair.py` — Pure-stdlib engine for:
  - SSH block-level delta repair (`repair_item`)
  - Resilient local-to-local verified copy/repair (`local_verified_copy_paths`)
  - BitTorrent v1 `.torrent` SHA-1 verify/repair (`torrent_verify_local`, `torrent_repair_local`)
  - SFV / MD5 / SHA-1 / SHA-256 / SHA-512 / BLAKE2b verify/repair (`checksum_verify_local`, `checksum_repair_local`)
- Listings are always depth-1: `rclone lsjson` remote, `os.scandir` local
  (local path `""` renders the drive list). Never add recursive listing.

## API (all JSON)

| Route | Purpose |
|---|---|
| `GET /api/remotes` | remotes + default roots + quick paths |
| `GET /api/list?remote=&path=` | depth-1 listing (`remote=local` → drives) |
| `GET /api/status` | all jobs (queue order) + live progress |
| `GET /api/joblog?id=` | last 300 log lines of a job |
| `POST /api/queue` | `{mode, items[], settings, manifestB64/manifestPath, confirmed?, force?}` → job id, or **409 `{confirm: [warnings]}`** until re-sent with `confirmed: true` |
| `POST /api/job` | `{id, action, force?}` — cancel/pause/resume/retry/remove/up/down/top (`retry` + `force` re-runs a job refused as "unrelated destination") |

## Testing

```powershell
python test_delta_repair.py
```

Or start on a throwaway port:

```powershell
python server.py 8799 --no-browser
curl.exe -s http://127.0.0.1:8799/api/remotes
```

## Safety model (keep it intact)

- Requests must carry a loopback `Host`, a same-origin (or absent) `Origin`, and POSTs must be
  `Content-Type: application/json`. This blocks CSRF and DNS rebinding; do not relax it.
- Every path from a `.torrent`, checksum file or remote listing goes through
  `clean_rel_parts` and is checked to stay inside the selected item (`_is_inside`).
- `check_local_transfer_safety` hard-blocks (OS dirs on any drive holding Windows, folder into
  itself, OS-onto-drive-root, single-file free space). `transfer_warnings` returns things to
  confirm. It must stay cheap: no tree walks in the HTTP handler.
- Writers refuse (`DeltaUnrelated`) to overwrite an existing destination that shares no data
  with the source, unless `force`. All-zero placeholders are not "unrelated".
- Folder free-space checks run inside the job, after the walk (`require_free_space`), counting
  only bytes the destination does not already have.
- `resolve_layout` does the loose folder matching for torrents and checksum files; layouts are
  resolved on the side where files exist (source for repair) and mirrored onto the destination.
- Jobs carry a `DamageMap` (`job["map"]`, snapshotted into `/api/status`) for the live grid.

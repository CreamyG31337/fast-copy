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
| `POST /api/queue` | `{mode, items[], settings, manifestB64/manifestPath}` → job id |
| `POST /api/job` | `{id, action}` — cancel/pause/resume/retry/remove/up/down/top |

## Testing

```powershell
python test_delta_repair.py
```

Or start on a throwaway port:

```powershell
python server.py 8799 --no-browser
curl.exe -s http://127.0.0.1:8799/api/remotes
```

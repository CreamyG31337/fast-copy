# fast-copy

A zero-dependency, local Web GUI for **verified, resumable file copies, delta repair, and multi-stream `rclone` transfers**.

Pure Python 3 standard library + a single-file dark-mode HTML UI. No `npm`, no `pip`, no build step.

## Features

- **Resilient Local-to-Local Verified Copy (`E:` → `C:` etc.)**
  - Sequential 4 MiB block reads with `blake2b` hashing (no head-thrashing on slow external/USB drives).
  - Automatic handle reopen + exponential backoff retry on transient USB/disk I/O errors.
  - **Checkpoint resume** (`.fastcopy.ckpt` saved every 64 MiB and on abort): if a drive disconnects halfway through a 200 GB file, **Retry / Resume** verifies already-copied blocks at SSD speed and resumes right where it left off.
  - **Post-write verification**: `fsync`s and reads back written blocks on the destination to confirm disk integrity.
- **`.torrent` SHA-1 Piece Repair**
  - Load any BitTorrent v1 `.torrent` (single-file or multi-file) from any folder.
  - **SSD-first scan**: hashes the destination first (`0` bytes read from a slow source drive), then reads **only** the bad/missing pieces from the source, verifies each piece's SHA-1 on read, and patches the destination in place.
- **SFV / MD5 / SHA-1 / SHA-256 / SHA-512 / BLAKE2b Verification & Repair**
  - Pick an external checksum file from any folder, or leave blank to auto-discover inline `.sfv`, `.md5`, `.sha1`, `.sha256`, `.sha512`, and `.b2` files inside subfolders.
  - **Verify Source**: check release integrity without copying anything.
  - **Verify & Repair → Dest**: hashes the destination first and copies/repairs only missing or corrupt files from the source.
- **Multi-Stream `rclone` & SSH Block-Level Delta Repair**
  - Browse configured `rclone` remotes (SFTP, NAS, etc.) and local drives side-by-side with depth-1 listings.
  - Sequential transfer queue with live speed/ETA, Pause/Resume (via `rclone --rc`), Cancel, and Retry.
  - Optional SSH chunked transfer for large remote files and 4 MiB block-level SSH delta repair (`delta_repair.py`) that transfers only damaged/missing blocks.

## Setup

1. Install Python 3.10+ and [`rclone`](https://rclone.org/) (Windows: `winget install Rclone.Rclone`).
2. Copy `config.example.json` to `config.json` and customize your local quick paths and optional remotes (`config.json` is gitignored):

```powershell
copy config.example.json config.json
```

## Run it

Double-click **`start.bat`**, or run:

```powershell
python server.py
```

Open <http://127.0.0.1:8787> (the launcher opens it automatically). The server binds to `127.0.0.1` only — nothing is exposed to your network.

Optional CLI flags:

```powershell
python server.py 8799 --no-browser
```

## CLI Usage

Run directly via `python fastcopy.py` (or add the folder to `PATH` and use `fastcopy`):

```powershell
# Verified, resumable local copy (auto-retries USB errors, saves .fastcopy.ckpt)
python fastcopy.py copy E:\bigfile.iso C:\Games

# Verify a release against a .torrent or checksum file (even in another folder)
python fastcopy.py verify E:\bigfile.iso -m C:\Downloads\bigfile.torrent
python fastcopy.py verify E:\Release -m C:\Checksums\release.sfv

# Auto-discover inline .sfv / .md5 / .sha1 / .sha256 / .sha512 in subfolders
python fastcopy.py verify E:\Release

# Repair an existing corrupt copy on C: using .torrent or SFV (0 reads from E: for valid pieces/files)
python fastcopy.py repair E:\bigfile.iso C:\Games -m C:\Downloads\bigfile.torrent
python fastcopy.py repair E:\Release C:\Games\Release -m C:\Checksums\release.sfv

# 4 MiB block-level delta repair without a manifest (local or SSH remote:path)
python fastcopy.py repair E:\bigfile.iso C:\Games\bigfile.iso
python fastcopy.py repair remote-nas:/volume1/share/bigfile.iso C:\Games\bigfile.iso

# Launch the Web GUI
python fastcopy.py serve 8787
```

Common flags: `-n/--dry-run` (preview what would be copied/repaired without writing), `--block-size <MB>`, `--retries <N>`, `--no-checkpoint`, `-q/--quiet`, `--json` (machine-readable summary). Press `Ctrl+C` once to cleanly flush and save a resume checkpoint.

## Testing

Run the full unit and live-server test suite (uses a throwaway port and temp directories; never touches port `8787` or real remotes):

```powershell
python test_delta_repair.py
```

## Project Layout

| File | Purpose |
|---|---|
| `fastcopy.py` / `fastcopy.bat` | Command-line interface (`copy`, `verify`, `repair`, `serve`) |
| `server.py` | Local HTTP server, sequential job queue worker, and `rclone` / repair integration |
| `delta_repair.py` | Block-verified local copy/repair, `.torrent` SHA-1 repair, SFV/MD5/SHA checksum engine, and SSH delta repair |
| `static/index.html` | Single-file dark-mode Web UI (HTML/CSS/JS) |
| `config.example.json` | Example configuration template (copy to `config.json`) |
| `start.bat` | Windows double-click launcher |
| `test_delta_repair.py` | Automated unit + HTTP integration test suite |

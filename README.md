<p align="center"><img src="static/icon.svg" width="96" alt="fast-copy icon"></p>

<h1 align="center">fast-copy</h1>

<p align="center"><b>Copy big files fast, prove they arrived intact, and fix only the broken parts when they didn't.</b><br>
Zero dependencies: Python 3 standard library and one HTML file. Runs on your machine at <code>127.0.0.1</code>.</p>

![fast-copy repairing a 512 MiB image from a .torrent: red blocks are damaged, yellow ones have been repaired, a verify job below found one corrupt track](docs/screenshot.png)

## Why "fast"?

fast-copy started as a way to pull huge files (game images, VM disks, backups) **quickly over a slow or flaky link**: a VPN, a tailnet, a NAS on Wi-Fi. A plain `copy` or a single SFTP stream crawls and restarts from zero when the connection drops. fast-copy wraps [`rclone`](https://rclone.org/) with **multiple parallel streams** and can **split a large remote file into 100 MiB chunks over SSH**, so a drop only costs one chunk.

Then the obvious follow-up question: *did it actually arrive intact?* The rest of the app answers that, and it is "fast" in a second way. **It never re-copies what is already correct.** It hashes the copy you already have (usually on a fast SSD), finds the damaged blocks, and reads **only those** from the slow source: a USB drive with bad sectors, an old HDD, or a server on the other side of the world.

## What it does

| | |
|---|---|
| **Verified local copy** | 4 MiB blocks, hashed with BLAKE2b, written then read back. Retries and reopens on USB hiccups. A `.fastcopy.ckpt` checkpoint means a 200 GB copy that dies at 80% resumes at 80%. |
| **Repair from a `.torrent`** | Load any BitTorrent v1 `.torrent` (from any folder). It checks your copy against the SHA-1 piece hashes and pulls only bad pieces from the source. Each piece is re-checked on read and again after writing. |
| **Repair from SFV / MD5 / SHA / BLAKE2** | `.sfv`, `.md5`, `.sha1`, `.sha256`, `.sha512`, `.b2`, `SHA256SUMS`, `MD5SUMS`, BSD-style and GNU-style lines. Pick a checksum file from anywhere, or let it find the ones inside the release folders. |
| **Verify only** | Check a release against its checksums without copying anything. It also reports files the checksum file doesn't list. |
| **Delta repair over SSH** | Compare a local copy with the original on a server block by block, and transfer only the blocks that differ. |
| **Live damage map** | A defrag-style grid shows which parts of a file are OK, damaged, being repaired or repaired, as it happens. |
| **Paranoid mode** | "verify after copy" re-reads the *entire* destination at the end, not just the blocks it wrote. |

### It is hard to hurt yourself with it

A tool that rewrites files in place is dangerous when it picks the wrong file. fast-copy:

- **Refuses to overwrite a file that is not a copy of the source.** If the destination has real data but none of its sampled blocks (or torrent pieces) match, nothing is written. The job stops with a **Force overwrite…** button. An all-zero placeholder from a failed download doesn't count as "real data".
- **Never writes into** `Windows`, `Program Files`, `ProgramData`, `Recovery` or `EFI` on the system drive, or on any drive holding a Windows install. It also won't copy an OS drive onto a drive root, or a folder into itself.
- **Asks first** when something looks off: system or hidden files, `.dll`/`.exe`/`.sys` being modified, a destination *bigger* than its source, a write to a drive root, AppData or your profile folder, or a drive containing another Windows install.
- **Checks free space** before writing. Only the bytes the destination doesn't already have are counted, so an in-place repair needs almost nothing. Folders are checked after the walk, so queueing never hangs.
- **Treats manifests as untrusted.** Paths containing `..`, drive letters, alternate data streams or device names (`CON`, `NUL`, …) are rejected, so a crafted `.torrent` or `.sfv` cannot write outside the destination.
- **Accepts only same-origin requests.** The API rejects requests from other web pages and DNS-rebinding tricks (Host, Origin and Content-Type checks), even though it only listens on loopback.

### Loose matching, because nobody's folders match exactly

You can select the release folder itself, the folder *containing* it, a subfolder *inside* it, or a single file deep in the tree. Checksum files with absolute paths or an extra wrapper folder also work. fast-copy tries each interpretation, counts which one finds the most files with the right sizes, and logs what it picked. A renamed single-file torrent download is matched by size. Pieces that straddle a file you don't have are reported as *can't check* instead of *corrupt*.

## Setup

1. Python 3.10+.
2. Optional: [`rclone`](https://rclone.org/) for remotes (`winget install Rclone.Rclone`). Local copy, verify and repair work without it.
3. Optional: `copy config.example.json config.json` to set quick paths, defaults and remotes (`config.json` is gitignored).

## Run it

Double-click **`start.bat`**, or:

```powershell
python server.py              # opens http://127.0.0.1:8787
python server.py 8799 --no-browser
```

Pick files on the left (**Source**) and a folder on the right (**Dest Folder**). Then choose **Queue Copy**, **Verify Source**, or **Verify & Repair → Dest**. To use a `.torrent` or checksum file, click **Pick .torrent / SFV / hash**; leave it empty to auto-detect inline checksum files. `⇄ → ←` swap or copy the pane locations. Opening the page in two tabs is fine, since both show the same queue.

## Command line

```powershell
# verified, resumable copy (Ctrl+C once = clean stop + checkpoint)
python fastcopy.py copy E:\big.iso C:\Games --verify-after

# verify against a .torrent / checksum file anywhere, or inline checksums
python fastcopy.py verify E:\Release -m C:\Downloads\release.torrent
python fastcopy.py verify E:\Release

# repair a damaged copy; reads ONLY bad pieces/files from E:
python fastcopy.py repair E:\big.iso C:\Games -m C:\Downloads\big.torrent
python fastcopy.py repair E:\Release C:\Games\Release -m C:\Checksums\release.sfv -n   # dry run

# block-level delta repair without a manifest (local, or an SSH remote from config.json)
python fastcopy.py repair nas:/volume1/share/big.iso C:\Games
```

| Flag | |
|---|---|
| `-n`, `--dry-run` | show what would be copied or repaired and write nothing |
| `--verify-after` | re-read the whole destination when done |
| `-y`, `--yes` | accept the safety warnings (otherwise asks, or refuses when not interactive) |
| `--force` | overwrite a destination that doesn't look like a copy of the source |
| `--json`, `-q` | machine-readable summary / quiet |
| `--block-size MB`, `--retries N`, `--no-checkpoint` | tuning |

Exit codes: `0` OK, `1` corrupt/missing/error, `130` cancelled.

## Tests

```powershell
python test_delta_repair.py
```

The tests use temp folders and throwaway ports. They never touch port 8787 or real remotes.

## Layout

| File | |
|---|---|
| `delta_repair.py` | the engine: verified copy, `.torrent`/checksum verify and repair, SSH delta repair, safety checks, damage map |
| `server.py` | local HTTP API, sequential job queue, `rclone` integration |
| `static/index.html` | the whole web UI (no build step) |
| `fastcopy.py`, `fastcopy.bat` | CLI |
| `config.example.json` | settings template |
| `test_delta_repair.py` | unit and live-server tests |

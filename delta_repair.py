#!/usr/bin/env python3
"""delta_repair — block-level Verify & Repair for fast-copy.

Pure Python 3 standard library; no dependencies.

Given a remote file (or folder) reachable over SSH and its local counterpart,
hashes fixed-size blocks (default 4 MiB) on both sides with
`hashlib.blake2b(digest_size=16)`, then transfers **only** the differing
blocks over SSH, patching the local file in place. Designed for repairing
localized corruption (a few damaged blocks) or a truncated tail without
re-downloading a multi-GB file.

Transport is a single callable `transport(script) -> bytes` that runs a
Python script on the remote host (default impl: `ssh -o ConnectTimeout=15
<host> "<py> -"`), so tests can swap in a deterministic loopback transport.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import time
import zlib

BLOCK_SIZE = 4 * 1024 * 1024  # 4 MiB
BATCH_BLOCKS = 16             # blocks fetched per SSH call (64 MiB max)
SSH_CONNECT_TIMEOUT = 15
FETCH_RETRIES = 3
LOCAL_READ_RETRIES = 12       # retries per block on flaky USB/external drives
LOCAL_CHECKPOINT_EVERY = 16   # flush & save checkpoint every 16 blocks (64 MiB)
FETCH_MARKER = "# delta-block-fetch"  # identifies fetch scripts (test hook)

_NO_WINDOW = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0


class DeltaError(Exception):
    """Repair failed (SSH error, hash mismatch, bad framing, ...)."""


class DeltaCancelled(Exception):
    """Repair aborted via cancel_check()."""


# ---------------------------------------------------------------- core

def block_hash(data: bytes) -> str:
    return hashlib.blake2b(data, digest_size=16).hexdigest()


def hash_local_blocks(path: str, block_size: int = BLOCK_SIZE) -> tuple[int, list[str]]:
    """Return (file_size, [block hashes])."""
    hashes: list[str] = []
    size = os.path.getsize(path)
    with open(path, "rb") as f:
        while True:
            b = f.read(block_size)
            if not b:
                break
            hashes.append(block_hash(b))
    return size, hashes


def compute_bad_blocks(remote_hashes: list[str], local_hashes: list[str]) -> list[int]:
    """Indexes of remote blocks that are missing or differ locally."""
    return [
        i for i in range(len(remote_hashes))
        if i >= len(local_hashes) or local_hashes[i] != remote_hashes[i]
    ]


def _hum(n: float) -> str:
    return f"{n / 1024 / 1024:.1f} MiB"


# ---------------------------------------------------------------- transport

def make_ssh_transport(ssh_host: str, py_bin: str = "python3"):
    """Return transport(script) -> stdout bytes, running scripts over SSH."""

    def run(script: str) -> bytes:
        proc = subprocess.run(
            ["ssh", "-o", f"ConnectTimeout={SSH_CONNECT_TIMEOUT}", ssh_host, f"{py_bin} -"],
            input=script.encode("utf-8"), capture_output=True,
            creationflags=_NO_WINDOW,
        )
        if proc.returncode != 0:
            detail = (proc.stderr or proc.stdout).decode("utf-8", "replace").strip()
            raise DeltaError(f"ssh {ssh_host} failed (rc={proc.returncode}): {detail[:400]}")
        return proc.stdout

    return run


# ---------------------------------------------------------------- remote scripts

def _walk_script(remote_root: str) -> str:
    return (
        "import json, os\n"
        f"root = {json.dumps(remote_root)}\n"
        "files = []\n"
        "for dirpath, dirnames, filenames in os.walk(root):\n"
        "    dirnames.sort()\n"
        "    for fn in sorted(filenames):\n"
        "        fp = os.path.join(dirpath, fn)\n"
        "        try:\n"
        "            files.append({'rel': os.path.relpath(fp, root).replace(os.sep, '/'),\n"
        "                          'full': fp})\n"
        "        except OSError:\n"
        "            pass\n"
        "print(json.dumps(files))\n"
    )


def _hash_script(paths: list[str], block_size: int) -> str:
    return (
        "import hashlib, json, os, sys\n"
        f"params = {json.dumps({'files': paths, 'block': block_size})}\n"
        "out = []\n"
        "for p in params['files']:\n"
        "    sz = os.path.getsize(p)\n"
        "    hs = []\n"
        "    with open(p, 'rb') as f:\n"
        "        while True:\n"
        "            b = f.read(params['block'])\n"
        "            if not b: break\n"
        "            hs.append(hashlib.blake2b(b, digest_size=16).hexdigest())\n"
        "    out.append({'path': p, 'size': sz, 'hashes': hs})\n"
        "sys.stdout.write(json.dumps(out))\n"
    )


def _fetch_script(path: str, indexes: list[int], block_size: int) -> str:
    return (
        "import json, struct, sys\n"
        f"{FETCH_MARKER}\n"
        f"params = {json.dumps({'file': path, 'block': block_size, 'indexes': indexes})}\n"
        "with open(params['file'], 'rb') as f:\n"
        "    for idx in params['indexes']:\n"
        "        f.seek(idx * params['block'])\n"
        "        data = f.read(params['block'])\n"
        "        sys.stdout.buffer.write(struct.pack('<II', idx, len(data)))\n"
        "        sys.stdout.buffer.write(data)\n"
        "sys.stdout.buffer.flush()\n"
    )


def parse_frames(data: bytes) -> list[tuple[int, bytes]]:
    """Parse `<uint32 idx><uint32 length><bytes>` frames from a fetch stdout."""
    out: list[tuple[int, bytes]] = []
    off = 0
    while off < len(data):
        if off + 8 > len(data):
            raise DeltaError("truncated block frame header")
        idx, ln = struct.unpack_from("<II", data, off)
        off += 8
        if off + ln > len(data):
            raise DeltaError("truncated block frame body")
        out.append((idx, data[off:off + ln]))
        off += ln
    return out


# ---------------------------------------------------------------- repair engine

def remote_hash_files(paths: list[str], transport, block_size: int = BLOCK_SIZE) -> list[dict]:
    """One SSH invocation: hash all blocks of the given remote files."""
    raw = transport(_hash_script(paths, block_size))
    try:
        infos = json.loads(raw.decode("utf-8"))
        return [
            {"path": str(i["path"]), "size": int(i["size"]), "hashes": [str(h) for h in i["hashes"]]}
            for i in infos
        ]
    except Exception as exc:
        raise DeltaError(f"remote hashing failed ({exc})") from exc


def repair_file(remote_path: str, local_path: str, transport, *,
                remote_info: dict | None = None,
                log=None, progress_cb=None, cancel_check=None,
                block_size: int = BLOCK_SIZE, batch: int = BATCH_BLOCKS) -> int:
    """Verify/repair one local file against the remote original.

    Returns bytes transferred. Raises DeltaError / DeltaCancelled.
    """
    log = log or (lambda s: None)
    if remote_info is None:
        remote_info = remote_hash_files([remote_path], transport, block_size)[0]
    remote_size = remote_info["size"]
    remote_hashes = remote_info["hashes"]
    n_blocks = len(remote_hashes)
    name = os.path.basename(remote_path.replace("\\", "/"))

    missing = not os.path.exists(local_path)
    if missing:
        local_size, local_hashes = -1, []
        log(f"[delta] {name}: missing locally — streaming all {n_blocks} block(s) "
            f"({_hum(remote_size)}) via SSH")
    else:
        local_size, local_hashes = hash_local_blocks(local_path, block_size)

    bad = compute_bad_blocks(remote_hashes, local_hashes)
    need_bytes = sum(min(block_size, remote_size - i * block_size) for i in bad)

    if not bad and local_size == remote_size:
        log(f"[delta] {name}: OK (verified 100%, 0 bytes needed)")
        if progress_cb:
            progress_cb(remote_size, remote_size, name)
        return 0

    if not missing and local_size != remote_size:
        log(f"[delta] {name}: size differs (local {local_size:,} vs remote {remote_size:,})")
    log(f"[delta] {name}: {len(bad)}/{n_blocks} blocks differ "
        f"({_hum(need_bytes)} / {_hum(remote_size)}, "
        f"{(100.0 * need_bytes / remote_size) if remote_size else 0.0:.1f}% to transfer)")

    parent = os.path.dirname(local_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    if missing:
        with open(local_path, "wb"):
            pass

    done = 0
    with open(local_path, "r+b") as lf:
        for start in range(0, len(bad), batch):
            if cancel_check and cancel_check():
                raise DeltaCancelled(local_path)
            chunk = bad[start:start + batch]
            frames = None
            for attempt in range(1, FETCH_RETRIES + 1):
                try:
                    frames = parse_frames(transport(_fetch_script(remote_path, chunk, block_size)))
                    break
                except DeltaError as exc:
                    if attempt == FETCH_RETRIES:
                        raise
                    log(f"[delta] {name}: batch retry {attempt + 1}/{FETCH_RETRIES} after: {exc}")
            got = dict(frames)
            if sorted(got) != sorted(chunk):
                raise DeltaError(f"block fetch returned wrong indexes for {name}: "
                                 f"want {chunk}, got {sorted(got)}")
            for i in chunk:
                lf.seek(i * block_size)
                lf.write(got[i])
                done += len(got[i])
                if progress_cb:
                    progress_cb(done, need_bytes, name)
        lf.truncate(remote_size)

    # verify the patched file before declaring success
    vsize, vhashes = hash_local_blocks(local_path, block_size)
    if vsize != remote_size:
        raise DeltaError(f"post-patch size mismatch for {name}: {vsize} != {remote_size}")
    for i in bad:
        if i >= len(vhashes) or vhashes[i] != remote_hashes[i]:
            raise DeltaError(f"post-patch hash mismatch at block {i} of {name}")
    log(f"[delta] {name}: repaired ({_hum(done)} transferred, verified OK)")
    return done


def repair_paths(remote_path: str, local_path: str, transport, *,
                 is_dir: bool = False,
                 log=None, progress_cb=None, cancel_check=None,
                 block_size: int = BLOCK_SIZE, batch: int = BATCH_BLOCKS) -> dict:
    """Repair a file, or every file under a folder. Returns a summary dict."""
    log = log or (lambda s: None)
    if is_dir:
        raw = transport(_walk_script(remote_path))
        try:
            listing = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise DeltaError(f"remote folder walk failed ({exc})") from exc
        pairs = [
            (str(e["full"]), os.path.join(local_path, *str(e["rel"]).split("/")))
            for e in listing
        ]
        if not pairs:
            log(f"[delta] {remote_path}: remote folder is empty, nothing to verify")
    else:
        pairs = [(remote_path, local_path)]

    if not pairs:
        return {"files": 0, "repaired": 0, "ok": 0, "missing": 0, "bytes": 0}

    infos = remote_hash_files([r for r, _ in pairs], transport, block_size)
    summary = {"files": len(pairs), "repaired": 0, "ok": 0, "missing": 0, "bytes": 0}
    for (rpath, lpath), info in zip(pairs, infos):
        if cancel_check and cancel_check():
            raise DeltaCancelled(lpath)
        was_missing = not os.path.exists(lpath)
        moved = repair_file(
            rpath, lpath, transport, remote_info=info,
            log=log, progress_cb=progress_cb, cancel_check=cancel_check,
            block_size=block_size, batch=batch,
        )
        summary["bytes"] += moved
        if was_missing:
            summary["missing"] += 1
        elif moved:
            summary["repaired"] += 1
        else:
            summary["ok"] += 1
    return summary


def repair_item(ssh_host: str, remote_os_path: str, local_path: str, *,
                remote_os: str = "linux", is_dir: bool = False,
                log=None, progress_cb=None, cancel_check=None,
                block_size: int = BLOCK_SIZE, batch: int = BATCH_BLOCKS) -> dict:
    """Entry point for server.py: build the SSH transport, then repair_paths."""
    py_bin = "python" if remote_os == "windows" else "python3"
    transport = make_ssh_transport(ssh_host, py_bin)
    return repair_paths(
        remote_os_path, local_path, transport, is_dir=is_dir,
        log=log, progress_cb=progress_cb, cancel_check=cancel_check,
        block_size=block_size, batch=batch,
    )


# ---------------------------------------------------------------- local verified copy/repair

def check_local_transfer_safety(src_path: str, dst_path: str, *, is_dir: bool = False) -> None:
    """Catch obvious footguns before writing: recursive copy, OS-on-OS, and insufficient disk space."""
    src_abs = os.path.normcase(os.path.abspath(src_path))
    dst_abs = os.path.normcase(os.path.abspath(dst_path))

    # 1. Same path or copying a folder into itself (infinite recursion)
    if src_abs == dst_abs:
        raise DeltaError(f"source and destination are the same path: {src_path}")
    if is_dir:
        try:
            if os.path.commonpath([src_abs, dst_abs]) == src_abs:
                raise DeltaError(f"refusing to copy a folder into itself: {src_path} -> {dst_path}")
        except ValueError:
            pass  # different drives

    # 2. Protected OS directories / OS-on-OS overwrite (Windows)
    if os.name == "nt":
        sys_drive = os.path.normcase(os.environ.get("SystemDrive", "C:").rstrip("\\") + "\\")
        protected = [
            os.path.join(sys_drive, "windows"),
            os.path.join(sys_drive, "program files"),
            os.path.join(sys_drive, "program files (x86)"),
            os.path.join(sys_drive, "programdata"),
        ]
        for prot in protected:
            if dst_abs == prot or dst_abs.startswith(prot + "\\"):
                raise DeltaError(f"refusing to write into protected OS directory: {dst_path}")
        # OS-on-OS: copying a drive or folder containing a Windows directory onto C:\
        if is_dir and dst_abs == sys_drive and os.path.isdir(os.path.join(src_path, "Windows")):
            raise DeltaError(f"refusing to copy an OS folder/drive onto {sys_drive}: {src_path} -> {dst_path}")

    # 3. Free space check on destination drive for single files (accounting for existing dst size)
    if not is_dir and os.path.isfile(src_path):
        try:
            src_sz = os.path.getsize(src_path)
            existing_dst = os.path.getsize(dst_path) if os.path.isfile(dst_path) else 0
            needed = max(0, src_sz - existing_dst)
            if needed > 0:
                probe = os.path.dirname(os.path.abspath(dst_path))
                while probe and not os.path.exists(probe):
                    parent = os.path.dirname(probe)
                    if parent == probe:
                        break
                    probe = parent
                if probe and os.path.exists(probe):
                    free = shutil.disk_usage(probe).free
                    if free < needed:
                        raise DeltaError(
                            f"not enough free space on destination: need {_hum(needed)}, "
                            f"only {_hum(free)} free"
                        )
        except OSError:
            pass


def _ckpt_path(dst_path: str) -> str:
    return dst_path + ".fastcopy.ckpt"


def _load_ckpt(path: str, src_size: int, src_mtime_ns: int,
               block_size: int, n_blocks: int) -> list[str | None] | None:
    if not os.path.isfile(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            obj = json.load(f)
        if (
            isinstance(obj, dict)
            and obj.get("src_size") == src_size
            and obj.get("src_mtime_ns") == src_mtime_ns
            and obj.get("block_size") == block_size
            and isinstance(obj.get("hashes"), list)
            and len(obj["hashes"]) == n_blocks
        ):
            return obj["hashes"]
    except Exception:
        pass
    return None


def _save_ckpt(path: str, src_size: int, src_mtime_ns: int,
               block_size: int, hashes: list[str | None]) -> None:
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({
                "src_size": src_size,
                "src_mtime_ns": src_mtime_ns,
                "block_size": block_size,
                "hashes": hashes,
            }, f)
        os.replace(tmp, path)
    except OSError:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass


def _wait_if_paused(pause_check, cancel_check, sleep_fn=time.sleep) -> None:
    while pause_check and pause_check():
        if cancel_check and cancel_check():
            raise DeltaCancelled("cancelled while paused")
        sleep_fn(0.2)


def _sleep_cancelable(seconds: float, cancel_check, sleep_fn=time.sleep) -> None:
    if seconds <= 0:
        return
    if sleep_fn is not time.sleep:
        if cancel_check and cancel_check():
            raise DeltaCancelled("cancelled during retry backoff")
        sleep_fn(seconds)
        return
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if cancel_check and cancel_check():
            raise DeltaCancelled("cancelled during retry backoff")
        time.sleep(min(0.2, max(0.0, end - time.monotonic())))


def _read_block_resilient(
    src_path: str, fh_box: list, offset: int, want_len: int, *,
    retries: int, log, cancel_check, pause_check, sleep_fn=time.sleep,
) -> bytes:
    """Read one block from a potentially flaky local/USB drive with reopen + backoff."""
    last_err: Exception | None = None
    for attempt in range(1, max(1, retries) + 1):
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(src_path)
        try:
            if fh_box[0] is None:
                fh_box[0] = open(src_path, "rb")
            fh_box[0].seek(offset)
            data = fh_box[0].read(want_len)
            if len(data) == want_len:
                return data
            last_err = OSError(f"short read at offset {offset:,}: got {len(data)} of {want_len} bytes")
        except OSError as exc:
            last_err = exc
        # Close and force reopen on next attempt (recovers from USB resets/hiccups)
        if fh_box[0] is not None:
            try:
                fh_box[0].close()
            except OSError:
                pass
            fh_box[0] = None
        if attempt >= retries:
            break
        delay = min(5.0, 0.5 * (2 ** (attempt - 1)))
        log(f"[local] read error on {os.path.basename(src_path)} at offset {offset:,} "
            f"(retry {attempt}/{retries} in {delay:.1f}s): {last_err}")
        _sleep_cancelable(delay, cancel_check, sleep_fn)
    raise DeltaError(f"failed reading {src_path} at offset {offset:,} after {retries} attempts: {last_err}")


def local_verified_copy_file(
    src_path: str, dst_path: str, *,
    use_checkpoint: bool = True,
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    block_size: int = BLOCK_SIZE,
    read_retries: int = LOCAL_READ_RETRIES,
    checkpoint_every: int = LOCAL_CHECKPOINT_EVERY,
    sleep_fn=time.sleep,
) -> dict:
    """Block-verified, resumable, retry-hardened local-to-local file copy/repair.

    Reads 4 MiB blocks sequentially from src_path (with automatic reopen + backoff
    on flaky USB/external drives), hashes each block with blake2b, skips blocks
    already matching on dst_path, writes only missing/corrupt blocks, fsyncs, and
    verifies every written block by reading it back from dst_path.

    When use_checkpoint=True (copy mode), saves a .fastcopy.ckpt sidecar every
    64 MiB and on abort so Retry/Resume verifies already-copied blocks on the
    destination drive (fast SSD) and resumes reading the slow source drive right
    where it left off. When use_checkpoint=False (repair mode), ignores any
    sidecar and verifies every block directly against the source.
    """
    log = log or (lambda s: None)
    if not os.path.isfile(src_path):
        raise DeltaError(f"source file not found: {src_path}")
    if os.path.exists(dst_path):
        try:
            if os.path.samefile(src_path, dst_path):
                raise DeltaError(f"source and destination are the same file: {src_path}")
        except OSError:
            pass

    st = os.stat(src_path)
    src_size = st.st_size
    src_mtime_ns = st.st_mtime_ns
    n_blocks = (src_size + block_size - 1) // block_size
    name = os.path.basename(src_path)
    ckpt_file = _ckpt_path(dst_path)

    parent = os.path.dirname(dst_path)
    if parent:
        os.makedirs(parent, exist_ok=True)

    dst_existed = os.path.isfile(dst_path)
    dst_existing_size = os.path.getsize(dst_path) if dst_existed else 0
    hashes: list[str | None] | None = None
    resumed_blocks = 0
    if use_checkpoint and dst_existed:
        hashes = _load_ckpt(ckpt_file, src_size, src_mtime_ns, block_size, n_blocks)
        if hashes is not None:
            resumed_blocks = sum(1 for h in hashes if h is not None)
    if hashes is None:
        hashes = [None] * n_blocks

    mode_tag = "copy" if use_checkpoint else "repair"
    if resumed_blocks:
        log(f"[local:{mode_tag}] {name}: resuming from checkpoint "
            f"({resumed_blocks}/{n_blocks} blocks previously verified, {_hum(src_size)} total)")
    elif dst_existed:
        log(f"[local:{mode_tag}] {name}: verifying existing destination against source "
            f"({n_blocks} blocks, {_hum(src_size)})")
    else:
        log(f"[local:{mode_tag}] {name}: copying {n_blocks} block(s) ({_hum(src_size)}) with block verification")

    fh_box: list = [None]
    written_hashes: dict[int, str] = {}
    bytes_done = 0
    bytes_written = 0
    bytes_skipped = 0
    blocks_written = 0
    blocks_skipped = 0
    blocks_ckpt_skipped = 0
    since_ckpt = 0
    any_verified = resumed_blocks > 0

    open_mode = "r+b" if dst_existed else "w+b"
    try:
        with open(dst_path, open_mode) as dst_f:
            for i in range(n_blocks):
                _wait_if_paused(pause_check, cancel_check, sleep_fn)
                if cancel_check and cancel_check():
                    raise DeltaCancelled(dst_path)

                offset = i * block_size
                want_len = min(block_size, src_size - offset)

                # Fast resume: if checkpoint has this block's hash and dst matches it, skip reading slow src
                if use_checkpoint and hashes[i] is not None and dst_existing_size >= offset + want_len:
                    dst_f.seek(offset)
                    dst_data = dst_f.read(want_len)
                    if len(dst_data) == want_len and block_hash(dst_data) == hashes[i]:
                        blocks_ckpt_skipped += 1
                        bytes_skipped += want_len
                        bytes_done += want_len
                        if progress_cb:
                            progress_cb(bytes_done, src_size, name)
                        continue

                # Read from source with automatic reopen + exponential backoff on USB/IO errors
                src_data = _read_block_resilient(
                    src_path, fh_box, offset, want_len,
                    retries=read_retries, log=log,
                    cancel_check=cancel_check, pause_check=pause_check,
                    sleep_fn=sleep_fn,
                )
                src_h = block_hash(src_data)

                # If destination already has identical bytes at this block, skip writing
                matched_dst = False
                if dst_existing_size >= offset + want_len:
                    dst_f.seek(offset)
                    dst_data = dst_f.read(want_len)
                    if len(dst_data) == want_len and block_hash(dst_data) == src_h:
                        matched_dst = True

                if matched_dst:
                    hashes[i] = src_h
                    any_verified = True
                    blocks_skipped += 1
                    bytes_skipped += want_len
                else:
                    dst_f.seek(offset)
                    dst_f.write(src_data)
                    if offset + want_len > dst_existing_size:
                        dst_existing_size = offset + want_len
                    hashes[i] = src_h
                    written_hashes[i] = src_h
                    any_verified = True
                    blocks_written += 1
                    bytes_written += want_len

                since_ckpt += 1
                bytes_done += want_len
                if progress_cb:
                    progress_cb(bytes_done, src_size, name)

                if since_ckpt >= checkpoint_every:
                    dst_f.flush()
                    if use_checkpoint:
                        _save_ckpt(ckpt_file, src_size, src_mtime_ns, block_size, hashes)
                    since_ckpt = 0

            # Finalize size and flush to disk
            dst_f.truncate(src_size)
            dst_f.flush()
            try:
                os.fsync(dst_f.fileno())
            except OSError:
                pass

            # Post-write read-back verification of every block we wrote to destination
            if written_hashes:
                log(f"[local:{mode_tag}] {name}: verifying {len(written_hashes)} written block(s) on destination ...")
                for i in sorted(written_hashes):
                    if cancel_check and cancel_check():
                        raise DeltaCancelled(dst_path)
                    offset = i * block_size
                    want_len = min(block_size, src_size - offset)
                    dst_f.seek(offset)
                    got = dst_f.read(want_len)
                    if len(got) != want_len or block_hash(got) != written_hashes[i]:
                        raise DeltaError(
                            f"post-write verification failed at block {i} of {name} "
                            f"(destination write mismatch)"
                        )
    except (DeltaCancelled, DeltaError, OSError):
        if use_checkpoint and any_verified:
            _save_ckpt(ckpt_file, src_size, src_mtime_ns, block_size, hashes)
            log(f"[local:{mode_tag}] {name}: saved resume checkpoint ({_hum(bytes_done)} / {_hum(src_size)})")
        raise
    finally:
        if fh_box[0] is not None:
            try:
                fh_box[0].close()
            except OSError:
                pass

    got_sz = os.path.getsize(dst_path)
    if got_sz != src_size:
        raise DeltaError(f"final size mismatch for {name}: got {got_sz:,}, want {src_size:,}")

    # Clean up checkpoint and preserve timestamps (best-effort)
    try:
        if os.path.exists(ckpt_file):
            os.remove(ckpt_file)
    except OSError:
        pass
    try:
        os.utime(dst_path, ns=(st.st_atime_ns, st.st_mtime_ns))
    except OSError:
        pass

    if src_size == 0 and progress_cb:
        progress_cb(0, 0, name)

    if blocks_written == 0:
        log(f"[local:{mode_tag}] {name}: OK (verified 100%, 0 bytes needed)")
    else:
        log(f"[local:{mode_tag}] {name}: verified OK "
            f"({_hum(bytes_written)} written, {_hum(bytes_skipped)} already valid)")

    return {
        "bytes_total": src_size,
        "bytes_written": bytes_written,
        "bytes_skipped": bytes_skipped,
        "blocks_written": blocks_written,
        "blocks_skipped": blocks_skipped + blocks_ckpt_skipped,
        "blocks_ckpt_skipped": blocks_ckpt_skipped,
    }


def local_verified_copy_paths(
    src_path: str, dst_path: str, *,
    is_dir: bool = False,
    use_checkpoint: bool = True,
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    block_size: int = BLOCK_SIZE,
    read_retries: int = LOCAL_READ_RETRIES,
    checkpoint_every: int = LOCAL_CHECKPOINT_EVERY,
    sleep_fn=time.sleep,
) -> dict:
    """Verified local-to-local copy/repair for a single file or an entire folder."""
    log = log or (lambda s: None)
    if is_dir:
        if not os.path.isdir(src_path):
            raise DeltaError(f"source folder not found: {src_path}")
        pairs: list[tuple[str, str, int]] = []
        for dirpath, dirnames, filenames in os.walk(src_path):
            dirnames.sort()
            rel_dir = os.path.relpath(dirpath, src_path)
            target_dir = dst_path if rel_dir == "." else os.path.join(dst_path, rel_dir)
            os.makedirs(target_dir, exist_ok=True)
            for fn in sorted(filenames):
                sp = os.path.join(dirpath, fn)
                dp = os.path.join(target_dir, fn)
                try:
                    sz = os.path.getsize(sp)
                except OSError as exc:
                    raise DeltaError(f"cannot stat {sp}: {exc}") from exc
                pairs.append((sp, dp, sz))
        if not pairs:
            log(f"[local] {src_path}: folder is empty, nothing to copy")
            return {"files": 0, "copied": 0, "repaired": 0, "ok": 0, "bytes": 0, "bytes_written": 0}
    else:
        if not os.path.isfile(src_path):
            raise DeltaError(f"source file not found: {src_path}")
        pairs = [(src_path, dst_path, os.path.getsize(src_path))]

    grand_total = sum(sz for _, _, sz in pairs)
    done_before = 0
    summary = {"files": len(pairs), "copied": 0, "repaired": 0, "ok": 0, "bytes": 0, "bytes_written": 0}

    for sp, dp, sz in pairs:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(dp)
        existed = os.path.isfile(dp)

        def file_pcb(f_done: float, f_total: float, fname: str, _base: int = done_before) -> None:
            if progress_cb:
                progress_cb(_base + f_done, grand_total, fname)

        res = local_verified_copy_file(
            sp, dp,
            use_checkpoint=use_checkpoint,
            log=log, progress_cb=file_pcb,
            cancel_check=cancel_check, pause_check=pause_check,
            block_size=block_size, read_retries=read_retries,
            checkpoint_every=checkpoint_every, sleep_fn=sleep_fn,
        )
        done_before += sz
        summary["bytes"] += res["bytes_total"]
        summary["bytes_written"] += res["bytes_written"]
        if not existed:
            summary["copied"] += 1
        elif res["blocks_written"] > 0:
            summary["repaired"] += 1
        else:
            summary["ok"] += 1
    return summary


# ---------------------------------------------------------------- .torrent SHA-1 repair

def bdecode(data: bytes):
    """Minimal pure-stdlib BitTorrent bencode decoder."""
    n = len(data)

    def _dec(pos: int):
        if pos >= n:
            raise DeltaError("truncated bencode data")
        ch = data[pos:pos + 1]
        if ch == b"i":
            end = data.index(b"e", pos + 1)
            return int(data[pos + 1:end]), end + 1
        if ch == b"l":
            pos += 1
            out = []
            while pos < n and data[pos:pos + 1] != b"e":
                val, pos = _dec(pos)
                out.append(val)
            if pos >= n:
                raise DeltaError("unterminated bencode list")
            return out, pos + 1
        if ch == b"d":
            pos += 1
            out = {}
            while pos < n and data[pos:pos + 1] != b"e":
                k, pos = _dec(pos)
                if not isinstance(k, bytes):
                    raise DeltaError("bencode dict key must be bytes")
                v, pos = _dec(pos)
                out[k] = v
            if pos >= n:
                raise DeltaError("unterminated bencode dict")
            return out, pos + 1
        if b"0" <= ch <= b"9":
            colon = data.index(b":", pos)
            ln = int(data[pos:colon])
            start = colon + 1
            end = start + ln
            if end > n:
                raise DeltaError("truncated bencode byte string")
            return data[start:end], end
        raise DeltaError(f"invalid bencode token {ch!r} at offset {pos}")

    try:
        val, _ = _dec(0)
        return val
    except ValueError as exc:
        raise DeltaError(f"malformed .torrent bencode: {exc}") from exc


def parse_torrent(raw: bytes) -> dict:
    """Parse BitTorrent v1 metadata into piece_length, pieces (list[bytes]), and files."""
    meta = bdecode(raw)
    if not isinstance(meta, dict) or not isinstance(meta.get(b"info"), dict):
        raise DeltaError("invalid .torrent: missing info dictionary")
    info = meta[b"info"]
    piece_len = info.get(b"piece length")
    pieces_raw = info.get(b"pieces")
    if not isinstance(piece_len, int) or piece_len <= 0:
        raise DeltaError("invalid .torrent: missing or bad piece length")
    if not isinstance(pieces_raw, bytes) or len(pieces_raw) == 0 or len(pieces_raw) % 20 != 0:
        raise DeltaError("invalid .torrent: missing or malformed v1 SHA-1 pieces (v2-only torrents not supported)")

    pieces = [pieces_raw[i:i + 20] for i in range(0, len(pieces_raw), 20)]
    name_raw = info.get(b"name.utf-8") or info.get(b"name") or b""
    root_name = name_raw.decode("utf-8", "replace") if isinstance(name_raw, bytes) else str(name_raw)

    files: list[dict] = []
    offset = 0
    if b"files" in info and isinstance(info[b"files"], list):
        is_multi = True
        for entry in info[b"files"]:
            length = int(entry[b"length"])
            parts_raw = entry.get(b"path.utf-8") or entry.get(b"path") or []
            parts = [p.decode("utf-8", "replace") for p in parts_raw]
            attr = entry.get(b"attr", b"")
            is_pad = (isinstance(attr, bytes) and b"p" in attr) or (len(parts) > 0 and parts[0] == ".pad")
            files.append({
                "parts": parts,
                "rel": "/".join(parts),
                "length": length,
                "offset": offset,
                "pad": is_pad,
            })
            offset += length
    elif b"length" in info:
        is_multi = False
        length = int(info[b"length"])
        files.append({
            "parts": [root_name],
            "rel": root_name,
            "length": length,
            "offset": 0,
            "pad": False,
        })
        offset = length
    else:
        raise DeltaError("invalid .torrent: neither 'length' nor 'files' in info")

    expected_pieces = (offset + piece_len - 1) // piece_len if offset > 0 else 0
    if expected_pieces != len(pieces):
        raise DeltaError(
            f"invalid .torrent: piece count mismatch ({len(pieces)} hashes vs {expected_pieces} expected for {offset:,} bytes)"
        )
    return {
        "name": root_name,
        "is_multi": is_multi,
        "piece_length": piece_len,
        "pieces": pieces,
        "files": files,
        "total_size": offset,
    }


def _piece_segments(files: list[dict], piece_start: int, piece_end: int) -> list[tuple[dict, int, int]]:
    """Return [(file_entry, file_offset, length), ...] covered by [piece_start, piece_end)."""
    segs = []
    for f in files:
        f_start = f["offset"]
        f_end = f_start + f["length"]
        if f_end <= piece_start:
            continue
        if f_start >= piece_end:
            break
        ov_start = max(piece_start, f_start)
        ov_end = min(piece_end, f_end)
        segs.append((f, ov_start - f_start, ov_end - ov_start))
    return segs


def _hash_piece_from_paths(
    segs: list[tuple[dict, int, int]], path_map: dict[int, str], *,
    chunk_size: int = BLOCK_SIZE,
) -> bytes | None:
    """Hash one torrent piece from local files (returns None if any segment is missing/short)."""
    h = hashlib.sha1()
    for f, f_off, length in segs:
        if f["pad"]:
            rem = length
            zeros = b"\x00" * min(rem, chunk_size)
            while rem > 0:
                take = min(rem, len(zeros))
                h.update(zeros[:take])
                rem -= take
            continue
        p = path_map.get(f["offset"])
        if not p or not os.path.isfile(p):
            return None
        try:
            if os.path.getsize(p) < f_off + length:
                return None
            with open(p, "rb") as fh:
                fh.seek(f_off)
                rem = length
                while rem > 0:
                    b = fh.read(min(rem, chunk_size))
                    if not b:
                        return None
                    h.update(b)
                    rem -= len(b)
        except OSError:
            return None
    return h.digest()


def _read_piece_resilient_verified(
    segs: list[tuple[dict, int, int]],
    src_map: dict[int, str],
    expected_sha1: bytes,
    piece_idx: int, *,
    chunk_size: int = BLOCK_SIZE,
    read_retries: int = LOCAL_READ_RETRIES,
    log=None, cancel_check=None, pause_check=None, sleep_fn=time.sleep,
) -> list[tuple[dict, int, bytearray]]:
    """Read all segments of one piece from source, retrying on I/O errors OR silent SHA-1 corruption."""
    log = log or (lambda s: None)
    for verify_attempt in range(1, max(1, min(read_retries, 5)) + 1):
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(f"piece {piece_idx}")
        h = hashlib.sha1()
        buffers: list[tuple[dict, int, bytearray]] = []
        for f, f_off, length in segs:
            if f["pad"]:
                rem = length
                zeros = b"\x00" * min(rem, chunk_size)
                while rem > 0:
                    take = min(rem, len(zeros))
                    h.update(zeros[:take])
                    rem -= take
                continue
            sp = src_map.get(f["offset"])
            if not sp or not os.path.isfile(sp):
                raise DeltaError(f"source file missing for piece {piece_idx}: {f['rel']}")
            buf = bytearray()
            fh_box: list = [None]
            try:
                cur_off = f_off
                rem = length
                while rem > 0:
                    take = min(rem, chunk_size)
                    blk = _read_block_resilient(
                        sp, fh_box, cur_off, take,
                        retries=read_retries, log=log,
                        cancel_check=cancel_check, pause_check=pause_check,
                        sleep_fn=sleep_fn,
                    )
                    h.update(blk)
                    buf.extend(blk)
                    cur_off += take
                    rem -= take
            finally:
                if fh_box[0] is not None:
                    try:
                        fh_box[0].close()
                    except OSError:
                        pass
            buffers.append((f, f_off, buf))
        if h.digest() == expected_sha1:
            return buffers
        log(f"[torrent] piece {piece_idx}: source read SHA-1 mismatch "
            f"(silent read error, retry {verify_attempt}/5)")
        _sleep_cancelable(1.0, cancel_check, sleep_fn)
    raise DeltaError(
        f"piece {piece_idx}: source data failed .torrent SHA-1 check after 5 attempts "
        f"(source file itself may be corrupt or not match this .torrent)"
    )


def torrent_repair_local(
    torrent_bytes: bytes,
    src_path: str,
    dst_path: str, *,
    is_dir: bool = False,
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    chunk_size: int = BLOCK_SIZE,
    read_retries: int = LOCAL_READ_RETRIES,
    sleep_fn=time.sleep,
) -> dict:
    """Repair a local destination using SHA-1 piece hashes from a .torrent file.

    Phase 1: Hash ONLY the fast destination (C:) against the .torrent SHA-1 pieces
             — zero bytes read from the slow source drive (E:)!
    Phase 2: Read ONLY the bad/missing pieces from source (E:) with retry + SHA-1
             verification, patch destination (C:) in place, fsync, and re-verify on C:.
    """
    log = log or (lambda s: None)
    t = parse_torrent(torrent_bytes)
    piece_len = t["piece_length"]
    pieces = t["pieces"]
    n_pieces = len(pieces)
    files = t["files"]
    total_size = t["total_size"]

    # Map torrent files -> (src_map, dst_map) keyed by torrent byte offset
    src_map: dict[int, str] = {}
    dst_map: dict[int, str] = {}
    target_offsets: set[int] = set()

    if not t["is_multi"]:
        if is_dir:
            # User selected a folder containing the single torrent file
            sp = os.path.join(src_path, t["name"])
            dp = os.path.join(dst_path, t["name"])
        else:
            sp = src_path
            dp = dst_path
        if not os.path.isfile(sp):
            raise DeltaError(f"source file not found: {sp}")
        if os.path.exists(dp):
            try:
                if os.path.samefile(sp, dp):
                    raise DeltaError(f"source and destination are the same file: {sp}")
            except OSError:
                pass
        if os.path.getsize(sp) != files[0]["length"]:
            raise DeltaError(
                f"source file size ({os.path.getsize(sp):,}) does not match .torrent "
                f"({files[0]['length']:,} bytes)"
            )
        src_map[0] = sp
        dst_map[0] = dp
        target_offsets.add(0)
    else:
        if is_dir:
            for f in files:
                if f["pad"]:
                    continue
                sp = os.path.join(src_path, *f["parts"])
                dp = os.path.join(dst_path, *f["parts"])
                src_map[f["offset"]] = sp
                dst_map[f["offset"]] = dp
                target_offsets.add(f["offset"])
        else:
            # User selected a single file from a multi-file torrent
            if not os.path.isfile(src_path):
                raise DeltaError(f"source file not found: {src_path}")
            sel_name = os.path.basename(src_path)
            sel_size = os.path.getsize(src_path)
            match = None
            for f in files:
                if not f["pad"] and f["parts"][-1] == sel_name and f["length"] == sel_size:
                    match = f
                    break
            if match is None:
                for f in files:
                    if not f["pad"] and f["length"] == sel_size:
                        match = f
                        break
            if match is None:
                raise DeltaError(
                    f"could not match {sel_name!r} ({sel_size:,} bytes) to any file in .torrent"
                )
            # Infer root directories from matched file's relative depth
            depth = len(match["parts"]) - 1
            src_root = os.path.dirname(src_path)
            dst_root = os.path.dirname(dst_path)
            for _ in range(depth):
                src_root = os.path.dirname(src_root)
                dst_root = os.path.dirname(dst_root)
            for f in files:
                if f["pad"]:
                    continue
                if f["offset"] == match["offset"]:
                    src_map[f["offset"]] = src_path
                    dst_map[f["offset"]] = dst_path
                else:
                    src_map[f["offset"]] = os.path.join(src_root, *f["parts"])
                    dst_map[f["offset"]] = os.path.join(dst_root, *f["parts"])
            target_offsets.add(match["offset"])

    # Determine which pieces overlap our target file(s)
    relevant_pieces: list[int] = []
    for p_idx in range(n_pieces):
        p_start = p_idx * piece_len
        p_end = min(total_size, p_start + piece_len)
        segs = _piece_segments(files, p_start, p_end)
        if any(f["offset"] in target_offsets for f, _, _ in segs):
            relevant_pieces.append(p_idx)

    log(f"[torrent] loaded {t['name']!r}: {len(relevant_pieces)}/{n_pieces} pieces "
        f"({piece_len // (1024 * 1024) or piece_len} {'MiB' if piece_len >= 1024 * 1024 else 'B'} each) — "
        f"scanning destination (0 reads from source) ...")

    # Phase 1: Scan ONLY destination against .torrent SHA-1 hashes
    bad_pieces: list[int] = []
    scanned_bytes = 0
    scan_total = sum(min(piece_len, total_size - p * piece_len) for p in relevant_pieces)
    for p_idx in relevant_pieces:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(dst_path)
        p_start = p_idx * piece_len
        p_end = min(total_size, p_start + piece_len)
        segs = _piece_segments(files, p_start, p_end)
        # For boundary pieces in single-file-from-multi-file mode, neighbor files may exist on src or dst
        check_map = dict(dst_map)
        for f, _, _ in segs:
            if not f["pad"] and f["offset"] not in target_offsets:
                if not os.path.isfile(check_map.get(f["offset"], "")):
                    check_map[f["offset"]] = src_map.get(f["offset"], "")
        got_sha1 = _hash_piece_from_paths(segs, check_map, chunk_size=chunk_size)
        if got_sha1 != pieces[p_idx]:
            bad_pieces.append(p_idx)
        scanned_bytes += (p_end - p_start)
        if progress_cb:
            progress_cb(scanned_bytes, scan_total, f"[SHA-1 scan] {t['name']}")

    # Check if any target file has wrong trailing size even when all pieces matched
    for off in target_offsets:
        dp = dst_map[off]
        want_len = next(f["length"] for f in files if f["offset"] == off)
        if os.path.isfile(dp) and os.path.getsize(dp) > want_len:
            with open(dp, "r+b") as df:
                df.truncate(want_len)
            log(f"[torrent] truncated extra trailing bytes on {os.path.basename(dp)} to {want_len:,} bytes")

    if not bad_pieces:
        log(f"[torrent] {t['name']}: ALL {len(relevant_pieces)} pieces verified OK via .torrent SHA-1 (0 bytes read from source!)")
        return {
            "pieces_total": len(relevant_pieces),
            "pieces_ok": len(relevant_pieces),
            "pieces_repaired": 0,
            "bytes_written": 0,
        }

    bad_bytes = sum(min(piece_len, total_size - p * piece_len) for p in bad_pieces)
    log(f"[torrent] {len(relevant_pieces) - len(bad_pieces)}/{len(relevant_pieces)} pieces OK — "
        f"patching ONLY {len(bad_pieces)} bad piece(s) ({_hum(bad_bytes)}) from source ...")

    # Ensure destination files exist and parent dirs are created
    for off in target_offsets:
        dp = dst_map[off]
        parent = os.path.dirname(dp)
        if parent:
            os.makedirs(parent, exist_ok=True)
        if not os.path.exists(dp):
            with open(dp, "wb"):
                pass

    # Phase 2: Read ONLY bad pieces from source (with SHA-1 verification), patch destination in place
    repaired_bytes = 0
    written_bytes = 0
    for p_idx in bad_pieces:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(dst_path)
        p_start = p_idx * piece_len
        p_end = min(total_size, p_start + piece_len)
        segs = _piece_segments(files, p_start, p_end)

        buffers = _read_piece_resilient_verified(
            segs, src_map, pieces[p_idx], p_idx,
            chunk_size=chunk_size, read_retries=read_retries,
            log=log, cancel_check=cancel_check, pause_check=pause_check,
            sleep_fn=sleep_fn,
        )

        # Write only segments belonging to our target file(s)
        for f, f_off, buf in buffers:
            if f["offset"] not in target_offsets:
                continue
            dp = dst_map[f["offset"]]
            with open(dp, "r+b") as df:
                df.seek(f_off)
                df.write(buf)
                df.flush()
                try:
                    os.fsync(df.fileno())
                except OSError:
                    pass
            written_bytes += len(buf)

        # Verify patched piece on destination
        verify_map = dict(dst_map)
        for f, _, _ in segs:
            if not f["pad"] and f["offset"] not in target_offsets:
                if not os.path.isfile(verify_map.get(f["offset"], "")):
                    verify_map[f["offset"]] = src_map.get(f["offset"], "")
        post_sha1 = _hash_piece_from_paths(segs, verify_map, chunk_size=chunk_size)
        if post_sha1 != pieces[p_idx]:
            raise DeltaError(
                f"post-patch SHA-1 verification failed on piece {p_idx} (destination disk write mismatch)"
            )

        repaired_bytes += (p_end - p_start)
        if progress_cb:
            progress_cb(repaired_bytes, bad_bytes, f"[patching piece {p_idx}] {t['name']}")

    # Final exact-size check & truncate on all target destination files
    for off in target_offsets:
        dp = dst_map[off]
        want_len = next(f["length"] for f in files if f["offset"] == off)
        with open(dp, "r+b") as df:
            df.truncate(want_len)
            df.flush()
            try:
                os.fsync(df.fileno())
            except OSError:
                pass
        if os.path.getsize(dp) != want_len:
            raise DeltaError(f"final size mismatch on {dp}: got {os.path.getsize(dp):,}, want {want_len:,}")

    log(f"[torrent] {t['name']}: repaired & verified 100% OK "
        f"({len(bad_pieces)}/{len(relevant_pieces)} pieces / {_hum(written_bytes)} written from source)")
    return {
        "pieces_total": len(relevant_pieces),
        "pieces_ok": len(relevant_pieces) - len(bad_pieces),
        "pieces_repaired": len(bad_pieces),
        "bytes_written": written_bytes,
    }


def torrent_verify_local(
    torrent_bytes: bytes,
    target_path: str, *,
    is_dir: bool = False,
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    chunk_size: int = BLOCK_SIZE,
    sleep_fn=time.sleep,
) -> dict:
    """Verify a local file or folder against a .torrent file's SHA-1 piece hashes (read-only)."""
    log = log or (lambda s: None)
    t = parse_torrent(torrent_bytes)
    piece_len = t["piece_length"]
    pieces = t["pieces"]
    n_pieces = len(pieces)
    files = t["files"]
    total_size = t["total_size"]

    path_map: dict[int, str] = {}
    target_offsets: set[int] = set()

    if not t["is_multi"]:
        tp = os.path.join(target_path, t["name"]) if is_dir else target_path
        if not os.path.isfile(tp):
            raise DeltaError(f"file not found: {tp}")
        path_map[0] = tp
        target_offsets.add(0)
    else:
        if is_dir:
            for f in files:
                if f["pad"]:
                    continue
                path_map[f["offset"]] = os.path.join(target_path, *f["parts"])
                target_offsets.add(f["offset"])
        else:
            if not os.path.isfile(target_path):
                raise DeltaError(f"file not found: {target_path}")
            sel_name = os.path.basename(target_path)
            sel_size = os.path.getsize(target_path)
            match = next(
                (f for f in files if not f["pad"] and f["parts"][-1] == sel_name and f["length"] == sel_size),
                None,
            ) or next(
                (f for f in files if not f["pad"] and f["length"] == sel_size),
                None,
            )
            if match is None:
                raise DeltaError(f"could not match {sel_name!r} ({sel_size:,} bytes) to any file in .torrent")
            depth = len(match["parts"]) - 1
            root = os.path.dirname(target_path)
            for _ in range(depth):
                root = os.path.dirname(root)
            for f in files:
                if f["pad"]:
                    continue
                path_map[f["offset"]] = target_path if f["offset"] == match["offset"] else os.path.join(root, *f["parts"])
            target_offsets.add(match["offset"])

    relevant = [
        p for p in range(n_pieces)
        if any(
            f["offset"] in target_offsets
            for f, _, _ in _piece_segments(files, p * piece_len, min(total_size, (p + 1) * piece_len))
        )
    ]
    log(f"[verify:torrent] checking {len(relevant)} piece(s) of {t['name']!r} ...")

    bad: list[int] = []
    scanned = 0
    scan_total = sum(min(piece_len, total_size - p * piece_len) for p in relevant)
    for p_idx in relevant:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(target_path)
        p_start = p_idx * piece_len
        p_end = min(total_size, p_start + piece_len)
        segs = _piece_segments(files, p_start, p_end)
        if _hash_piece_from_paths(segs, path_map, chunk_size=chunk_size) != pieces[p_idx]:
            bad.append(p_idx)
        scanned += (p_end - p_start)
        if progress_cb:
            progress_cb(scanned, scan_total, f"[verify] {t['name']}")

    if bad:
        preview = ", ".join(str(x) for x in bad[:20]) + (" ..." if len(bad) > 20 else "")
        log(f"[verify:torrent] FAILED: {len(bad)}/{len(relevant)} bad/missing piece(s) (indexes: {preview})")
    else:
        log(f"[verify:torrent] OK: all {len(relevant)} piece(s) verified 100%")
    return {
        "kind": "torrent",
        "total": len(relevant),
        "ok": len(relevant) - len(bad),
        "bad": len(bad),
        "missing": 0,
        "bad_items": [f"piece {p}" for p in bad[:50]],
    }


# ---------------------------------------------------------------- SFV / MD5 / SHA checksum files

CHECKSUM_EXTS = {
    ".sfv": "crc32",
    ".md5": "md5",
    ".md5sum": "md5",
    ".sha1": "sha1",
    ".sha1sum": "sha1",
    ".sha256": "sha256",
    ".sha256sum": "sha256",
    ".sha512": "sha512",
    ".sha512sum": "sha512",
    ".b2": "blake2b",
    ".b2sum": "blake2b",
}

_LEN_TO_ALGO = {
    8: "crc32",
    32: "md5",
    40: "sha1",
    64: "sha256",
    128: "sha512",
}

_BSD_RE = re.compile(
    r"^(MD5|SHA1|SHA-1|SHA256|SHA-256|SHA512|SHA-512|BLAKE2B|CRC32)\s*\((.+)\)\s*=\s*([0-9a-fA-F]{8,128})$"
)
_HASH_FIRST_RE = re.compile(r"^([0-9a-fA-F]{8,128})[ \t]+[*]?(.+)$")
_SFV_RE = re.compile(r"^(.+?)[ \t]+([0-9a-fA-F]{8,128})$")


def _norm_algo(name: str) -> str:
    n = name.lower().replace("-", "")
    return n if n in ("crc32", "md5", "sha1", "sha256", "sha512", "blake2b") else ""


def detect_manifest_kind(raw: bytes, filename: str = "") -> str:
    """Return 'torrent' or 'checksum' based on filename/content."""
    ext = os.path.splitext(filename.lower())[1]
    if ext == ".torrent":
        return "torrent"
    if raw[:1] == b"d" and b"4:info" in raw[:4096]:
        return "torrent"
    return "checksum"


def parse_checksum_file(raw: bytes, filename: str = "") -> list[dict]:
    """Parse SFV, MD5, SHA1, SHA256, SHA512, or BLAKE2b checksum files.

    Returns list of {'path': str (forward-slash relative), 'algo': str, 'hash': str (lower hex)}.
    """
    ext = os.path.splitext(filename.lower())[1]
    hint_algo = CHECKSUM_EXTS.get(ext, "")
    # Decode UTF-8 (with BOM support), falling back to latin-1 for older scene SFVs
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")

    entries: list[dict] = []
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(";") or line.startswith("#"):
            continue
        # 1. BSD format: SHA256 (file.bin) = <hex>
        m = _BSD_RE.match(line)
        if m:
            algo = _norm_algo(m.group(1))
            rel = m.group(2).strip().replace("\\", "/")
            digest = m.group(3).lower()
            if algo and rel:
                entries.append({"path": rel, "algo": algo, "hash": digest})
            continue

        # 2. SFV format (filename first, 8-hex CRC32 last) — prefer when .sfv extension
        if hint_algo == "crc32":
            m = _SFV_RE.match(line)
            if m and len(m.group(2)) == 8:
                rel = m.group(1).strip().replace("\\", "/")
                entries.append({"path": rel, "algo": "crc32", "hash": m.group(2).lower()})
                continue

        # 3. GNU/standard format: <hex> [*]<filename>
        m = _HASH_FIRST_RE.match(line)
        if m:
            digest = m.group(1).lower()
            rel = m.group(2).strip().replace("\\", "/")
            algo = hint_algo if (hint_algo and len(digest) in _LEN_TO_ALGO) else _LEN_TO_ALGO.get(len(digest), "")
            if algo and rel:
                entries.append({"path": rel, "algo": algo, "hash": digest})
                continue

        # 4. Fallback filename-first (SFV in a .txt file or reverse format)
        m = _SFV_RE.match(line)
        if m:
            rel = m.group(1).strip().replace("\\", "/")
            digest = m.group(2).lower()
            algo = hint_algo if (hint_algo and len(digest) in _LEN_TO_ALGO) else _LEN_TO_ALGO.get(len(digest), "")
            if algo and rel:
                entries.append({"path": rel, "algo": algo, "hash": digest})
                continue

    if not entries:
        raise DeltaError(f"no valid checksum entries found in {filename or 'checksum file'}")
    return entries


def hash_file_algo(
    path: str, algo: str, *,
    chunk_size: int = BLOCK_SIZE,
    cancel_check=None, pause_check=None,
    progress_cb=None, sleep_fn=time.sleep,
) -> str:
    """Compute hex digest of a local file using crc32/md5/sha1/sha256/sha512/blake2b."""
    if algo == "crc32":
        crc = 0
        done = 0
        with open(path, "rb") as f:
            while True:
                _wait_if_paused(pause_check, cancel_check, sleep_fn)
                if cancel_check and cancel_check():
                    raise DeltaCancelled(path)
                b = f.read(chunk_size)
                if not b:
                    break
                crc = zlib.crc32(b, crc)
                done += len(b)
                if progress_cb:
                    progress_cb(done)
        return f"{crc & 0xffffffff:08x}"

    h = hashlib.new(algo)
    done = 0
    with open(path, "rb") as f:
        while True:
            _wait_if_paused(pause_check, cancel_check, sleep_fn)
            if cancel_check and cancel_check():
                raise DeltaCancelled(path)
            b = f.read(chunk_size)
            if not b:
                break
            h.update(b)
            done += len(b)
            if progress_cb:
                progress_cb(done)
    return h.hexdigest().lower()


def _resolve_checksum_entry(root_path: str, is_dir: bool, rel: str) -> str:
    """Resolve a checksum entry's relative path against a selected file or directory."""
    rel_clean = rel.lstrip("/\\").replace("\\", "/")
    parts = [p for p in rel_clean.split("/") if p and p != "."]
    if not is_dir:
        # User selected a single file: if basename matches, map directly to it
        if parts and os.path.basename(root_path).lower() == parts[-1].lower():
            return root_path
        return os.path.join(os.path.dirname(root_path), *parts)
    direct = os.path.join(root_path, *parts)
    if os.path.exists(direct):
        return direct
    # If manifest entries include the root folder name as a leading component, strip it
    if len(parts) > 1 and parts[0].lower() == os.path.basename(root_path).lower():
        stripped = os.path.join(root_path, *parts[1:])
        if os.path.exists(stripped):
            return stripped
    return direct


def discover_inline_checksums(root_path: str, is_dir: bool) -> list[tuple[str, list[dict]]]:
    """Find inline .sfv/.md5/.sha1/.sha256/.sha512 files inside root_path (including subfolders).

    Returns [(base_dir_for_entries, parsed_entries), ...].
    """
    search_dir = root_path if is_dir else os.path.dirname(root_path)
    if not os.path.isdir(search_dir):
        return []
    found: list[tuple[str, list[dict]]] = []
    target_base = os.path.basename(root_path).lower() if not is_dir else None

    walk_iter = os.walk(search_dir) if is_dir else [(search_dir, [], os.listdir(search_dir))]
    for dirpath, dirnames, filenames in walk_iter:
        if is_dir:
            dirnames.sort()
        for fn in sorted(filenames):
            ext = os.path.splitext(fn.lower())[1]
            if ext not in CHECKSUM_EXTS:
                continue
            full = os.path.join(dirpath, fn)
            if not os.path.isfile(full):
                continue
            try:
                with open(full, "rb") as f:
                    raw = f.read(16 * 1024 * 1024)
                entries = parse_checksum_file(raw, fn)
            except Exception:
                continue
            if target_base is not None:
                entries = [
                    e for e in entries
                    if os.path.basename(e["path"]).lower() == target_base
                ]
            if entries:
                found.append((dirpath, entries))
    return found


def _build_checksum_plan(
    root_path: str, is_dir: bool,
    manifest_bytes: bytes | None, manifest_name: str,
) -> list[dict]:
    """Build flat list of {'rel', 'path', 'algo', 'hash'} from explicit or inline checksum files."""
    plan: list[dict] = []
    if manifest_bytes is not None:
        entries = parse_checksum_file(manifest_bytes, manifest_name)
        if not is_dir:
            sel_base = os.path.basename(root_path).lower()
            matched = [e for e in entries if os.path.basename(e["path"]).lower() == sel_base]
            if matched:
                entries = matched
        for e in entries:
            full = _resolve_checksum_entry(root_path, is_dir, e["path"])
            plan.append({"rel": e["path"], "path": full, "algo": e["algo"], "hash": e["hash"]})
        return plan

    # Auto-discover inline checksum files in root_path and subfolders
    discovered = discover_inline_checksums(root_path, is_dir)
    if not discovered:
        raise DeltaError(
            f"no inline checksum files (.sfv/.md5/.sha1/.sha256/.sha512) found in {root_path}"
        )
    seen: set[str] = set()
    for base_dir, entries in discovered:
        for e in entries:
            full = _resolve_checksum_entry(base_dir, True, e["path"])
            key = os.path.normcase(os.path.abspath(full))
            if key in seen:
                continue
            seen.add(key)
            rel_disp = os.path.relpath(full, root_path if is_dir else os.path.dirname(root_path)).replace("\\", "/")
            plan.append({"rel": rel_disp, "path": full, "algo": e["algo"], "hash": e["hash"]})
    return plan


def checksum_verify_local(
    target_path: str, *,
    is_dir: bool = False,
    manifest_bytes: bytes | None = None,
    manifest_name: str = "",
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    chunk_size: int = BLOCK_SIZE,
    sleep_fn=time.sleep,
) -> dict:
    """Verify local file(s) against an explicit or inline SFV/MD5/SHA checksum file."""
    log = log or (lambda s: None)
    plan = _build_checksum_plan(target_path, is_dir, manifest_bytes, manifest_name)
    total_bytes = sum(os.path.getsize(it["path"]) for it in plan if os.path.isfile(it["path"]))
    log(f"[verify] checking {len(plan)} file(s) ({_hum(total_bytes)}) "
        f"using {manifest_name or 'inline checksum file(s)'} ...")

    ok_count = 0
    bad_items: list[str] = []
    missing_items: list[str] = []
    done_before = 0

    for it in plan:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(it["path"])
        p = it["path"]
        if not os.path.isfile(p):
            missing_items.append(it["rel"])
            log(f"[verify] MISSING: {it['rel']}")
            continue
        sz = os.path.getsize(p)

        def fcb(f_done: int, _base: int = done_before, _name: str = it["rel"]) -> None:
            if progress_cb:
                progress_cb(_base + f_done, total_bytes, f"[verify] {_name}")

        got = hash_file_algo(
            p, it["algo"], chunk_size=chunk_size,
            cancel_check=cancel_check, pause_check=pause_check,
            progress_cb=fcb, sleep_fn=sleep_fn,
        )
        done_before += sz
        if got == it["hash"]:
            ok_count += 1
        else:
            bad_items.append(it["rel"])
            log(f"[verify] CORRUPT ({it['algo'].upper()} mismatch): {it['rel']} "
                f"(got {got}, want {it['hash']})")

    if bad_items or missing_items:
        log(f"[verify] FAILED: {ok_count}/{len(plan)} OK, {len(bad_items)} corrupt, {len(missing_items)} missing")
    else:
        log(f"[verify] OK: all {ok_count}/{len(plan)} file(s) verified 100%")
    return {
        "kind": "checksum",
        "total": len(plan),
        "ok": ok_count,
        "bad": len(bad_items),
        "missing": len(missing_items),
        "bad_items": bad_items + [f"MISSING: {m}" for m in missing_items],
    }


def checksum_repair_local(
    src_path: str, dst_path: str, *,
    is_dir: bool = False,
    manifest_bytes: bytes | None = None,
    manifest_name: str = "",
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    block_size: int = BLOCK_SIZE,
    read_retries: int = LOCAL_READ_RETRIES,
    sleep_fn=time.sleep,
) -> dict:
    """Repair a local destination using an explicit or inline SFV/MD5/SHA checksum file.

    Phase 1: Hash destination files on fast C: against the checksum file (0 reads from slow E:).
    Phase 2: Copy/repair ONLY missing or corrupt files from E: -> C:, then verify their checksum!
    """
    log = log or (lambda s: None)
    # Build plan from explicit manifest (or inline checksums on src/dst)
    if manifest_bytes is not None:
        src_plan = _build_checksum_plan(src_path, is_dir, manifest_bytes, manifest_name)
        dst_plan = _build_checksum_plan(dst_path, is_dir, manifest_bytes, manifest_name)
        pairs = [
            {"rel": s["rel"], "src": s["path"], "dst": d["path"], "algo": s["algo"], "hash": s["hash"]}
            for s, d in zip(src_plan, dst_plan)
        ]
    else:
        # Prefer inline checksums on dst (avoids touching E: if already copied), else src
        try:
            dst_plan = _build_checksum_plan(dst_path, is_dir, None, "")
            pairs = [
                {
                    "rel": d["rel"],
                    "src": _resolve_checksum_entry(src_path, is_dir, d["rel"]),
                    "dst": d["path"],
                    "algo": d["algo"],
                    "hash": d["hash"],
                }
                for d in dst_plan
            ]
        except DeltaError:
            src_plan = _build_checksum_plan(src_path, is_dir, None, "")
            pairs = [
                {
                    "rel": s["rel"],
                    "src": s["path"],
                    "dst": _resolve_checksum_entry(dst_path, is_dir, s["rel"]),
                    "algo": s["algo"],
                    "hash": s["hash"],
                }
                for s in src_plan
            ]

    scan_total = sum(os.path.getsize(p["dst"]) for p in pairs if os.path.isfile(p["dst"]))
    log(f"[checksum] loaded {len(pairs)} file(s) from {manifest_name or 'inline checksums'} — "
        f"scanning destination first (0 reads from source) ...")

    # Phase 1: Hash ONLY destination files
    to_repair: list[dict] = []
    ok_count = 0
    done_before = 0
    for p in pairs:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(p["dst"])
        if not os.path.isfile(p["dst"]):
            to_repair.append(p)
            continue
        sz = os.path.getsize(p["dst"])

        def fcb(f_done: int, _base: int = done_before, _name: str = p["rel"]) -> None:
            if progress_cb:
                progress_cb(_base + f_done, scan_total, f"[checksum scan] {_name}")

        got = hash_file_algo(
            p["dst"], p["algo"], chunk_size=block_size,
            cancel_check=cancel_check, pause_check=pause_check,
            progress_cb=fcb, sleep_fn=sleep_fn,
        )
        done_before += sz
        if got == p["hash"]:
            ok_count += 1
        else:
            log(f"[checksum] bad destination file: {p['rel']} ({p['algo'].upper()} mismatch)")
            to_repair.append(p)

    if not to_repair:
        log(f"[checksum] ALL {ok_count}/{len(pairs)} file(s) verified OK on destination (0 bytes read from source!)")
        return {"files": len(pairs), "ok": ok_count, "repaired": 0, "bytes_written": 0}

    log(f"[checksum] {ok_count}/{len(pairs)} OK — copying/repairing ONLY {len(to_repair)} bad/missing file(s) from source ...")

    # Phase 2: Repair ONLY bad/missing files from source and verify each against manifest checksum
    total_written = 0
    repair_total = sum(os.path.getsize(p["src"]) for p in to_repair if os.path.isfile(p["src"]))
    rep_done = 0
    for p in to_repair:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(p["dst"])
        if not os.path.isfile(p["src"]):
            raise DeltaError(f"source file missing: {p['src']}")
        src_sz = os.path.getsize(p["src"])

        def rpcb(f_done: float, f_total: float, fname: str, _base: int = rep_done) -> None:
            if progress_cb:
                progress_cb(_base + f_done, repair_total, f"[repair] {fname}")

        res = local_verified_copy_file(
            p["src"], p["dst"],
            use_checkpoint=True,
            log=log, progress_cb=rpcb,
            cancel_check=cancel_check, pause_check=pause_check,
            block_size=block_size, read_retries=read_retries,
            sleep_fn=sleep_fn,
        )
        total_written += res["bytes_written"]
        rep_done += src_sz

        # Verify repaired destination file against manifest checksum
        got = hash_file_algo(
            p["dst"], p["algo"], chunk_size=block_size,
            cancel_check=cancel_check, pause_check=pause_check,
            sleep_fn=sleep_fn,
        )
        if got != p["hash"]:
            raise DeltaError(
                f"repaired file {p['rel']} still fails {p['algo'].upper()} check "
                f"(got {got}, want {p['hash']}) — source file may be corrupt"
            )

    log(f"[checksum] done: {len(pairs)}/{len(pairs)} verified OK "
        f"({len(to_repair)} repaired, {_hum(total_written)} written from source)")
    return {
        "files": len(pairs),
        "ok": ok_count,
        "repaired": len(to_repair),
        "bytes_written": total_written,
    }

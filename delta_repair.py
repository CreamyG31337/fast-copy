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
import stat
import struct
import subprocess
import threading
import time
import zlib
from collections import OrderedDict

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


class DeltaUnrelated(DeltaError):
    """The existing destination does not look like a copy of the source at all.

    Raised before anything is written, so a same-named but unrelated file (a
    system DLL, someone else's save game, ...) is never overwritten silently.
    Re-run with force=True to overwrite anyway.
    """


# ---------------------------------------------------------------- damage map

_MAP_CHARS = {
    "unknown": ".", "ok": "o", "bad": "x", "missing": "m", "fixing": "r",
    "fixed": "R", "copied": "c", "unverifiable": "?",
}
_MAP_PRIORITY = "xrmR?co."  # what a display cell shows when it holds several states


class DamageMap:
    """Thread-safe per-unit (block/piece/file) state map for live display.

    Units are downsampled to at most `max_cells` display cells; a cell shows the
    most important state among its units (a single bad block keeps its cell red).
    """

    def __init__(self, max_cells: int = 512):
        self._lock = threading.Lock()
        self.max_cells = max_cells
        self.begin("", 0)

    def begin(self, title: str, n_units: int, unit_bytes: int = 0) -> None:
        n = max(0, int(n_units))
        cells = min(n, self.max_cells)
        counts = []
        for c in range(cells):
            lo = -(-c * n // cells)
            hi = -(-(c + 1) * n // cells)
            counts.append({ord("."): hi - lo})
        with self._lock:
            self.title = str(title)
            self.n = n
            self.unit_bytes = int(unit_bytes or 0)
            self.units = bytearray(b"." * n)
            self.cells = cells
            self.counts = counts
            self.totals = {ord("."): n} if n else {}

    def set(self, i: int, state: str) -> None:
        code = ord(_MAP_CHARS.get(state, "."))
        with self._lock:
            if not 0 <= i < self.n:
                return
            old = self.units[i]
            if old == code:
                return
            self.units[i] = code
            d = self.counts[i * self.cells // self.n]
            d[old] = d.get(old, 0) - 1
            d[code] = d.get(code, 0) + 1
            self.totals[old] = self.totals.get(old, 0) - 1
            self.totals[code] = self.totals.get(code, 0) + 1

    def set_many(self, indexes, state: str) -> None:
        for i in indexes:
            self.set(i, state)

    def snapshot(self) -> dict | None:
        with self._lock:
            if not self.n:
                return None
            out = []
            for d in self.counts:
                for ch in _MAP_PRIORITY:
                    if d.get(ord(ch)):
                        out.append(ch)
                        break
                else:
                    out.append(".")
            return {
                "title": self.title, "n": self.n, "unitBytes": self.unit_bytes,
                "cells": "".join(out),
                "totals": {chr(k): v for k, v in self.totals.items() if v > 0},
            }


class _NullMap:
    def begin(self, *a, **k):
        pass

    def set(self, *a, **k):
        pass

    def set_many(self, *a, **k):
        pass


_NULL_MAP = _NullMap()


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
                block_size: int = BLOCK_SIZE, batch: int = BATCH_BLOCKS,
                force: bool = False, map_cb=None, verify_after: bool = False) -> int:
    """Verify/repair one local file against the remote original.

    Returns bytes transferred. Raises DeltaError / DeltaCancelled.
    """
    log = log or (lambda s: None)
    dmap = map_cb or _NULL_MAP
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
    bad_set = set(bad)
    dmap.begin(name, n_blocks, block_size)
    for i in range(n_blocks):
        dmap.set(i, ("missing" if missing or i >= len(local_hashes) else "bad") if i in bad_set else "ok")

    comparable = min(n_blocks, len(local_hashes))
    if (not missing and not force and comparable >= 4
            and all(i in bad_set for i in range(comparable))
            and _has_nonzero_data(local_path)):
        raise DeltaUnrelated(
            f"{local_path} does not look like a copy of {remote_path} "
            f"(0/{comparable} blocks match) — refusing to overwrite it. "
            f"Re-run with force if you really want to replace it."
        )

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
            dmap.set_many(chunk, "fixing")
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
                dmap.set(i, "copied" if missing or i >= len(local_hashes) else "fixed")
                done += len(got[i])
                if progress_cb:
                    progress_cb(done, need_bytes, name)
        lf.truncate(remote_size)

    # verify the patched file before declaring success
    vsize, vhashes = hash_local_blocks(local_path, block_size)
    if vsize != remote_size:
        raise DeltaError(f"post-patch size mismatch for {name}: {vsize} != {remote_size}")
    for i in (range(n_blocks) if verify_after else bad):
        if i >= len(vhashes) or vhashes[i] != remote_hashes[i]:
            dmap.set(i, "bad")
            raise DeltaError(f"post-patch hash mismatch at block {i} of {name}")
    log(f"[delta] {name}: repaired ({_hum(done)} transferred, verified OK)")
    return done


def repair_paths(remote_path: str, local_path: str, transport, *,
                 is_dir: bool = False,
                 log=None, progress_cb=None, cancel_check=None,
                 block_size: int = BLOCK_SIZE, batch: int = BATCH_BLOCKS,
                 force: bool = False, map_cb=None, verify_after: bool = False) -> dict:
    """Repair a file, or every file under a folder. Returns a summary dict."""
    log = log or (lambda s: None)
    if is_dir:
        raw = transport(_walk_script(remote_path))
        try:
            listing = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise DeltaError(f"remote folder walk failed ({exc})") from exc
        pairs = []
        for e in listing:
            lp = os.path.join(local_path, *clean_rel_parts(str(e["rel"]).split("/"), what="remote listing"))
            if not _is_inside(lp, local_path):
                raise DeltaError(f"remote path escapes destination: {e['rel']!r}")
            pairs.append((str(e["full"]), lp))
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
            block_size=block_size, batch=batch, force=force, map_cb=map_cb,
            verify_after=verify_after,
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
                block_size: int = BLOCK_SIZE, batch: int = BATCH_BLOCKS,
                force: bool = False, map_cb=None, verify_after: bool = False) -> dict:
    """Entry point for server.py: build the SSH transport, then repair_paths."""
    py_bin = "python" if remote_os == "windows" else "python3"
    transport = make_ssh_transport(ssh_host, py_bin)
    return repair_paths(
        remote_os_path, local_path, transport, is_dir=is_dir,
        log=log, progress_cb=progress_cb, cancel_check=cancel_check,
        block_size=block_size, batch=batch, force=force, map_cb=map_cb,
        verify_after=verify_after,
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

    # 2. Protected OS directories / OS-on-OS overwrite (Windows). Any drive that
    #    holds a Windows install (\Windows\System32) is protected, not just C:.
    if os.name == "nt":
        for prot in _protected_dirs(dst_abs):
            if dst_abs == prot or dst_abs.startswith(prot + "\\"):
                raise DeltaError(f"refusing to write into protected OS directory: {dst_path}")
        dst_drive = os.path.normcase(os.path.splitdrive(dst_abs)[0] + "\\")
        # OS-on-OS: copying a drive or folder that contains a Windows install onto a drive root
        if is_dir and dst_abs == dst_drive and os.path.isdir(os.path.join(src_path, "Windows")):
            raise DeltaError(f"refusing to copy an OS folder/drive onto {dst_drive}: {src_path} -> {dst_path}")

    # 3. Free space for single files (cheap: two stats). Folders are checked by the
    #    copy itself once it has walked the tree, so queueing never blocks on a walk.
    if not is_dir and os.path.isfile(src_path):
        try:
            src_sz = os.path.getsize(src_path)
            existing_dst = os.path.getsize(dst_path) if os.path.isfile(dst_path) else 0
            require_free_space(dst_path, src_sz - existing_dst)
        except OSError:
            pass


def _protected_dirs(path_abs: str) -> list[str]:
    """normcase'd OS dirs on the drive of `path_abs` (if that drive holds Windows) and the system drive."""
    out: list[str] = []
    drives = {os.path.normcase(os.environ.get("SystemDrive", "C:").rstrip("\\") + "\\")}
    d = os.path.normcase(os.path.splitdrive(path_abs)[0] + "\\")
    if d and d != "\\" and os.path.isdir(os.path.join(d, "Windows", "System32")):
        drives.add(d)
    for drv in drives:
        for sub in ("windows", "program files", "program files (x86)", "programdata",
                    "$recycle.bin", "system volume information", "recovery", "boot", "efi"):
            out.append(os.path.join(drv, sub))
    return out


def require_free_space(dst_path: str, needed: int) -> None:
    """Raise DeltaError if the volume holding dst_path has less than `needed` bytes free.

    Never blocks on unknowns: if free space cannot be determined (network share,
    permission error) the check is skipped rather than refusing the job.
    """
    if needed <= 0:
        return
    probe = os.path.abspath(dst_path)
    while probe and not os.path.exists(probe):
        parent = os.path.dirname(probe)
        if parent == probe:
            return
        probe = parent
    try:
        free = shutil.disk_usage(probe).free
    except OSError:
        return
    if free < needed:
        raise DeltaError(
            f"not enough free space on destination: need {_hum(needed)} more, "
            f"only {_hum(free)} free on {os.path.splitdrive(probe)[0] or probe}"
        )


RISKY_EXTS = {
    ".exe", ".dll", ".sys", ".drv", ".msi", ".msp", ".bat", ".cmd", ".ps1", ".vbs",
    ".efi", ".ocx", ".cpl", ".scr", ".com", ".lnk", ".reg", ".inf", ".cat", ".mui",
}
_FILE_ATTRIBUTE_HIDDEN = 0x2
_FILE_ATTRIBUTE_SYSTEM = 0x4


def transfer_warnings(src_path: str, dst_path: str, *, is_dir: bool = False, mode: str = "copy") -> list[str]:
    """Cheap pre-flight heuristics for actions a user should confirm (never walks a tree).

    Returns human-readable warnings; an empty list means nothing looks unusual.
    """
    warns: list[str] = []
    dst_abs = os.path.abspath(dst_path)
    parent = os.path.dirname(dst_abs)
    if os.path.dirname(parent) == parent:
        warns.append(f"writes directly into the root of drive {parent}")
    prof = os.environ.get("USERPROFILE") or os.path.expanduser("~")
    if prof:
        pn = os.path.normcase(os.path.abspath(prof))
        dn = os.path.normcase(dst_abs)
        if os.path.normcase(parent) == pn:
            warns.append(f"writes directly into your user profile folder ({prof})")
        elif ((dn.startswith(os.path.join(pn, "appdata") + os.sep) or dn == os.path.join(pn, "appdata"))
              and not dn.startswith(os.path.join(pn, "appdata", "local", "temp") + os.sep)):
            warns.append("writes inside AppData (program settings/data), not a normal files folder")
    drive = os.path.splitdrive(dst_abs)[0] + "\\"
    sys_drive = os.environ.get("SystemDrive", "C:").rstrip("\\") + "\\"
    if (os.name == "nt" and os.path.normcase(drive) != os.path.normcase(sys_drive)
            and os.path.isdir(os.path.join(drive, "Windows", "System32"))):
        warns.append(f"drive {drive} contains another Windows installation")

    def file_checks(src_f: str, dst_f: str, label: str) -> None:
        try:
            st = os.stat(dst_f)
        except OSError:
            return
        attrs = getattr(st, "st_file_attributes", 0)
        if attrs & _FILE_ATTRIBUTE_SYSTEM:
            warns.append(f"{label} is marked as a Windows SYSTEM file")
        elif attrs & _FILE_ATTRIBUTE_HIDDEN:
            warns.append(f"{label} is a hidden file")
        ext = os.path.splitext(dst_f)[1].lower()
        if ext in RISKY_EXTS:
            warns.append(f"{label} is a program/system-type file ({ext}) and will be modified in place")
        try:
            s = os.path.getsize(src_f)
        except OSError:
            return
        d = st.st_size
        if d > s and d - s > max(1024 * 1024, s // 100):
            warns.append(
                f"{label} ({d:,} bytes) is LARGER than the source ({s:,} bytes) and would be truncated — "
                f"is it really the same file?"
            )

    if not is_dir:
        file_checks(src_path, dst_path, f"existing destination {os.path.basename(dst_path)!r}")
    elif os.path.isdir(dst_path) and os.path.isdir(src_path):
        if os.path.isdir(os.path.join(dst_path, "Windows", "System32")) or os.path.isdir(os.path.join(dst_path, "System32")):
            warns.append(f"destination folder {dst_path} looks like a Windows system folder")
        risky = 0
        try:
            with os.scandir(src_path) as it:
                for n, e in enumerate(it):
                    if n >= 2000:
                        break
                    if e.is_file() and os.path.splitext(e.name)[1].lower() in RISKY_EXTS \
                            and os.path.isfile(os.path.join(dst_path, e.name)):
                        risky += 1
        except OSError:
            pass
        if risky:
            warns.append(f"{risky} existing program/system-type file(s) in {dst_path} will be verified/overwritten in place")
    return warns


_WIN_RESERVED = re.compile(r"^(con|prn|aux|nul|com[0-9]|lpt[0-9])(\..*)?$", re.IGNORECASE)


def clean_rel_parts(parts, *, what: str = "manifest") -> list[str]:
    """Validate path components from an untrusted manifest (.torrent/.sfv/listing).

    Drops empty/'.' parts and a leading drive letter (absolute paths are treated
    as relative so they can be matched loosely); rejects '..', drive/stream
    colons, embedded separators, NULs and Windows device names.
    """
    out: list[str] = []
    for p in parts:
        p = str(p)
        if p in ("", "."):
            continue
        if not out and re.fullmatch(r"[A-Za-z]:", p):
            continue
        if (p == ".." or ":" in p or "/" in p or "\\" in p or "\x00" in p
                or _WIN_RESERVED.match(p.rstrip(" ."))):
            raise DeltaError(f"unsafe path in {what}: {'/'.join(str(x) for x in parts)!r}")
        out.append(p)
    if not out:
        raise DeltaError(f"empty path in {what}")
    return out


def _is_inside(path: str, root: str) -> bool:
    p = os.path.normcase(os.path.abspath(path))
    r = os.path.normcase(os.path.abspath(root))
    return p == r or p.startswith(r.rstrip("\\/") + os.sep)


def _has_nonzero_data(path: str, samples: int = 8, chunk: int = 64 * 1024) -> bool:
    """True if the file holds real data (not an all-zero preallocated placeholder)."""
    try:
        size = os.path.getsize(path)
        if size == 0:
            return False
        with open(path, "rb") as f:
            for k in range(samples):
                f.seek((size - 1) * k // max(1, samples - 1))
                if f.read(chunk).strip(b"\x00"):
                    return True
    except OSError:
        return True  # unknown: assume real data (safer)
    return False


def _destination_unrelated(src_path: str, dst_path: str, src_size: int, dst_size: int,
                           block_size: int, samples: int = 16) -> bool:
    """Sample blocks on both sides; True if NONE match and the destination holds real data."""
    comparable = min(src_size, dst_size) // block_size
    if comparable < 4:
        return False
    idxs = sorted({comparable * k // samples for k in range(samples)})
    try:
        with open(src_path, "rb") as sf, open(dst_path, "rb") as df:
            for i in idxs:
                sf.seek(i * block_size)
                df.seek(i * block_size)
                if sf.read(block_size) == df.read(block_size):
                    return False
    except OSError:
        return False  # flaky source: let the real copy deal with it
    return _has_nonzero_data(dst_path)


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
    force: bool = False,
    map_cb=None,
    block_hook=None,
    verify_after: bool = False,
) -> dict:
    """Block-verified, resumable, retry-hardened local-to-local file copy/repair.

    block_hook(data) is called with every block of the final file contents in
    order, so callers can compute a whole-file checksum without a second read.
    Unless force=True, refuses (DeltaUnrelated) to overwrite an existing
    destination whose sampled blocks share nothing with the source.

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
    orig_dst_size = dst_existing_size
    if (dst_existed and not force and dst_existing_size > 0
            and not os.path.isfile(ckpt_file)
            and _destination_unrelated(src_path, dst_path, src_size, dst_existing_size, block_size)):
        raise DeltaUnrelated(
            f"{dst_path} does not look like a copy of {src_path} (none of the sampled blocks match) "
            f"— refusing to overwrite it. Re-run with force if you really want to replace it."
        )
    dmap = map_cb or _NULL_MAP
    dmap.begin(name, n_blocks, block_size)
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
                        if block_hook:
                            block_hook(dst_data)
                        dmap.set(i, "ok")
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
                if block_hook:
                    block_hook(src_data)

                # If destination already has identical bytes at this block, skip writing
                matched_dst = False
                if dst_existing_size >= offset + want_len:
                    dst_f.seek(offset)
                    dst_data = dst_f.read(want_len)
                    if len(dst_data) == want_len and block_hash(dst_data) == src_h:
                        matched_dst = True

                if matched_dst:
                    dmap.set(i, "ok")
                    hashes[i] = src_h
                    any_verified = True
                    blocks_skipped += 1
                    bytes_skipped += want_len
                else:
                    dmap.set(i, "fixed" if offset < orig_dst_size else "copied")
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
                        dmap.set(i, "bad")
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

    if verify_after and n_blocks:
        # Paranoid mode: re-read the WHOLE destination and check every block against
        # the source hashes (not just the blocks written in this run).
        log(f"[local:{mode_tag}] {name}: verify-after — re-reading all {n_blocks} block(s) on destination ...")
        with open(dst_path, "rb") as vf:
            for i in range(n_blocks):
                if cancel_check and cancel_check():
                    raise DeltaCancelled(dst_path)
                data = vf.read(block_size)
                if hashes[i] is None or block_hash(data) != hashes[i]:
                    dmap.set(i, "bad")
                    raise DeltaError(f"verify-after failed at block {i} of {name} (destination differs from source)")
                if progress_cb:
                    progress_cb(min(src_size, (i + 1) * block_size), src_size, f"[verify-after] {name}")
        log(f"[local:{mode_tag}] {name}: verify-after OK (100% of destination re-read)")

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
    force: bool = False,
    map_cb=None,
    verify_after: bool = False,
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
    # Free-space pre-flight: only bytes beyond what already exists on the destination
    # count (an in-place repair of an existing copy needs ~0 extra space).
    needed = 0
    for _, dp, sz in pairs:
        try:
            needed += max(0, sz - (os.path.getsize(dp) if os.path.isfile(dp) else 0))
        except OSError:
            needed += sz
    require_free_space(dst_path, needed)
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
            force=force, map_cb=map_cb, verify_after=verify_after,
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


# ---------------------------------------------------------------- loose layout matching

def resolve_layout(sel: str, is_dir: bool, entries: list[dict], *,
                   name_hint: str = "", what: str = "manifest") -> dict:
    """Work out where a manifest's files live relative to what the user selected.

    `entries` are [{'parts': [...], 'size': int | None}] relative paths from a
    .torrent / checksum file. The user may have selected:
      * the manifest's root folder itself                  (same)
      * the folder that CONTAINS the root folder           (child: sel/<root>)
      * a subfolder INSIDE the root, or one file in it     (inside: an ancestor of sel)
    and the manifest itself may carry extra leading folders (absolute paths,
    a wrapper folder). Candidates are scored by how many entries exist on disk
    (with matching size when known) and the best one wins.

    Returns {'root', 'strip', 'scope': [(entry_index, rel_parts_from_sel)], 'score', 'desc'}.
    rel_parts_from_sel is [] when sel itself is the (single) file.
    """
    n = len(entries)
    if n == 0:
        raise DeltaError(f"{what} lists no files")

    if not is_dir:
        base = os.path.basename(sel).lower()
        try:
            size = os.path.getsize(sel)
        except OSError:
            size = None
        cands = [i for i, e in enumerate(entries) if e["parts"][-1].lower() == base]
        how = "name"
        if not cands and size is not None:
            cands = [i for i, e in enumerate(entries) if e.get("size") is not None and e["size"] == size]
            how = "size"
        if not cands and n == 1:
            cands, how = [0], "only entry"
        if not cands:
            raise DeltaError(f"could not match {os.path.basename(sel)!r} to any file in {what}")
        sel_parents = [p.lower() for p in os.path.abspath(sel).replace("/", "\\").split("\\")[:-1]][::-1]

        def fscore(i):
            e = entries[i]
            par = [p.lower() for p in e["parts"][:-1]][::-1]
            s = 0
            for a, b in zip(par, sel_parents):
                if a != b:
                    break
                s += 1
            return (1 if size is not None and e.get("size") == size else 0, s)

        best = max(cands, key=fscore)
        root = sel
        for _ in range(len(entries[best]["parts"])):
            root = os.path.dirname(root)
        return {"root": root, "strip": 0, "scope": [(best, [])], "score": 1,
                "desc": f"matched {os.path.basename(sel)!r} to {'/'.join(entries[best]['parts'])!r} by {how}"}

    dirs = [e["parts"][:-1] for e in entries]
    common: list[str] = []
    if all(dirs):
        for comps in zip(*dirs):
            if len({c.lower() for c in comps}) == 1:
                common.append(comps[0])
            else:
                break
    max_strip = min(len(common), 6)
    max_depth = max(len(e["parts"]) for e in entries) - 1
    children: list[str] = []
    try:
        with os.scandir(sel) as it:
            children = sorted(e.name for e in it if e.is_dir())[:20]
    except OSError:
        pass

    def exists_score(path: str, size) -> int:
        try:
            st = os.stat(path)
        except OSError:
            return 0
        if not stat.S_ISREG(st.st_mode):
            return 0
        return 2 if size is None or st.st_size == size else 1

    cands = []  # (priority, root, strip, prefix, child)
    for j in range(max_strip + 1):
        cands.append((0, sel, j, [], []))
        if name_hint:
            cands.append((1, os.path.join(sel, name_hint), j, [], [name_hint]))
        anc, prefix = sel, []
        for _ in range(max(0, max_depth - j)):
            parent = os.path.dirname(anc)
            if parent == anc:
                break
            prefix = [os.path.basename(anc)] + prefix
            anc = parent
            cands.append((2, anc, j, list(prefix), []))
        if j == 0:
            for c in children:
                if not name_hint or c.lower() != name_hint.lower():
                    cands.append((3, os.path.join(sel, c), j, [], [c]))
    cands.sort(key=lambda c: (c[0], c[2]))

    def scope_of(strip: int, prefix: list[str], child: list[str]):
        out = []
        pl = [p.lower() for p in prefix]
        for i, e in enumerate(entries):
            parts = e["parts"][strip:]
            if prefix:
                if len(parts) <= len(prefix) or [p.lower() for p in parts[:len(prefix)]] != pl:
                    continue
                out.append((i, parts[len(prefix):]))
            else:
                out.append((i, child + parts))
        return out

    best = None
    for pri, root, strip, prefix, child in cands:
        scope = scope_of(strip, prefix, child)
        if not scope:
            continue
        sample = scope if len(scope) <= 200 else [scope[len(scope) * k // 200] for k in range(200)]
        score = sum(exists_score(os.path.join(root, *entries[i]["parts"][strip:]), entries[i].get("size"))
                    for i, _ in sample)
        key = (score, -pri, -strip)
        if best is None or key > best[0]:
            best = (key, root, strip, prefix, child, scope)
        if score == 2 * len(sample) and pri <= 1:
            break

    if best is None or best[0][0] == 0:
        # nothing found on disk (e.g. a fresh destination): if the manifest's first
        # folder is the selected folder's own name, the selection IS that folder
        selname = os.path.basename(os.path.abspath(sel)).lower()
        if any(len(e["parts"]) > 1 and e["parts"][0].lower() == selname for e in entries):
            prefix = [os.path.basename(os.path.abspath(sel))]
            return {"root": os.path.dirname(os.path.abspath(sel)), "strip": 0, "score": 0,
                    "scope": scope_of(0, prefix, []), "desc": "no files found yet; selection is the manifest's root folder"}
        return {"root": sel, "strip": 0, "score": 0, "scope": scope_of(0, [], []),
                "desc": "no files found yet; mapping manifest paths directly under the selection"}

    (score, npri, nstrip), root, strip, prefix, child, scope = best
    kind = {0: "selection is the root", 1: f"inside subfolder {child[0]!r}" if child else "",
            2: f"selection is inside the manifest's folder ({'/'.join(prefix)})",
            3: f"inside subfolder {child[0]!r}" if child else ""}[-npri]
    if strip:
        kind += f", ignoring {strip} leading folder(s) in the manifest"
    return {"root": root, "strip": strip, "scope": scope, "score": score,
            "desc": f"{len(scope)}/{n} file(s) in scope ({kind})"}


# ---------------------------------------------------------------- .torrent SHA-1 repair

def bdecode(data: bytes):
    """Minimal pure-stdlib BitTorrent bencode decoder."""
    n = len(data)

    def _dec(pos: int, depth: int = 0):
        if depth > 64:
            raise DeltaError("bencode nested too deeply")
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
                val, pos = _dec(pos, depth + 1)
                out.append(val)
            if pos >= n:
                raise DeltaError("unterminated bencode list")
            return out, pos + 1
        if ch == b"d":
            pos += 1
            out = {}
            while pos < n and data[pos:pos + 1] != b"e":
                k, pos = _dec(pos, depth + 1)
                if not isinstance(k, bytes):
                    raise DeltaError("bencode dict key must be bytes")
                v, pos = _dec(pos, depth + 1)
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
    """Parse BitTorrent v1 metadata into piece_length, pieces (list[bytes]), and files.

    Every path component is validated (no '..', drive letters, device names), so
    a hostile .torrent cannot point writes outside the destination.
    """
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
        if root_name:
            root_name = clean_rel_parts([root_name], what=".torrent name")[0]
        for entry in info[b"files"]:
            length = int(entry[b"length"])
            if length < 0:
                raise DeltaError("invalid .torrent: negative file length")
            parts_raw = entry.get(b"path.utf-8") or entry.get(b"path") or []
            parts = [p.decode("utf-8", "replace") for p in parts_raw]
            attr = entry.get(b"attr", b"")
            is_pad = (isinstance(attr, bytes) and b"p" in attr) or (len(parts) > 0 and parts[0] == ".pad")
            if not is_pad:
                parts = clean_rel_parts(parts, what=".torrent")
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
        root_name = clean_rel_parts([root_name], what=".torrent name")[0]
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
        "name": root_name or "torrent",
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


class _ReadCache:
    """Keeps recently used files open so hashing many small pieces is not open()-bound."""

    def __init__(self, max_open: int = 32):
        self._fh: OrderedDict = OrderedDict()
        self._sz: dict[str, int | None] = {}
        self.max_open = max_open

    def size(self, p: str | None) -> int | None:
        if not p:
            return None
        if p not in self._sz:
            try:
                self._sz[p] = os.path.getsize(p) if os.path.isfile(p) else None
            except OSError:
                self._sz[p] = None
        return self._sz[p]

    def read(self, p: str, off: int, n: int) -> bytes:
        fh = self._fh.get(p)
        if fh is None:
            fh = open(p, "rb")
            self._fh[p] = fh
            if len(self._fh) > self.max_open:
                self._fh.popitem(last=False)[1].close()
        else:
            self._fh.move_to_end(p)
        fh.seek(off)
        return fh.read(n)

    def forget(self, p: str) -> None:
        self._sz.pop(p, None)
        fh = self._fh.pop(p, None)
        if fh is not None:
            fh.close()

    def close(self) -> None:
        for fh in self._fh.values():
            try:
                fh.close()
            except OSError:
                pass
        self._fh.clear()
        self._sz.clear()


def _piece_status(segs, path_for: dict[int, str], scope: set[int], expected: bytes,
                  cache: _ReadCache, chunk_size: int = BLOCK_SIZE) -> str:
    """'ok' | 'bad' (a target segment is wrong/missing) | 'unverifiable' (a neighbour file is missing)."""
    h = hashlib.sha1()
    missing_scope = missing_other = False
    for f, f_off, length in segs:
        if f["pad"]:
            rem = length
            zeros = b"\x00" * min(rem, chunk_size)
            while rem > 0:
                take = min(rem, len(zeros))
                h.update(zeros[:take])
                rem -= take
            continue
        p = path_for.get(f["offset"])
        sz = cache.size(p)
        ok = sz is not None and sz >= f_off + length
        if ok:
            try:
                rem, cur = length, f_off
                while rem > 0:
                    b = cache.read(p, cur, min(rem, chunk_size))
                    if not b:
                        ok = False
                        break
                    h.update(b)
                    cur += len(b)
                    rem -= len(b)
            except OSError:
                ok = False
        if not ok:
            if f["offset"] in scope:
                missing_scope = True
            else:
                missing_other = True
    if missing_scope:
        return "bad"
    if missing_other:
        return "unverifiable"
    return "ok" if h.digest() == expected else "bad"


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
            buffers.append((f, f_off, _read_range_resilient(
                sp, f_off, length, chunk_size=chunk_size, read_retries=read_retries,
                log=log, cancel_check=cancel_check, pause_check=pause_check, sleep_fn=sleep_fn,
                hasher=h)))
        if h.digest() == expected_sha1:
            return buffers
        log(f"[torrent] piece {piece_idx}: source read SHA-1 mismatch "
            f"(silent read error, retry {verify_attempt}/5)")
        _sleep_cancelable(1.0, cancel_check, sleep_fn)
    raise DeltaError(
        f"piece {piece_idx}: source data failed .torrent SHA-1 check after 5 attempts "
        f"(source file itself may be corrupt or not match this .torrent)"
    )


def _read_range_resilient(path: str, off: int, length: int, *, chunk_size: int, read_retries: int,
                          log, cancel_check, pause_check, sleep_fn, hasher=None) -> bytearray:
    buf = bytearray()
    fh_box: list = [None]
    try:
        cur, rem = off, length
        while rem > 0:
            take = min(rem, chunk_size)
            blk = _read_block_resilient(
                path, fh_box, cur, take, retries=read_retries, log=log,
                cancel_check=cancel_check, pause_check=pause_check, sleep_fn=sleep_fn,
            )
            if hasher is not None:
                hasher.update(blk)
            buf.extend(blk)
            cur += take
            rem -= take
    finally:
        if fh_box[0] is not None:
            try:
                fh_box[0].close()
            except OSError:
                pass
    return buf


def _torrent_plan(t: dict, sel: str, is_dir: bool, log) -> dict:
    """Resolve which torrent files the selection covers, and where neighbours live."""
    files = t["files"]
    real = [f for f in files if not f["pad"]]
    entries = [{"parts": f["parts"], "size": f["length"]} for f in real]
    lay = resolve_layout(sel, is_dir, entries, name_hint=t["name"] if t["is_multi"] else "", what=".torrent")
    scope: dict[int, list[str]] = {real[i]["offset"]: rel for i, rel in lay["scope"]}
    if not t["is_multi"] and is_dir and lay["score"] == 0:
        # single-file torrent, renamed on disk: accept a unique same-sized file in the folder
        want = files[0]["length"]
        try:
            hits = [e.name for e in os.scandir(sel) if e.is_file() and e.stat().st_size == want]
        except OSError:
            hits = []
        if len(hits) == 1:
            scope = {0: [hits[0]]}
            lay["desc"] = f"matched renamed file {hits[0]!r} by size"
    log(f"[layout] {t['name']!r}: {lay['desc']}")
    neighbours = {
        f["offset"]: os.path.join(lay["root"], *f["parts"][lay["strip"]:])
        for f in real if f["offset"] not in scope
    }
    return {"scope": scope, "neighbours": neighbours, "layout": lay, "real": real}


def _scope_paths(item: str, scope: dict[int, list[str]]) -> dict[int, str]:
    out = {}
    for off, rel in scope.items():
        p = os.path.join(item, *rel) if rel else item
        if not _is_inside(p, item):
            raise DeltaError(f"manifest path escapes the selection: {'/'.join(rel)!r}")
        out[off] = p
    return out


def _relevant_pieces(t: dict, scope_offsets) -> list[int]:
    pl = t["piece_length"]
    rel: set[int] = set()
    for f in t["files"]:
        if f["offset"] in scope_offsets and f["length"] > 0 and not f["pad"]:
            rel.update(range(f["offset"] // pl, (f["offset"] + f["length"] - 1) // pl + 1))
    return sorted(rel)


def torrent_verify_local(
    torrent_bytes: bytes,
    target_path: str, *,
    is_dir: bool = False,
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    chunk_size: int = BLOCK_SIZE,
    sleep_fn=time.sleep,
    map_cb=None,
) -> dict:
    """Verify a local file or folder against a .torrent file's SHA-1 piece hashes (read-only)."""
    log = log or (lambda s: None)
    dmap = map_cb or _NULL_MAP
    t = parse_torrent(torrent_bytes)
    piece_len, pieces, files, total_size = t["piece_length"], t["pieces"], t["files"], t["total_size"]
    plan = _torrent_plan(t, target_path, is_dir, log)
    scope = set(plan["scope"])
    path_map = {**plan["neighbours"], **_scope_paths(target_path, plan["scope"])}
    missing = [f["rel"] for f in plan["real"] if f["offset"] in scope and not os.path.isfile(path_map[f["offset"]])]
    relevant = _relevant_pieces(t, scope)
    log(f"[verify:torrent] checking {len(relevant)} piece(s) of {t['name']!r} ...")
    dmap.begin(t["name"], len(relevant), piece_len)

    bad: list[int] = []
    unverifiable = 0
    scanned = 0
    scan_total = sum(min(piece_len, total_size - p * piece_len) for p in relevant)
    cache = _ReadCache()
    try:
        for k, p_idx in enumerate(relevant):
            _wait_if_paused(pause_check, cancel_check, sleep_fn)
            if cancel_check and cancel_check():
                raise DeltaCancelled(target_path)
            p_start = p_idx * piece_len
            p_end = min(total_size, p_start + piece_len)
            st = _piece_status(_piece_segments(files, p_start, p_end), path_map, scope,
                               pieces[p_idx], cache, chunk_size)
            dmap.set(k, st)
            if st == "bad":
                bad.append(p_idx)
            elif st == "unverifiable":
                unverifiable += 1
            scanned += (p_end - p_start)
            if progress_cb:
                progress_cb(scanned, scan_total, f"[verify] {t['name']}")
    finally:
        cache.close()

    for m in missing[:20]:
        log(f"[verify:torrent] MISSING: {m}")
    if unverifiable:
        log(f"[verify:torrent] {unverifiable} boundary piece(s) could not be checked "
            f"(they span files that are not present)")
    if bad:
        preview = ", ".join(str(x) for x in bad[:20]) + (" ..." if len(bad) > 20 else "")
        log(f"[verify:torrent] FAILED: {len(bad)}/{len(relevant)} bad/missing piece(s) (indexes: {preview})")
    else:
        log(f"[verify:torrent] OK: all {len(relevant) - unverifiable} checkable piece(s) verified 100%")
    return {
        "kind": "torrent",
        "total": len(relevant),
        "ok": len(relevant) - len(bad) - unverifiable,
        "bad": len(bad),
        "missing": len(missing),
        "unverifiable": unverifiable,
        "bad_items": [f"piece {p}" for p in bad[:50]] + [f"MISSING: {m}" for m in missing[:50]],
    }


def torrent_repair_local(
    torrent_bytes: bytes,
    src_path: str,
    dst_path: str, *,
    is_dir: bool = False,
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    chunk_size: int = BLOCK_SIZE,
    read_retries: int = LOCAL_READ_RETRIES,
    sleep_fn=time.sleep,
    force: bool = False,
    map_cb=None,
    verify_after: bool = False,
) -> dict:
    """Repair a local destination using SHA-1 piece hashes from a .torrent file.

    Phase 1: Hash ONLY the fast destination (C:) against the .torrent SHA-1 pieces
             — zero bytes read from the slow source drive (E:)!
    Phase 2: Read ONLY the bad/missing pieces from source (E:) with retry + SHA-1
             verification, patch destination (C:) in place, fsync, and re-verify on C:.
    """
    log = log or (lambda s: None)
    dmap = map_cb or _NULL_MAP
    t = parse_torrent(torrent_bytes)
    piece_len, pieces, files, total_size = t["piece_length"], t["pieces"], t["files"], t["total_size"]

    # Layout is resolved on the SOURCE (where the files exist); the destination mirrors it.
    plan = _torrent_plan(t, src_path, is_dir, log)
    scope = set(plan["scope"])
    src_scope = _scope_paths(src_path, plan["scope"])
    dst_map = _scope_paths(dst_path, plan["scope"])
    src_map = {**plan["neighbours"], **src_scope}
    lengths = {f["offset"]: f["length"] for f in plan["real"]}

    present = [off for off in scope if os.path.isfile(src_scope[off])]
    if not present:
        raise DeltaError(f"none of the files in {t['name']!r} were found under {src_path}")
    for off in present:
        if os.path.getsize(src_scope[off]) != lengths[off]:
            raise DeltaError(
                f"source file {src_scope[off]} ({os.path.getsize(src_scope[off]):,} bytes) does not match "
                f".torrent ({lengths[off]:,} bytes)"
            )
        dp = dst_map[off]
        if os.path.exists(dp):
            try:
                if os.path.samefile(src_scope[off], dp):
                    raise DeltaError(f"source and destination are the same file: {dp}")
            except OSError:
                pass

    # neighbour segments of boundary pieces always come from the source (read-only)
    check_map = {**plan["neighbours"], **dst_map}
    relevant = _relevant_pieces(t, scope)
    dmap.begin(t["name"], len(relevant), piece_len)
    pos = {p: k for k, p in enumerate(relevant)}

    log(f"[torrent] loaded {t['name']!r}: {len(relevant)}/{len(pieces)} pieces "
        f"({piece_len // (1024 * 1024) or piece_len} {'MiB' if piece_len >= 1024 * 1024 else 'B'} each) — "
        f"scanning destination (0 reads from source) ...")

    # Phase 1: scan ONLY the destination
    bad_pieces: list[int] = []
    unverifiable: list[int] = []
    scanned_bytes = 0
    scan_total = sum(min(piece_len, total_size - p * piece_len) for p in relevant)
    cache = _ReadCache()
    try:
        for p_idx in relevant:
            _wait_if_paused(pause_check, cancel_check, sleep_fn)
            if cancel_check and cancel_check():
                raise DeltaCancelled(dst_path)
            p_start = p_idx * piece_len
            p_end = min(total_size, p_start + piece_len)
            st = _piece_status(_piece_segments(files, p_start, p_end), check_map, scope,
                               pieces[p_idx], cache, chunk_size)
            dmap.set(pos[p_idx], st)
            if st == "bad":
                bad_pieces.append(p_idx)
            elif st == "unverifiable":
                unverifiable.append(p_idx)
            scanned_bytes += (p_end - p_start)
            if progress_cb:
                progress_cb(scanned_bytes, scan_total, f"[SHA-1 scan] {t['name']}")
    finally:
        cache.close()

    ok_pieces = len(relevant) - len(bad_pieces) - len(unverifiable)
    existing = [dst_map[off] for off in scope if os.path.isfile(dst_map[off]) and os.path.getsize(dst_map[off]) > 0]
    if (existing and not force and ok_pieces == 0 and len(bad_pieces) >= 4
            and any(_has_nonzero_data(p) for p in existing)):
        raise DeltaUnrelated(
            f"destination {dst_path} does not match {t['name']!r} at all (0/{len(relevant)} pieces OK) — "
            f"refusing to overwrite it. Re-run with force if you really want to replace it."
        )

    needed = sum(max(0, lengths[off] - (os.path.getsize(dst_map[off]) if os.path.isfile(dst_map[off]) else 0))
                 for off in scope)
    require_free_space(dst_path, needed)

    # Ensure every target file exists (including zero-length ones) and trim oversized ones
    for off in scope:
        dp = dst_map[off]
        parent = os.path.dirname(dp)
        if parent:
            os.makedirs(parent, exist_ok=True)
        if not os.path.exists(dp):
            with open(dp, "wb"):
                pass
        elif os.path.getsize(dp) > lengths[off]:
            with open(dp, "r+b") as df:
                df.truncate(lengths[off])
            log(f"[torrent] truncated extra trailing bytes on {os.path.basename(dp)} to {lengths[off]:,} bytes")

    if not bad_pieces and not unverifiable:
        log(f"[torrent] {t['name']}: ALL {len(relevant)} pieces verified OK via .torrent SHA-1 (0 bytes read from source!)")
        return {"pieces_total": len(relevant), "pieces_ok": len(relevant), "pieces_repaired": 0,
                "pieces_unverifiable": 0, "bytes_written": 0}

    bad_bytes = sum(min(piece_len, total_size - p * piece_len) for p in bad_pieces)
    if bad_pieces:
        log(f"[torrent] {ok_pieces}/{len(relevant)} pieces OK — "
            f"patching ONLY {len(bad_pieces)} bad piece(s) ({_hum(bad_bytes)}) from source ...")

    def write_seg(dp: str, f_off: int, buf) -> None:
        with open(dp, "r+b") as df:
            df.seek(f_off)
            df.write(buf)
            df.flush()
            try:
                os.fsync(df.fileno())
            except OSError:
                pass

    # Phase 2: read ONLY bad pieces from source (SHA-1 verified), patch destination in place
    repaired_bytes = 0
    written_bytes = 0
    cache = _ReadCache()
    try:
        for p_idx in bad_pieces:
            _wait_if_paused(pause_check, cancel_check, sleep_fn)
            if cancel_check and cancel_check():
                raise DeltaCancelled(dst_path)
            dmap.set(pos[p_idx], "fixing")
            p_start = p_idx * piece_len
            p_end = min(total_size, p_start + piece_len)
            segs = _piece_segments(files, p_start, p_end)
            buffers = _read_piece_resilient_verified(
                segs, src_map, pieces[p_idx], p_idx,
                chunk_size=chunk_size, read_retries=read_retries,
                log=log, cancel_check=cancel_check, pause_check=pause_check,
                sleep_fn=sleep_fn,
            )
            for f, f_off, buf in buffers:
                if f["offset"] not in scope:
                    continue
                write_seg(dst_map[f["offset"]], f_off, buf)
                cache.forget(dst_map[f["offset"]])
                written_bytes += len(buf)
            if _piece_status(segs, check_map, scope, pieces[p_idx], cache, chunk_size) != "ok":
                dmap.set(pos[p_idx], "bad")
                raise DeltaError(
                    f"post-patch SHA-1 verification failed on piece {p_idx} (destination disk write mismatch)"
                )
            dmap.set(pos[p_idx], "fixed")
            repaired_bytes += (p_end - p_start)
            if progress_cb:
                progress_cb(repaired_bytes, bad_bytes, f"[patching piece {p_idx}] {t['name']}")
    finally:
        cache.close()

    # Pieces that straddle a missing neighbour file cannot be SHA-1 checked: compare the
    # target's bytes with the source directly and copy any that differ (unverified).
    unverified_fixed = 0
    for p_idx in unverifiable:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(dst_path)
        p_start = p_idx * piece_len
        p_end = min(total_size, p_start + piece_len)
        for f, f_off, length in _piece_segments(files, p_start, p_end):
            if f["pad"] or f["offset"] not in scope:
                continue
            sp, dp = src_scope[f["offset"]], dst_map[f["offset"]]
            sbuf = _read_range_resilient(sp, f_off, length, chunk_size=chunk_size, read_retries=read_retries,
                                         log=log, cancel_check=cancel_check, pause_check=pause_check,
                                         sleep_fn=sleep_fn)
            try:
                with open(dp, "rb") as df:
                    df.seek(f_off)
                    dbuf = df.read(length)
            except OSError:
                dbuf = b""
            if dbuf != sbuf:
                write_seg(dp, f_off, sbuf)
                written_bytes += len(sbuf)
                unverified_fixed += 1
                dmap.set(pos[p_idx], "fixed")
    if unverifiable:
        log(f"[torrent] {len(unverifiable)} boundary piece(s) span files that are not present, so they "
            f"cannot be SHA-1 checked; compared directly with the source instead "
            f"({unverified_fixed} segment(s) copied unverified)")

    for off in scope:
        dp = dst_map[off]
        with open(dp, "r+b") as df:
            df.truncate(lengths[off])
            df.flush()
            try:
                os.fsync(df.fileno())
            except OSError:
                pass
        if os.path.getsize(dp) != lengths[off]:
            raise DeltaError(f"final size mismatch on {dp}: got {os.path.getsize(dp):,}, want {lengths[off]:,}")

    if verify_after:
        log(f"[torrent] verify-after — re-checking all {len(relevant)} piece(s) on destination ...")
        cache = _ReadCache()
        try:
            done = 0
            for p_idx in relevant:
                if cancel_check and cancel_check():
                    raise DeltaCancelled(dst_path)
                p_start = p_idx * piece_len
                p_end = min(total_size, p_start + piece_len)
                st = _piece_status(_piece_segments(files, p_start, p_end), check_map, scope,
                                   pieces[p_idx], cache, chunk_size)
                if st == "bad":
                    dmap.set(pos[p_idx], "bad")
                    raise DeltaError(f"verify-after failed: piece {p_idx} is not OK on destination")
                done += p_end - p_start
                if progress_cb:
                    progress_cb(done, scan_total, f"[verify-after] {t['name']}")
        finally:
            cache.close()

    log(f"[torrent] {t['name']}: repaired & verified 100% OK "
        f"({len(bad_pieces)}/{len(relevant)} pieces / {_hum(written_bytes)} written from source)")
    return {
        "pieces_total": len(relevant),
        "pieces_ok": ok_pieces,
        "pieces_repaired": len(bad_pieces),
        "pieces_unverifiable": len(unverifiable),
        "bytes_written": written_bytes,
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
# Extension-less names used by Linux distros, GNU coreutils and many release pages
CHECKSUM_NAMES = {
    "md5sums": "md5", "sha1sums": "sha1", "sha256sums": "sha256", "sha512sums": "sha512",
    "b2sums": "blake2b", "checksums": "", "checksum": "",
}

_LEN_TO_ALGO = {
    8: "crc32",
    32: "md5",
    40: "sha1",
    64: "sha256",
    128: "sha512|blake2b",  # ambiguous without a hint: accept either
}

_BSD_RE = re.compile(
    r"^(MD5|SHA1|SHA-1|SHA256|SHA-256|SHA512|SHA-512|BLAKE2B|BLAKE2B-512|CRC32)\s*\((.+)\)\s*=\s*([0-9a-fA-F]{8,128})$",
    re.IGNORECASE,
)
_HASH_FIRST_RE = re.compile(r"^([0-9a-fA-F]{8,128})[ \t]+[*]?(.+)$")
_SFV_RE = re.compile(r"^(.+?)[ \t]+([0-9a-fA-F]{8,128})$")


def checksum_hint(filename: str) -> tuple[bool, str]:
    """(is a checksum file?, algorithm hint or '') from a file name."""
    lower = os.path.basename(filename).lower()
    ext = os.path.splitext(lower)[1]
    if ext in CHECKSUM_EXTS:
        return True, CHECKSUM_EXTS[ext]
    stem = lower[:-4] if lower.endswith(".txt") else lower
    if stem in CHECKSUM_NAMES:
        return True, CHECKSUM_NAMES[stem]
    return False, ""


def _norm_algo(name: str) -> str:
    n = name.lower().replace("-", "")
    if n == "blake2b512":
        n = "blake2b"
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

    Returns list of {'path': str (forward-slash relative), 'parts': [...], 'algo': str, 'hash': str}.
    """
    _, hint_algo = checksum_hint(filename)
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")

    def algo_for(digest: str) -> str:
        # the file name's hint wins only when it agrees with the digest length
        guess = _LEN_TO_ALGO.get(len(digest), "")
        if hint_algo and hint_algo in guess.split("|"):
            return hint_algo
        return guess

    entries: list[dict] = []

    def add(rel: str, algo: str, digest: str) -> None:
        rel = rel.strip().replace("\\", "/")
        if algo and rel:
            entries.append({"path": rel, "parts": clean_rel_parts(rel.split("/"), what=filename or "checksum file"),
                            "algo": algo, "hash": digest.lower()})

    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(";") or line.startswith("#"):
            continue
        m = _BSD_RE.match(line)
        if m:
            add(m.group(2), _norm_algo(m.group(1)), m.group(3))
            continue
        if hint_algo == "crc32":
            m = _SFV_RE.match(line)
            if m and len(m.group(2)) == 8:
                add(m.group(1), "crc32", m.group(2))
                continue
        m = _HASH_FIRST_RE.match(line)
        if m and algo_for(m.group(1)):
            add(m.group(2), algo_for(m.group(1)), m.group(1))
            continue
        m = _SFV_RE.match(line)
        if m and algo_for(m.group(2)):
            add(m.group(1), algo_for(m.group(2)), m.group(2))
            continue

    if not entries:
        raise DeltaError(f"no valid checksum entries found in {filename or 'checksum file'}")
    return entries


class _Crc32:
    def __init__(self):
        self.v = 0

    def update(self, b) -> None:
        self.v = zlib.crc32(b, self.v)

    def hexdigest(self) -> str:
        return f"{self.v & 0xffffffff:08x}"


class _MultiHash:
    def __init__(self, algos: list[str]):
        self.hs = [new_hasher(a) for a in algos]

    def update(self, b) -> None:
        for h in self.hs:
            h.update(b)

    def hexdigest(self) -> str:
        return "|".join(h.hexdigest() for h in self.hs)


def new_hasher(algo: str):
    if "|" in algo:
        return _MultiHash(algo.split("|"))
    if algo == "crc32":
        return _Crc32()
    return hashlib.new(algo)


def digest_matches(got: str, want: str) -> bool:
    return want.lower() in got.lower().split("|")


def hash_file_algo(
    path: str, algo: str, *,
    chunk_size: int = BLOCK_SIZE,
    cancel_check=None, pause_check=None,
    progress_cb=None, sleep_fn=time.sleep,
) -> str:
    """Hex digest of a local file (crc32/md5/sha1/sha256/sha512/blake2b, or 'a|b' for both)."""
    h = new_hasher(algo)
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


def discover_inline_checksums(root_path: str, is_dir: bool) -> list[tuple[str, list[dict]]]:
    """Find inline checksum files (.sfv/.md5/.sha*, SHA256SUMS, ...) inside root_path (and subfolders).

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
            if not checksum_hint(fn)[0]:
                continue
            full = os.path.join(dirpath, fn)
            try:
                if not os.path.isfile(full) or os.path.getsize(full) > 16 * 1024 * 1024:
                    continue
                with open(full, "rb") as f:
                    raw = f.read()
                entries = parse_checksum_file(raw, fn)
            except Exception:
                continue
            if target_base is not None:
                entries = [e for e in entries if e["parts"][-1].lower() == target_base]
            if entries:
                found.append((dirpath, entries))
    return found


def _build_checksum_plan(
    root_path: str, is_dir: bool,
    manifest_bytes: bytes | None, manifest_name: str,
    log=None,
) -> list[dict]:
    """Flat list of {'rel', 'relparts', 'path', 'algo', 'hash'}; relparts are relative to root_path."""
    log = log or (lambda s: None)
    plan: list[dict] = []

    def item(relparts: list[str], e: dict) -> dict:
        path = os.path.join(root_path, *relparts) if relparts else root_path
        return {"rel": "/".join(relparts) or os.path.basename(root_path), "relparts": relparts,
                "path": path, "algo": e["algo"], "hash": e["hash"]}

    if manifest_bytes is not None:
        entries = parse_checksum_file(manifest_bytes, manifest_name)
        lay = resolve_layout(root_path, is_dir, [{"parts": e["parts"], "size": None} for e in entries],
                             what=manifest_name or "checksum file")
        log(f"[layout] {manifest_name or 'checksum file'}: {lay['desc']}")
        for idx, rel in lay["scope"]:
            plan.append(item(rel, entries[idx]))
        return plan

    discovered = discover_inline_checksums(root_path, is_dir)
    if not discovered:
        raise DeltaError(
            f"no inline checksum files (.sfv/.md5/.sha1/.sha256/.sha512/SHA256SUMS) found in {root_path}"
        )
    seen: set[str] = set()
    sel_dir = root_path if is_dir else os.path.dirname(root_path)
    for base_dir, entries in discovered:
        if is_dir:
            lay = resolve_layout(base_dir, True, [{"parts": e["parts"], "size": None} for e in entries],
                                 what=os.path.relpath(base_dir, sel_dir))
            pairs = [(entries[idx], os.path.join(base_dir, *rel)) for idx, rel in lay["scope"]]
        else:
            lay = resolve_layout(root_path, False, [{"parts": e["parts"], "size": None} for e in entries])
            pairs = [(entries[idx], root_path) for idx, _ in lay["scope"]]
        for e, full in pairs:
            if not _is_inside(full, sel_dir):
                log(f"[checksum] skipping entry outside the selection: {e['path']}")
                continue
            key = os.path.normcase(os.path.abspath(full))
            if key in seen:
                continue
            seen.add(key)
            relparts = [p for p in os.path.relpath(full, root_path).split(os.sep) if p not in ("", ".")] if is_dir else []
            plan.append(item(relparts, e))
    return plan


def checksum_verify_local(
    target_path: str, *,
    is_dir: bool = False,
    manifest_bytes: bytes | None = None,
    manifest_name: str = "",
    log=None, progress_cb=None, cancel_check=None, pause_check=None,
    chunk_size: int = BLOCK_SIZE,
    sleep_fn=time.sleep,
    map_cb=None,
) -> dict:
    """Verify local file(s) against an explicit or inline SFV/MD5/SHA checksum file."""
    log = log or (lambda s: None)
    dmap = map_cb or _NULL_MAP
    plan = _build_checksum_plan(target_path, is_dir, manifest_bytes, manifest_name, log)
    total_bytes = sum(os.path.getsize(it["path"]) for it in plan if os.path.isfile(it["path"]))
    log(f"[verify] checking {len(plan)} file(s) ({_hum(total_bytes)}) "
        f"using {manifest_name or 'inline checksum file(s)'} ...")
    dmap.begin(f"{len(plan)} file(s) in {os.path.basename(target_path)}", len(plan))

    ok_count = 0
    bad_items: list[str] = []
    missing_items: list[str] = []
    done_before = 0

    for k, it in enumerate(plan):
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(it["path"])
        p = it["path"]
        if not os.path.isfile(p):
            missing_items.append(it["rel"])
            dmap.set(k, "missing")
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
        if digest_matches(got, it["hash"]):
            ok_count += 1
            dmap.set(k, "ok")
        else:
            bad_items.append(it["rel"])
            dmap.set(k, "bad")
            log(f"[verify] CORRUPT ({it['algo'].upper()} mismatch): {it['rel']} "
                f"(got {got}, want {it['hash']})")

    extra_items: list[str] = []
    if is_dir and os.path.isdir(target_path):
        known = {os.path.normcase(os.path.abspath(it["path"])) for it in plan}
        for dirpath, dirnames, filenames in os.walk(target_path):
            dirnames.sort()
            for fn in sorted(filenames):
                if checksum_hint(fn)[0] or fn.endswith((".fastcopy.ckpt", ".fastcopy.ckpt.tmp")):
                    continue
                full = os.path.join(dirpath, fn)
                if os.path.normcase(os.path.abspath(full)) not in known:
                    extra_items.append(os.path.relpath(full, target_path).replace("\\", "/"))
        if extra_items:
            log(f"[verify] note: {len(extra_items)} file(s) on disk are not listed in the checksum file"
                f"{': ' + ', '.join(extra_items[:10]) if extra_items else ''}{' ...' if len(extra_items) > 10 else ''}")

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
        "extra": len(extra_items),
        "bad_items": bad_items + [f"MISSING: {m}" for m in missing_items],
        "extra_items": extra_items[:50],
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
    force: bool = False,
    map_cb=None,
    verify_after: bool = False,
) -> dict:
    """Repair a local destination using an explicit or inline SFV/MD5/SHA checksum file.

    Phase 1: Hash destination files on fast C: against the checksum file (0 reads from slow E:).
    Phase 2: Copy/repair ONLY missing or corrupt files from E: -> C:; the checksum is
             computed while copying, so each repaired file is verified without a re-read.
    """
    log = log or (lambda s: None)
    dmap = map_cb or _NULL_MAP

    def under(root: str, relparts: list[str]) -> str:
        p = os.path.join(root, *relparts) if relparts else root
        if not _is_inside(p, root):
            raise DeltaError(f"checksum path escapes the selection: {'/'.join(relparts)!r}")
        return p

    if manifest_bytes is not None:
        # resolve the layout on the source, where the files are known to exist
        plan = _build_checksum_plan(src_path, is_dir, manifest_bytes, manifest_name, log)
        pairs = [{"rel": p["rel"], "src": p["path"], "dst": under(dst_path, p["relparts"]),
                  "algo": p["algo"], "hash": p["hash"]} for p in plan]
    else:
        # Prefer inline checksums on dst (avoids touching E: if already copied), else src
        try:
            plan = _build_checksum_plan(dst_path, is_dir, None, "", log)
            pairs = [{"rel": p["rel"], "src": under(src_path, p["relparts"]), "dst": p["path"],
                      "algo": p["algo"], "hash": p["hash"]} for p in plan]
        except DeltaError:
            plan = _build_checksum_plan(src_path, is_dir, None, "", log)
            pairs = [{"rel": p["rel"], "src": p["path"], "dst": under(dst_path, p["relparts"]),
                      "algo": p["algo"], "hash": p["hash"]} for p in plan]

    scan_total = sum(os.path.getsize(p["dst"]) for p in pairs if os.path.isfile(p["dst"]))
    log(f"[checksum] loaded {len(pairs)} file(s) from {manifest_name or 'inline checksums'} — "
        f"scanning destination first (0 reads from source) ...")
    title = f"{len(pairs)} file(s) in {os.path.basename(dst_path)}"
    dmap.begin(title, len(pairs))

    # Phase 1: Hash ONLY destination files
    to_repair: list[tuple[int, dict]] = []
    states: dict[int, str] = {}
    ok_count = 0
    done_before = 0
    for k, p in enumerate(pairs):
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(p["dst"])
        if not os.path.isfile(p["dst"]):
            to_repair.append((k, p))
            states[k] = "missing"
            dmap.set(k, "missing")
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
        if digest_matches(got, p["hash"]):
            ok_count += 1
            states[k] = "ok"
            dmap.set(k, "ok")
        else:
            log(f"[checksum] bad destination file: {p['rel']} ({p['algo'].upper()} mismatch)")
            to_repair.append((k, p))
            states[k] = "bad"
            dmap.set(k, "bad")

    if not to_repair:
        log(f"[checksum] ALL {ok_count}/{len(pairs)} file(s) verified OK on destination (0 bytes read from source!)")
        return {"files": len(pairs), "ok": ok_count, "repaired": 0, "bytes_written": 0}

    for _, p in to_repair:
        if not os.path.isfile(p["src"]):
            raise DeltaError(f"source file missing: {p['src']}")
    needed = sum(max(0, os.path.getsize(p["src"]) - (os.path.getsize(p["dst"]) if os.path.isfile(p["dst"]) else 0))
                 for _, p in to_repair)
    require_free_space(dst_path, needed)
    log(f"[checksum] {ok_count}/{len(pairs)} OK — copying/repairing ONLY {len(to_repair)} bad/missing file(s) from source ...")

    # Phase 2: Repair ONLY bad/missing files; the per-file block map shows each one
    total_written = 0
    repair_total = sum(os.path.getsize(p["src"]) for _, p in to_repair)
    rep_done = 0
    for k, p in to_repair:
        _wait_if_paused(pause_check, cancel_check, sleep_fn)
        if cancel_check and cancel_check():
            raise DeltaCancelled(p["dst"])
        src_sz = os.path.getsize(p["src"])

        def rpcb(f_done: float, f_total: float, fname: str, _base: int = rep_done) -> None:
            if progress_cb:
                progress_cb(_base + f_done, repair_total, f"[repair] {fname}")

        hasher = new_hasher(p["algo"])
        res = local_verified_copy_file(
            p["src"], p["dst"],
            use_checkpoint=True,
            log=log, progress_cb=rpcb,
            cancel_check=cancel_check, pause_check=pause_check,
            block_size=block_size, read_retries=read_retries,
            sleep_fn=sleep_fn, force=force, map_cb=dmap, block_hook=hasher.update,
            verify_after=verify_after,
        )
        total_written += res["bytes_written"]
        rep_done += src_sz
        got = hasher.hexdigest()
        if not digest_matches(got, p["hash"]):
            raise DeltaError(
                f"repaired file {p['rel']} still fails {p['algo'].upper()} check "
                f"(got {got}, want {p['hash']}) — source file may be corrupt"
            )
        states[k] = "fixed" if states[k] == "bad" else "copied"

    # leave the file-level overview on the map when done
    dmap.begin(title, len(pairs))
    for k, s in states.items():
        dmap.set(k, s)

    log(f"[checksum] done: {len(pairs)}/{len(pairs)} verified OK "
        f"({len(to_repair)} repaired, {_hum(total_written)} written from source)")
    return {
        "files": len(pairs),
        "ok": ok_count,
        "repaired": len(to_repair),
        "bytes_written": total_written,
    }

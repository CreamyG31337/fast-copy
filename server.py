#!/usr/bin/env python3
"""fast-copy — a lightweight local Web GUI for multi-stream rclone transfers.

Pure Python 3 standard library; no build step, no dependencies.

    python server.py [port] [--no-browser]

Serves a single-page UI on http://127.0.0.1:<port> (default 8787). Wraps rclone
for depth-1 browsing of local drives and configured remotes, plus a sequential
transfer queue (one rclone job at a time, so transfers never fight over the
WAN pipe) with live JSON-log progress, pause (via rclone's --rc endpoint) and
cancel. `rclone copy` skips files that are already at the destination, so
"Retry" on a partially-completed job resumes where it left off.
"""
from __future__ import annotations

import atexit
import base64
import glob
import json
import os
import re
import shutil
import socket
import string
import subprocess
import sys
import threading
import time
import urllib.request
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

import delta_repair

ROOT = os.path.dirname(os.path.abspath(__file__))
STATIC_DIR = os.path.join(ROOT, "static")
CONFIG_PATH = os.path.join(ROOT, "config.json")
EXAMPLE_CONFIG_PATH = os.path.join(ROOT, "config.example.json")


def load_config() -> dict:
    for p in (CONFIG_PATH, EXAMPLE_CONFIG_PATH):
        if os.path.isfile(p):
            try:
                with open(p, encoding="utf-8") as fh:
                    data = json.load(fh)
                if isinstance(data, dict):
                    return data
            except Exception:
                pass
    return {}


CONFIG = load_config()
DEFAULT_PORT = int(CONFIG.get("port") or 8787)
LOCAL_NAME = "local"
REMOTE_CFG: dict[str, dict] = CONFIG.get("remotes") or {}
DEFAULT_ROOTS = {
    name: (info.get("default_root") or "/")
    for name, info in REMOTE_CFG.items()
    if isinstance(info, dict)
}
LOCAL_QUICK_PATHS = CONFIG.get("local_quick_paths") or ["C:\\Games", "C:\\temp", "D:\\", "E:\\"]
LOCAL_TEMP = CONFIG.get("local_temp") or os.path.join(os.environ.get("TEMP", "C:\\temp"), "fastcopy_chunks")
_cfg_def = CONFIG.get("defaults") or {}
DEFAULT_SETTINGS = {
    "streams": int(_cfg_def.get("streams", 1)),
    "transfers": int(_cfg_def.get("transfers", 6)),
    "chunk": str(_cfg_def.get("chunk", "64k")),
    "retries": int(_cfg_def.get("retries", 20)),
    "splitBigFiles": bool(_cfg_def.get("split_big_files", True)),
    "splitThresholdMB": int(_cfg_def.get("split_threshold_mb", 500)),
    "splitChunkMB": int(_cfg_def.get("split_chunk_mb", 100)),
    "verifyAfter": bool(_cfg_def.get("verify_after", False)),
}
CHUNK_RE = re.compile(r"^\d+\s*[kKmMgG]?$")
LOG_CAP = 400
MAX_ITEMS_PER_JOB = 500

CREATE_NO_WINDOW = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0


# ---------------------------------------------------------------- rclone

def find_rclone() -> str | None:
    """PATH first, then the winget install location (for stale shells)."""
    path = shutil.which("rclone")
    if path:
        return path
    pattern = os.path.join(
        os.environ.get("LOCALAPPDATA", ""),
        "Microsoft", "WinGet", "Packages", "Rclone.Rclone*", "*", "rclone.exe",
    )
    for hit in sorted(glob.glob(pattern)):
        if os.path.isfile(hit):
            return hit
    return None


RCLONE = find_rclone()

_remotes_cache = {"t": 0.0, "v": []}
_remotes_lock = threading.Lock()


def list_remotes() -> list[str]:
    """Cached `rclone listremotes` (60 s TTL)."""
    with _remotes_lock:
        now = time.time()
        if now - _remotes_cache["t"] < 60:
            return _remotes_cache["v"]
        names: list[str] = []
        if not RCLONE:
            _remotes_cache.update(t=now, v=names)
            return names
        try:
            proc = subprocess.run(
                [RCLONE, "listremotes"], capture_output=True, timeout=20,
                text=True, encoding="utf-8", errors="replace",
                creationflags=CREATE_NO_WINDOW,
            )
            names = [ln.strip().rstrip(":") for ln in proc.stdout.splitlines()
                     if ln.strip()]
        except Exception:
            names = []
        _remotes_cache.update(t=now, v=names)
        return names


# ---------------------------------------------------------------- listing

def list_local(path: str) -> dict:
    path = path or ""
    if path in ("", "\\"):
        entries = []
        for letter in string.ascii_uppercase:
            drive = letter + ":\\"
            if os.path.exists(drive):
                entries.append({"name": drive, "isDir": True, "size": 0, "modTime": ""})
        return {"path": "", "entries": entries, "free": None}
    if not os.path.isdir(path):
        raise ValueError(f"Not a directory: {path}")
    entries = []
    with os.scandir(path) as it:
        for e in it:
            try:
                st = e.stat()
                entries.append({
                    "name": e.name,
                    "isDir": e.is_dir(),
                    "size": 0 if e.is_dir() else st.st_size,
                    "modTime": st.st_mtime,
                })
            except OSError:
                pass  # unreadable entry (permissions / long paths): skip
    entries.sort(key=lambda x: (not x["isDir"], x["name"].lower()))
    try:
        free = shutil.disk_usage(path).free
    except OSError:
        free = None
    return {"path": path, "entries": entries, "free": free}


def list_remote(remote: str, path: str) -> dict:
    if not RCLONE:
        raise RuntimeError("rclone is not installed (winget install Rclone.Rclone); only local drives are available")
    proc = subprocess.run(
        [RCLONE, "lsjson", f"{remote}:{path}"],
        capture_output=True, timeout=120,
        text=True, encoding="utf-8", errors="replace",
        creationflags=CREATE_NO_WINDOW,
    )
    if proc.returncode != 0:
        raise RuntimeError((proc.stderr or proc.stdout or "").strip()
                           or "rclone lsjson failed")
    try:
        rows = json.loads(proc.stdout)
    except ValueError as exc:
        raise RuntimeError(f"rclone lsjson returned bad JSON: {exc}") from exc
    entries = []
    for r in rows:
        if not isinstance(r, dict) or "Name" not in r:
            continue
        entries.append({
            "name": r["Name"],
            "isDir": bool(r.get("IsDir")),
            "size": int(r.get("Size") or 0),
            "modTime": r.get("ModTime") or "",
        })
    entries.sort(key=lambda x: (not x["isDir"], x["name"].lower()))
    return {"path": path, "entries": entries, "free": None}


# ---------------------------------------------------------------- job queue

JOBS: list[dict] = []
JOBS_LOCK = threading.RLock()
_next_id = [1]


def new_job(mode: str, items: list[dict], settings: dict) -> dict:
    with JOBS_LOCK:
        jid = _next_id[0]
        _next_id[0] += 1
    return {
        "id": jid, "mode": mode, "items": items, "settings": settings,
        "state": "queued", "createdAt": time.time(),
        "startedAt": None, "endedAt": None,
        "log": [], "cur": None,
        "doneBytes": 0.0, "totalKnown": 0.0, "estBytes": sum(i.get("size") or 0 for i in items),
        "itemIndex": -1, "results": [], "errors": [],
        "speed": 0.0, "lastBytes": None, "lastT": None,
        "proc": None, "rcPort": None,
        "paused": False, "cancelReq": False, "pauseReq": None,
        "force": False, "needsForce": False, "map": delta_repair.DamageMap(),
    }


def append_log(job: dict, line: str) -> None:
    with JOBS_LOCK:
        job["log"].append(line)
        if len(job["log"]) > LOG_CAP:
            del job["log"][: len(job["log"]) - LOG_CAP]


def _num(v):
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(str(v).strip())
    except (TypeError, ValueError):
        return None


def sanitize_settings(s) -> dict:
    st = dict(DEFAULT_SETTINGS)
    if isinstance(s, dict):
        for key in ("streams", "transfers", "retries"):
            try:
                st[key] = min(64, max(1, int(s.get(key, st[key]))))
            except (TypeError, ValueError):
                pass
        chunk = str(s.get("chunk") or "").strip()
        if chunk.lower() in ("", "none", "off", "default"):
            st["chunk"] = ""
        elif CHUNK_RE.match(chunk):
            st["chunk"] = chunk
        if "splitBigFiles" in s:
            st["splitBigFiles"] = bool(s["splitBigFiles"])
        if "verifyAfter" in s:
            st["verifyAfter"] = bool(s["verifyAfter"])
        for key, lo, hi in (("splitThresholdMB", 10, 100000), ("splitChunkMB", 10, 2048)):
            if key in s:
                try:
                    st[key] = min(hi, max(lo, int(s[key])))
                except (TypeError, ValueError):
                    pass
    return st


def join_path(remote: str, parent: str, name: str) -> str:
    if remote == LOCAL_NAME:
        return os.path.join(parent or "", name)
    p = (parent or "").rstrip("/")
    return (p + "/" + name) if p else "/" + name


def spec_of(remote: str, path: str) -> str:
    if remote == LOCAL_NAME:
        return path
    return f"{remote}:{path}"


def build_args(job: dict, src: str, dst: str, *, streams: int | None = None, transfers: int | None = None) -> list[str]:
    st = job["settings"]
    retries = int(st.get("retries") or 20)
    args = [
        RCLONE, job["mode"], src, dst,
        "--multi-thread-streams", str(streams if streams is not None else st["streams"]),
        "--transfers", str(transfers if transfers is not None else st["transfers"]),
        "--retries", str(retries),
        "--low-level-retries", str(retries),
        "--stats", "1s", "--stats-one-line", "-v", "--use-json-log",
    ]
    if job["mode"] == "copy":
        args.append("--size-only")
    if st.get("chunk"):
        args += ["--sftp-chunk-size", st["chunk"]]
    return args


def pick_port() -> int | None:
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    except OSError:
        return None
    finally:
        s.close()


def rc_call(job: dict, paths: list[str]) -> tuple[bool, str]:
    port = job["rcPort"]
    if not port:
        return False, "no rc port"
    last_err = ""
    for path in paths:
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/{path}",
            data=b"{}", headers={"Content-Type": "application/json"}, method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                if resp.status == 200:
                    return True, ""
        except Exception as exc:  # noqa: BLE001 - report and try the next
            last_err = str(exc)
    return False, last_err


def update_progress(job: dict, stats: dict) -> None:
    with JOBS_LOCK:
        cur = job["cur"] or {}
        b = _num(stats.get("bytes"))
        t = _num(stats.get("totalBytes"))
        if b is not None:
            cur["bytes"] = b
        if t is not None and t > 0:
            cur["totalBytes"] = t
        files = []
        for f in stats.get("transferring") or []:
            if isinstance(f, dict):
                files.append({
                    "name": f.get("name") or f.get("Name") or "?",
                    "pct": _num(f.get("percentage")),
                    "bytes": _num(f.get("bytes")),
                    "size": _num(f.get("size")),
                })
        cur["files"] = files
        job["cur"] = cur
        now = time.time()
        if job["lastT"] is None:
            job["lastT"], job["lastBytes"] = now, b or 0.0
        else:
            dt = now - job["lastT"]
            db = (b or 0.0) - (job["lastBytes"] or 0.0)
            if dt >= 0.5:
                inst = (db / dt) if dt > 0 and db > 0 else 0.0
                job["speed"] = inst if not job["speed"] else job["speed"] * 0.6 + inst * 0.4
                job["lastT"], job["lastBytes"] = now, b or 0.0


def handle_log_line(job: dict, line: str) -> None:
    try:
        obj = json.loads(line)
    except ValueError:
        append_log(job, line)
        return
    if not isinstance(obj, dict):
        return
    stats = obj.get("stats")
    if isinstance(stats, dict):
        update_progress(job, stats)
        return
    level = str(obj.get("level", "")).upper()
    if level in ("ERROR", "NOTICE", "WARNING"):
        append_log(job, f"[{level}] {obj.get('msg', '')}")


def _rclone_to_os_path(rclone_path: str, remote_os: str) -> str:
    """Convert rclone SFTP path (e.g. /C:/Games/foo) to native remote OS path."""
    if remote_os == "windows":
        p = rclone_path.lstrip("/")
        return p.replace("/", "\\")
    return rclone_path


def _os_to_rclone_path(os_path: str, remote_os: str) -> str:
    """Convert native remote OS path (e.g. C:\\temp_chunks\\j1) to rclone SFTP path."""
    if remote_os == "windows":
        return "/" + os_path.replace("\\", "/").lstrip("/")
    return os_path


def _run_rclone_proc(job: dict, args: list[str]) -> int:
    job["rcPort"] = pick_port()
    if job["rcPort"]:
        args = [*args, "--rc", f"--rc-addr=127.0.0.1:{job['rcPort']}"]
    append_log(job, "$ " + subprocess.list2cmdline(args))
    proc = subprocess.Popen(
        args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, encoding="utf-8", errors="replace", bufsize=1,
        creationflags=CREATE_NO_WINDOW,
    )
    with JOBS_LOCK:
        job["proc"] = proc
    rc = None
    try:
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            handle_log_line(job, line)
            with JOBS_LOCK:
                pr = job["pauseReq"]
                if pr == "pause" and not job["paused"]:
                    ok, err = rc_call(job, ["core/pause", "core/pauseall"])
                    job["paused"] = ok
                    job["pauseReq"] = None
                    append_log(job, "paused" if ok else f"pause failed: {err}")
                elif pr == "resume" and job["paused"]:
                    ok, err = rc_call(job, ["core/resume"])
                    job["paused"] = not ok
                    job["pauseReq"] = None
                    append_log(job, "resumed" if ok else f"resume failed: {err}")
                if job["cancelReq"]:
                    try:
                        proc.kill()
                    except OSError:
                        pass
        rc = proc.wait()
    finally:
        with JOBS_LOCK:
            job["proc"] = None
            job["rcPort"] = None
    append_log(job, f"rclone exited with code {rc}")
    return rc if rc is not None else 1


def _run_chunked_file(job: dict, item: dict, rcfg: dict) -> int:
    """Split a large remote file into 100 MiB chunks over SSH, pull via rclone, reassemble locally."""
    ssh_host = rcfg["ssh"]
    remote_os = rcfg.get("remote_os", "linux")
    remote_temp_base = rcfg["remote_temp"]
    chunk_mb = int(job["settings"].get("splitChunkMB") or 100)
    chunk_bytes = chunk_mb * 1024 * 1024

    tag = f"job{job['id']}_{int(time.time())}"
    if remote_os == "windows":
        rem_dir = remote_temp_base.rstrip("\\") + "\\" + tag
    else:
        rem_dir = remote_temp_base.rstrip("/") + "/" + tag
    rem_rclone_dir = _os_to_rclone_path(rem_dir, remote_os)
    rem_src = _rclone_to_os_path(join_path(item["srcRemote"], item["srcPath"], item["name"]), remote_os)
    loc_dir = os.path.join(LOCAL_TEMP, tag)
    os.makedirs(item["dstPath"], exist_ok=True)
    final_dst = os.path.join(item["dstPath"], item["name"])
    expected_sz = int(item.get("size") or 0)
    if expected_sz > 0 and os.path.isfile(final_dst) and os.path.getsize(final_dst) == expected_sz:
        append_log(job, f"[chunked] Skipped {item['name']} (already exists with matching size {expected_sz:,} bytes)")
        return 0
    os.makedirs(loc_dir, exist_ok=True)

    append_log(job, f"[chunked] Splitting {item['name']} into {chunk_mb} MiB chunks on {ssh_host} ...")
    split_script = (
        "import json, os, sys\n"
        f"src = {rem_src!r}\n"
        f"out = {rem_dir!r}\n"
        f"chunk = {chunk_bytes}\n"
        "os.makedirs(out, exist_ok=True)\n"
        "sz = os.path.getsize(src)\n"
        "parts = []\n"
        "with open(src, 'rb') as f:\n"
        "    idx = 0\n"
        "    while True:\n"
        "        b = f.read(chunk)\n"
        "        if not b: break\n"
        "        pn = f'part_{idx:05d}'\n"
        "        with open(os.path.join(out, pn), 'wb') as o: o.write(b)\n"
        "        parts.append(pn)\n"
        "        idx += 1\n"
        "with open(os.path.join(out, '_manifest.json'), 'w') as m:\n"
        "    json.dump({'name': os.path.basename(src), 'size': sz, 'parts': parts}, m)\n"
        "print(f'SPLIT_OK {sz} {len(parts)}')\n"
    )
    py_bin = "python" if remote_os == "windows" else "python3"
    try:
        sp = subprocess.run(
            ["ssh", "-o", "ConnectTimeout=15", ssh_host, f"{py_bin} -"],
            input=split_script, capture_output=True, text=True,
            encoding="utf-8", errors="replace", timeout=600,
            creationflags=CREATE_NO_WINDOW,
        )
        if sp.returncode != 0 or "SPLIT_OK" not in sp.stdout:
            append_log(job, f"[chunked] Remote split failed, falling back to direct rclone: {(sp.stderr or sp.stdout).strip()}")
            shutil.rmtree(loc_dir, ignore_errors=True)
            return -1  # signal caller to fall back
        append_log(job, f"[chunked] {sp.stdout.strip()}")

        # Pull chunks with rclone (streams=1, transfers=max(4, configured) so each 100 MiB chunk commits fast)
        args = build_args(
            job,
            spec_of(item["srcRemote"], rem_rclone_dir),
            loc_dir,
            streams=1,
            transfers=max(4, int(job["settings"].get("transfers") or 6)),
        )
        rc = _run_rclone_proc(job, args)
        if rc != 0 or job["cancelReq"]:
            return rc

        append_log(job, f"[chunked] Reassembling {item['name']} ...")
        manifest = json.load(open(os.path.join(loc_dir, "_manifest.json"), encoding="utf-8"))
        want_sz = int(manifest["size"])
        tmp_out = final_dst + ".fastcopy_assembling"
        with open(tmp_out, "wb") as out_f:
            for pn in manifest["parts"]:
                with open(os.path.join(loc_dir, pn), "rb") as pf:
                    shutil.copyfileobj(pf, out_f, 16 * 1024 * 1024)
        got_sz = os.path.getsize(tmp_out)
        if got_sz != want_sz:
            os.remove(tmp_out)
            append_log(job, f"[chunked] ERROR size mismatch: got {got_sz} want {want_sz}")
            return 1
        os.replace(tmp_out, final_dst)
        append_log(job, f"[chunked] Verified {item['name']} ({got_sz:,} bytes)")
        return 0
    finally:
        shutil.rmtree(loc_dir, ignore_errors=True)
        cleanup_script = f"import shutil, os\nif os.path.isdir({rem_dir!r}): shutil.rmtree({rem_dir!r}, ignore_errors=True)\n"
        try:
            subprocess.run(
                ["ssh", "-o", "ConnectTimeout=10", ssh_host, f"{py_bin} -"],
                input=cleanup_script, capture_output=True, text=True, timeout=30,
                creationflags=CREATE_NO_WINDOW,
            )
        except Exception:
            pass


def _make_local_callbacks(job: dict):
    def pcb(bytes_done: float, total_bytes: float, current_file: str) -> None:
        pct = (100.0 * bytes_done / total_bytes) if total_bytes > 0 else 100.0
        stats = {"bytes": bytes_done, "transferring": [{
            "name": current_file, "bytes": bytes_done, "size": total_bytes, "percentage": pct,
        }]}
        if total_bytes and total_bytes > 0:
            stats["totalBytes"] = total_bytes
        update_progress(job, stats)

    def pause_check() -> bool:
        with JOBS_LOCK:
            pr = job["pauseReq"]
            if pr == "pause" and not job["paused"]:
                job["paused"] = True
                job["pauseReq"] = None
                append_log(job, "paused")
            elif pr == "resume" and job["paused"]:
                job["paused"] = False
                job["pauseReq"] = None
                append_log(job, "resumed")
            return bool(job["paused"])

    return pcb, pause_check


def _run_verify_item(job: dict, item: dict) -> int:
    """Verify source files against a picked .torrent/checksum file or inline checksums."""
    if item["srcRemote"] != LOCAL_NAME:
        append_log(job, "[verify] ERROR: Verify Source currently requires a local source drive")
        return 1
    src_path = os.path.join(item["srcPath"], item["name"])
    pcb, pause_check = _make_local_callbacks(job)
    m_bytes = job.get("manifestBytes")
    m_kind = job.get("manifestKind")
    m_name = job.get("manifestName") or ""

    append_log(job, f"[verify] {src_path} ({m_name or 'auto-detect inline checksums'})")
    try:
        if m_kind == "torrent" and m_bytes:
            res = delta_repair.torrent_verify_local(
                m_bytes, src_path, is_dir=item["isDir"],
                log=lambda s: append_log(job, s),
                progress_cb=pcb,
                cancel_check=lambda: job["cancelReq"],
                pause_check=pause_check,
                map_cb=job["map"],
            )
        else:
            res = delta_repair.checksum_verify_local(
                src_path, is_dir=item["isDir"],
                manifest_bytes=m_bytes, manifest_name=m_name,
                log=lambda s: append_log(job, s),
                progress_cb=pcb,
                cancel_check=lambda: job["cancelReq"],
                pause_check=pause_check,
                map_cb=job["map"],
            )
    except delta_repair.DeltaCancelled:
        append_log(job, "[verify] cancelled")
        return None  # type: ignore[return-value]
    except delta_repair.DeltaError as exc:
        append_log(job, f"[verify] ERROR: {exc}")
        return 1

    if res["bad"] > 0 or res["missing"] > 0:
        with JOBS_LOCK:
            job["errors"].append(
                f"{item['name']}: {res['ok']}/{res['total']} OK, "
                f"{res['bad']} corrupt, {res['missing']} missing"
            )
        return 1
    return 0


def _run_local_verified_item(job: dict, item: dict, *, use_checkpoint: bool) -> int:
    """Block-verified, resumable local-to-local copy/repair (handles flaky USB drives)."""
    src_path = os.path.join(item["srcPath"], item["name"])
    dst_path = os.path.join(item["dstPath"], item["name"])
    pcb, pause_check = _make_local_callbacks(job)
    m_bytes = job.get("manifestBytes")
    m_kind = job.get("manifestKind")
    m_name = job.get("manifestName") or ""

    tag = m_kind if m_bytes else ("copy" if use_checkpoint else "repair")
    opts = {"force": bool(job.get("force")), "map_cb": job["map"],
            "verify_after": bool(job["settings"].get("verifyAfter"))}
    append_log(job, f"[local:{tag}] {src_path} -> {dst_path}"
               + ("  (verify-after on)" if opts["verify_after"] else "")
               + ("  (FORCE: overwrite unrelated files)" if opts["force"] else ""))
    try:
        if m_kind == "torrent" and m_bytes:
            summary = delta_repair.torrent_repair_local(
                m_bytes,
                src_path, dst_path,
                is_dir=item["isDir"],
                log=lambda s: append_log(job, s),
                progress_cb=pcb,
                cancel_check=lambda: job["cancelReq"],
                pause_check=pause_check,
                **opts,
            )
            append_log(
                job,
                f"[local:torrent] done: {summary['pieces_ok'] + summary['pieces_repaired']}/{summary['pieces_total']} "
                f"pieces verified OK ({summary['pieces_repaired']} repaired, "
                f"{summary['bytes_written'] / 1024 / 1024:.1f} MiB written)",
            )
            return 0
        if m_kind == "checksum" and m_bytes:
            summary = delta_repair.checksum_repair_local(
                src_path, dst_path,
                is_dir=item["isDir"],
                manifest_bytes=m_bytes, manifest_name=m_name,
                log=lambda s: append_log(job, s),
                progress_cb=pcb,
                cancel_check=lambda: job["cancelReq"],
                pause_check=pause_check,
                **opts,
            )
            append_log(
                job,
                f"[local:checksum] done: {summary['ok'] + summary['repaired']}/{summary['files']} "
                f"file(s) verified OK ({summary['repaired']} repaired, "
                f"{summary['bytes_written'] / 1024 / 1024:.1f} MiB written)",
            )
            return 0
        summary = delta_repair.local_verified_copy_paths(
            src_path, dst_path,
            is_dir=item["isDir"],
            use_checkpoint=use_checkpoint,
            log=lambda s: append_log(job, s),
            progress_cb=pcb,
            cancel_check=lambda: job["cancelReq"],
            pause_check=pause_check,
            **opts,
        )
    except delta_repair.DeltaCancelled:
        append_log(job, f"[local:{tag}] cancelled")
        return None  # type: ignore[return-value]  # cancelled is not a failure
    except delta_repair.DeltaUnrelated as exc:
        with JOBS_LOCK:
            job["needsForce"] = True
        append_log(job, f"[local:{tag}] REFUSED: {exc}")
        return 1
    except delta_repair.DeltaError as exc:
        append_log(job, f"[local:{tag}] ERROR: {exc}")
        return 1
    append_log(
        job,
        f"[local:{tag}] done: {summary['files']} file(s) — {summary['ok']} verified OK, "
        f"{summary['repaired']} repaired, {summary['copied']} copied "
        f"({summary['bytes_written'] / 1024 / 1024:.1f} MiB written)",
    )
    return 0


def _run_repair_item(job: dict, item: dict) -> int:
    """Verify & Repair (Delta): hash 4 MiB blocks on both sides, patch only the damaged ones."""
    if item["srcRemote"] == LOCAL_NAME and item["dstRemote"] == LOCAL_NAME:
        return _run_local_verified_item(job, item, use_checkpoint=True)
    rcfg = REMOTE_CFG.get(item["srcRemote"]) or {}
    if item["srcRemote"] == LOCAL_NAME or item["dstRemote"] != LOCAL_NAME or not rcfg.get("ssh"):
        append_log(job, "[repair] ERROR: delta repair needs a local or SSH remote source and a local destination")
        return 1
    remote_os = rcfg.get("remote_os", "linux")
    remote_path = _rclone_to_os_path(
        join_path(item["srcRemote"], item["srcPath"], item["name"]), remote_os)
    local_path = os.path.join(item["dstPath"], item["name"])

    def pcb(bytes_done: float, total_bytes: float, current_file: str) -> None:
        stats = {"bytes": bytes_done, "transferring": [{
            "name": current_file, "bytes": bytes_done, "size": total_bytes,
        }]}
        if total_bytes and total_bytes > 0:
            stats["totalBytes"] = total_bytes
        update_progress(job, stats)

    append_log(job, f"[repair] verifying {item['name']} against {item['srcRemote']} ...")
    try:
        summary = delta_repair.repair_item(
            rcfg["ssh"], remote_path, local_path,
            remote_os=remote_os, is_dir=item["isDir"],
            log=lambda s: append_log(job, s),
            progress_cb=pcb,
            cancel_check=lambda: job["cancelReq"],
            force=bool(job.get("force")), map_cb=job["map"],
            verify_after=bool(job["settings"].get("verifyAfter")),
        )
    except delta_repair.DeltaCancelled:
        append_log(job, "[repair] cancelled")
        return None  # type: ignore[return-value]  # cancelled is not a failure
    except delta_repair.DeltaUnrelated as exc:
        with JOBS_LOCK:
            job["needsForce"] = True
        append_log(job, f"[repair] REFUSED: {exc}")
        return 1
    except delta_repair.DeltaError as exc:
        append_log(job, f"[repair] ERROR: {exc}")
        return 1
    append_log(
        job,
        f"[repair] done: {summary['files']} file(s) — {summary['ok']} verified OK, "
        f"{summary['repaired']} repaired, {summary['missing']} streamed-new "
        f"({summary['bytes'] / 1024 / 1024:.1f} MiB transferred)",
    )
    return 0


def run_item(job: dict, item: dict):
    st = job["settings"]
    rcfg = REMOTE_CFG.get(item["srcRemote"]) or {}
    if job["mode"] == "verify":
        return _run_verify_item(job, item)
    if job["mode"] == "repair":
        return _run_repair_item(job, item)
    if job["mode"] == "copy" and item["srcRemote"] == LOCAL_NAME and item["dstRemote"] == LOCAL_NAME:
        return _run_local_verified_item(job, item, use_checkpoint=True)
    threshold_bytes = int(st.get("splitThresholdMB") or 500) * 1024 * 1024
    if (
        job["mode"] == "copy"
        and not item["isDir"]
        and item["srcRemote"] != LOCAL_NAME
        and item["dstRemote"] == LOCAL_NAME
        and st.get("splitBigFiles")
        and (item.get("size") or 0) >= threshold_bytes
        and rcfg.get("ssh")
        and rcfg.get("remote_temp")
    ):
        rc = _run_chunked_file(job, item, rcfg)
        if rc != -1:
            return rc

    if not RCLONE:
        append_log(job, "ERROR: this transfer needs rclone (winget install Rclone.Rclone)")
        return 1
    src = spec_of(item["srcRemote"], join_path(item["srcRemote"], item["srcPath"], item["name"]))
    if item["isDir"]:
        dst = spec_of(item["dstRemote"], join_path(item["dstRemote"], item["dstPath"], item["name"]))
    else:
        dst = spec_of(item["dstRemote"], item["dstPath"])
    args = build_args(job, src, dst)
    return _run_rclone_proc(job, args)


def run_job(job: dict) -> None:
    with JOBS_LOCK:
        job["state"] = "running"
        job["startedAt"] = time.time()
        job["endedAt"] = None
        job["results"] = []
        job["errors"] = []
        job["doneBytes"] = 0.0
        job["totalKnown"] = 0.0
        job["cancelReq"] = False
        job["paused"] = False
        job["pauseReq"] = None
        job["needsForce"] = False
    for idx, item in enumerate(job["items"]):
        with JOBS_LOCK:
            if job["cancelReq"]:
                break
            job["itemIndex"] = idx
            job["cur"] = {"name": item["name"], "bytes": 0.0, "totalBytes": 0.0, "files": []}
            job["lastBytes"] = 0.0
            job["lastT"] = None
            job["speed"] = 0.0
        rc = run_item(job, item)
        with JOBS_LOCK:
            job["results"].append(rc)
            cur = job["cur"] or {}
            job["doneBytes"] += cur.get("bytes") or 0.0
            job["totalKnown"] += cur.get("totalBytes") or 0.0
            job["cur"] = None
            if rc not in (0, None) and not job["cancelReq"]:
                job["errors"].append(f"item {idx + 1} ({item['name']}) exited with code {rc}")
    with JOBS_LOCK:
        job["cur"] = None
        job["proc"] = None
        job["endedAt"] = time.time()
        if job["cancelReq"]:
            job["state"] = "cancelled"
        elif any(rc not in (0, None) for rc in job["results"]):
            job["state"] = "failed"
        else:
            job["state"] = "done"


def worker() -> None:
    while True:
        job = None
        with JOBS_LOCK:
            for j in JOBS:
                if j["state"] == "queued":
                    job = j
                    break
        if job is None:
            time.sleep(0.3)
            continue
        try:
            run_job(job)
        except Exception as exc:  # noqa: BLE001 - never kill the worker
            with JOBS_LOCK:
                job["state"] = "failed"
                job["endedAt"] = time.time()
                job["errors"].append(f"internal error: {exc}")
            append_log(job, f"internal error: {exc!r}")


@atexit.register
def kill_running_jobs() -> None:
    with JOBS_LOCK:
        for j in JOBS:
            if j["state"] == "running" and j["proc"]:
                try:
                    j["proc"].kill()
                except OSError:
                    pass


# ---------------------------------------------------------------- status

def _display(remote: str, path: str, name: str = "") -> str:
    if remote == LOCAL_NAME:
        return path + ("\\" + name if name else "")
    return f"{remote}:{path}" + (("/" + name) if name else "")


def job_brief(job: dict) -> dict:
    items = job["items"]
    first = items[0]
    if job["mode"] == "verify":
        label = f"{_display(first['srcRemote'], first['srcPath'], first['name'])}  (verify)"
    else:
        label = f"{_display(first['srcRemote'], first['srcPath'], first['name'])} → {_display(first['dstRemote'], first['dstPath'])}"
    if len(items) > 1:
        label += f"  (+{len(items) - 1} more)"
    out = {
        "id": job["id"], "mode": job["mode"], "state": job["state"],
        "label": label, "itemCount": len(items),
        "itemNames": [it["name"] for it in items[:20]],
        "manifest": job.get("manifestName") or "",
        "estBytes": job["estBytes"], "doneBytes": job["doneBytes"],
        "createdAt": job["createdAt"], "startedAt": job["startedAt"],
        "endedAt": job["endedAt"], "paused": job["paused"],
        "errors": list(job["errors"][-5:]),
        "needsForce": bool(job.get("needsForce")), "force": bool(job.get("force")),
        "verifyAfter": bool(job["settings"].get("verifyAfter")),
        "map": job["map"].snapshot() if job.get("map") else None,
    }
    if job["state"] == "running":
        cur = job["cur"] or {}
        bytes_ = job["doneBytes"] + (cur.get("bytes") or 0.0)
        total = job["totalKnown"] + (cur.get("totalBytes") or 0.0)
        speed = job["speed"]
        out.update({
            "bytes": bytes_, "totalBytes": total, "speed": speed,
            "eta": ((total - bytes_) / speed) if (total > bytes_ and speed > 1) else None,
            "elapsed": (time.time() - job["startedAt"]) if job["startedAt"] else 0,
            "itemIndex": job["itemIndex"],
            "itemName": cur.get("name"),
            "files": cur.get("files") or [],
        })
    elif job["state"] in ("done", "failed", "cancelled"):
        elapsed = (job["endedAt"] - job["startedAt"]) if job["startedAt"] and job["endedAt"] else 0
        out.update({
            "bytes": job["doneBytes"], "totalBytes": job["totalKnown"],
            "elapsed": elapsed,
            "avgSpeed": (job["doneBytes"] / elapsed) if elapsed > 1 else None,
        })
    return out


# ---------------------------------------------------------------- api

def api_remotes() -> dict:
    remotes = []
    for name in list_remotes():
        rcfg = REMOTE_CFG.get(name) or {}
        remotes.append({
            "name": name,
            "label": rcfg.get("label") or name,
            "defaultRoot": DEFAULT_ROOTS.get(name, "/"),
            "canSplit": bool(rcfg.get("ssh") and rcfg.get("remote_temp")),
        })
    return {
        "rclone": RCLONE,
        "rcloneMissing": not RCLONE,
        "remotes": remotes,
        "quick": LOCAL_QUICK_PATHS,
        "localName": LOCAL_NAME,
        "defaultSource": CONFIG.get("default_source") or LOCAL_NAME,
        "defaultDest": CONFIG.get("default_dest") or LOCAL_NAME,
        "defaultDestPath": CONFIG.get("default_dest_path") or "C:\\Games",
        "defaults": DEFAULT_SETTINGS,
    }


def api_list(remote: str, path: str) -> dict:
    if remote == LOCAL_NAME:
        return list_local(path)
    if remote not in list_remotes():
        raise ValueError(f"unknown remote: {remote}")
    return list_remote(remote, path)


def api_queue(data: dict) -> tuple[dict, int]:
    mode = data.get("mode") or "copy"
    if mode not in ("copy", "repair", "verify"):
        return {"error": "mode must be 'copy', 'repair', or 'verify'"}, 400
    items = data.get("items")
    if not isinstance(items, list) or not items:
        return {"error": "no items to queue"}, 400
    if len(items) > MAX_ITEMS_PER_JOB:
        return {"error": f"too many items (max {MAX_ITEMS_PER_JOB})"}, 400
    known = set(list_remotes()) | {LOCAL_NAME}
    clean = []
    warnings: list[str] = []
    for i, it in enumerate(items):
        if not isinstance(it, dict):
            return {"error": f"item {i + 1} is malformed"}, 400
        src_remote, dst_remote = str(it.get("srcRemote") or ""), str(it.get("dstRemote") or "")
        src_path, dst_path = str(it.get("srcPath") or ""), str(it.get("dstPath") or "")
        name = str(it.get("name") or "")
        if src_remote not in known:
            return {"error": f"item {i + 1}: unknown source remote {src_remote!r}"}, 400
        if mode != "verify" and dst_remote not in known:
            return {"error": f"item {i + 1}: unknown destination remote {dst_remote!r}"}, 400
        if not name:
            return {"error": f"item {i + 1}: missing name"}, 400
        if src_remote == LOCAL_NAME and not src_path:
            return {"error": f"item {i + 1}: missing local source path"}, 400
        if mode != "verify" and dst_remote == LOCAL_NAME and not dst_path:
            return {"error": "pick an actual local destination folder (not the drive list)"}, 400
        if mode != "verify" and src_remote == dst_remote:
            if src_remote == LOCAL_NAME:
                if os.path.normcase(os.path.abspath(src_path)) == os.path.normcase(os.path.abspath(dst_path)):
                    return {"error": "source and destination folder cannot be the same"}, 400
            elif src_path.rstrip("/") == dst_path.rstrip("/"):
                return {"error": "source and destination folder cannot be the same"}, 400
        if mode != "verify" and src_remote == LOCAL_NAME and dst_remote == LOCAL_NAME:
            try:
                delta_repair.check_local_transfer_safety(
                    os.path.join(src_path, name),
                    os.path.join(dst_path, name),
                    is_dir=bool(it.get("isDir")),
                )
            except delta_repair.DeltaError as exc:
                return {"error": str(exc)}, 400
            for w in delta_repair.transfer_warnings(
                    os.path.join(src_path, name), os.path.join(dst_path, name),
                    is_dir=bool(it.get("isDir")), mode=mode):
                warnings.append(f"{name}: {w}")
        if (mode == "copy" and not RCLONE
                and not (src_remote == LOCAL_NAME and (dst_remote or LOCAL_NAME) == LOCAL_NAME)):
            return {"error": "copying to/from a remote needs rclone (winget install Rclone.Rclone)"}, 400
        try:
            size = float(it.get("size") or 0)
        except (TypeError, ValueError):
            size = 0
        clean.append({
            "srcRemote": src_remote, "srcPath": src_path,
            "dstRemote": dst_remote or LOCAL_NAME, "dstPath": dst_path,
            "name": name, "isDir": bool(it.get("isDir")), "size": size,
        })

    manifest_bytes: bytes | None = None
    manifest_kind: str | None = None
    manifest_name = str(data.get("manifestName") or data.get("torrentName") or "").strip()
    manifest_b64 = str(data.get("manifestB64") or data.get("torrentB64") or "").strip()
    manifest_path = str(data.get("manifestPath") or data.get("torrentPath") or "").strip().strip('"')
    if manifest_b64:
        try:
            manifest_bytes = base64.b64decode(manifest_b64)
        except Exception as exc:
            return {"error": f"invalid manifest upload: {exc}"}, 400
    elif manifest_path:
        if not os.path.isfile(manifest_path):
            return {"error": f"checksum/.torrent file not found: {manifest_path}"}, 400
        try:
            with open(manifest_path, "rb") as tf:
                manifest_bytes = tf.read()
            if not manifest_name:
                manifest_name = os.path.basename(manifest_path)
        except OSError as exc:
            return {"error": f"cannot read checksum/.torrent file: {exc}"}, 400

    if manifest_bytes is not None:
        manifest_kind = delta_repair.detect_manifest_kind(manifest_bytes, manifest_name)
        try:
            if manifest_kind == "torrent":
                delta_repair.parse_torrent(manifest_bytes)
            else:
                delta_repair.parse_checksum_file(manifest_bytes, manifest_name)
        except Exception as exc:
            return {"error": f"invalid {manifest_kind} file: {exc}"}, 400

    force = bool(data.get("force"))
    if force:
        warnings.insert(0, "FORCE is on: files that do not look like copies of the source will be overwritten")
    if warnings and not data.get("confirmed"):
        return {"confirm": warnings[:40], "more": max(0, len(warnings) - 40)}, 409

    job = new_job(mode, clean, sanitize_settings(data.get("settings")))
    job["force"] = force
    if manifest_bytes is not None:
        job["manifestBytes"] = manifest_bytes
        job["manifestKind"] = manifest_kind
        job["manifestName"] = manifest_name or f"loaded.{manifest_kind}"
    with JOBS_LOCK:
        JOBS.append(job)
    return {"id": job["id"], "queued": len(clean)}, 200


def api_action(data: dict) -> tuple[dict, int]:
    jid = data.get("id")
    action = data.get("action")
    proc = None
    with JOBS_LOCK:
        job = next((j for j in JOBS if j["id"] == jid), None)
        if job is None:
            return {"error": "no such job"}, 404
        if action == "cancel":
            job["cancelReq"] = True
            if job["state"] == "queued":
                job["state"] = "cancelled"
                job["endedAt"] = time.time()
            else:
                proc = job["proc"]
        elif action in ("pause", "resume"):
            if job["state"] != "running":
                return {"error": "job is not running"}, 400
            job["pauseReq"] = action
        elif action == "retry":
            if job["state"] not in ("done", "failed", "cancelled"):
                return {"error": "job has not finished"}, 400
            job["state"] = "queued"
            job["createdAt"] = time.time()
            if data.get("force"):
                job["force"] = True
                append_log(job, "re-queued with FORCE (unrelated destination files will be overwritten)")
            JOBS.remove(job)
            JOBS.append(job)
        elif action == "remove":
            if job["state"] == "running":
                return {"error": "cancel the job before removing it"}, 400
            JOBS.remove(job)
        elif action in ("up", "down", "top"):
            if job["state"] != "queued":
                return {"error": "only queued jobs can be reordered"}, 400
            idx = JOBS.index(job)
            if action == "top":
                JOBS.remove(job)
                JOBS.insert(0, job)
            elif action == "up" and idx > 0:
                JOBS[idx - 1], JOBS[idx] = JOBS[idx], JOBS[idx - 1]
            elif action == "down" and idx < len(JOBS) - 1:
                JOBS[idx + 1], JOBS[idx] = JOBS[idx], JOBS[idx + 1]
        else:
            return {"error": f"unknown action {action!r}"}, 400
    if action == "cancel" and proc is not None:
        try:
            proc.kill()
        except OSError:
            pass
    return {"ok": True}, 200


# ---------------------------------------------------------------- http

CTYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
}


class Handler(BaseHTTPRequestHandler):
    server_version = "fast-copy/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):  # keep the console quiet
        pass

    # -- helpers ----------------------------------------------------------
    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, obj: dict, code: int = 200) -> None:
        self._send(code, json.dumps(obj).encode("utf-8"), "application/json; charset=utf-8")

    def _file(self, full: str) -> None:
        ext = os.path.splitext(full)[1].lower()
        ctype = CTYPES.get(ext, "application/octet-stream")
        with open(full, "rb") as fh:
            self._send(200, fh.read(), ctype)

    def _static(self, rel: str) -> None:
        rel = unquote(rel)
        base = os.path.realpath(STATIC_DIR)
        full = os.path.realpath(os.path.join(base, rel))
        if full != base and full.startswith(base + os.sep) and os.path.isfile(full):
            self._file(full)
        else:
            self._json({"error": "not found"}, 404)

    def _origin_ok(self) -> bool:
        """Block DNS rebinding and cross-site requests from other web pages.

        Only requests addressed to this server by loopback name (Host header) are
        served, and any Origin header must be this server's own origin.
        """
        port = self.server.server_address[1]
        allowed = {f"127.0.0.1:{port}", f"localhost:{port}", f"[::1]:{port}"}
        if (self.headers.get("Host") or "").lower() not in allowed:
            return False
        origin = self.headers.get("Origin")
        if origin and origin.lower() not in {"http://" + a for a in allowed}:
            return False
        return True

    def _body_json(self) -> dict:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 1 << 22:
            raise ValueError("request too large")
        raw = self.rfile.read(length)
        try:
            obj = json.loads(raw.decode("utf-8"))
        except ValueError as exc:
            raise ValueError(f"invalid JSON body: {exc}") from exc
        return obj if isinstance(obj, dict) else {}

    # -- routes -----------------------------------------------------------
    def do_GET(self):
        u = urlparse(self.path)
        if not self._origin_ok():
            self._json({"error": "forbidden: bad Host/Origin"}, 403)
            return
        try:
            if u.path == "/" or u.path == "/index.html":
                self._file(os.path.join(STATIC_DIR, "index.html"))
            elif u.path.startswith("/static/"):
                self._static(u.path[len("/static/"):])
            elif u.path == "/api/remotes":
                self._json(api_remotes())
            elif u.path == "/api/list":
                q = parse_qs(u.query)
                remote = (q.get("remote") or [LOCAL_NAME])[0]
                path = (q.get("path") or [""])[0]
                self._json(api_list(remote, path))
            elif u.path == "/api/status":
                with JOBS_LOCK:
                    jobs = [job_brief(j) for j in JOBS]
                active = next((j for j in jobs if j["state"] == "running"), None)
                self._json({"active": active, "jobs": jobs})
            elif u.path == "/api/joblog":
                q = parse_qs(u.query)
                try:
                    jid = int((q.get("id") or ["0"])[0])
                except ValueError:
                    jid = 0
                with JOBS_LOCK:
                    job = next((j for j in JOBS if j["id"] == jid), None)
                    log = list(job["log"][-300:]) if job else None
                if job is None:
                    self._json({"error": "no such job"}, 404)
                else:
                    self._json({"id": jid, "log": log})
            else:
                self._json({"error": "not found"}, 404)
        except (ValueError, RuntimeError) as exc:
            self._json({"error": str(exc)}, 400)
        except subprocess.TimeoutExpired:
            self._json({"error": "rclone timed out listing that path"}, 504)
        except Exception as exc:  # noqa: BLE001
            self._json({"error": f"internal error: {exc}"}, 500)

    def do_POST(self):
        u = urlparse(self.path)
        if not self._origin_ok():
            self._json({"error": "forbidden: bad Host/Origin"}, 403)
            return
        # A JSON content type forces a CORS preflight, which this server never answers,
        # so other web pages cannot fire "simple" form/text POSTs at the API.
        ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
        if ctype != "application/json":
            self._json({"error": "Content-Type must be application/json"}, 415)
            return
        try:
            data = self._body_json()
            if u.path == "/api/queue":
                obj, code = api_queue(data)
                self._json(obj, code)
            elif u.path == "/api/job":
                obj, code = api_action(data)
                self._json(obj, code)
            else:
                self._json({"error": "not found"}, 404)
        except ValueError as exc:
            self._json({"error": str(exc)}, 400)
        except Exception as exc:  # noqa: BLE001
            self._json({"error": f"internal error: {exc}"}, 500)


# ---------------------------------------------------------------- main

def main() -> None:
    port = DEFAULT_PORT
    no_browser = "--no-browser" in sys.argv
    for arg in sys.argv[1:]:
        if arg.isdigit():
            port = int(arg)

    if not RCLONE:
        print("note: rclone not found. Local copy/verify/repair work; remotes need rclone:", file=sys.stderr)
        print("  winget install Rclone.Rclone", file=sys.stderr)

    try:
        server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    except OSError:
        # already running on this port — just open the existing instance
        print(f"fast-copy is already running on port {port}; opening the page.")
        webbrowser.open(f"http://127.0.0.1:{port}")
        sys.exit(0)

    server.daemon_threads = True
    threading.Thread(target=worker, name="queue-worker", daemon=True).start()
    print(f"fast-copy serving http://127.0.0.1:{port}   (rclone: {RCLONE or 'not installed'})")
    if not no_browser:
        threading.Timer(1.0, lambda: webbrowser.open(f"http://127.0.0.1:{port}")).start()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()

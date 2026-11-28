#!/usr/bin/env python3
"""fastcopy — CLI for verified local copies, .torrent/SFV/checksum repair, and rclone transfers.

Pure Python 3 standard library; zero dependencies.

Examples:
    python fastcopy.py copy E:\\big.iso C:\\Games
    python fastcopy.py verify E:\\Release --manifest C:\\downloads\\release.sfv
    python fastcopy.py verify E:\\Release
    python fastcopy.py repair E:\\big.iso C:\\Games\\big.iso -m C:\\downloads\\big.torrent
    python fastcopy.py serve 8787
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import delta_repair  # noqa: E402

REMOTE_RE = re.compile(r"^([A-Za-z0-9][A-Za-z0-9_.-]+):(.*)$")


def _split_remote(spec: str) -> tuple[str | None, str]:
    """Return (remote_name, path) for 'remote:path', or (None, local_path) for local paths."""
    # Single-letter prefix like C:\ or E: is always a Windows drive letter
    if len(spec) >= 2 and spec[1] == ":" and spec[0].isalpha():
        return None, spec
    m = REMOTE_RE.match(spec)
    if m:
        return m.group(1), m.group(2)
    return None, spec


def _fmt_bytes(n: float) -> str:
    if n < 1024:
        return f"{n:.0f} B"
    for unit in ("KiB", "MiB", "GiB", "TiB"):
        n /= 1024.0
        if n < 1024 or unit == "TiB":
            return f"{n:.0f} {unit}" if n >= 100 else f"{n:.1f} {unit}"
    return f"{n:.1f} TiB"


def _fmt_eta(sec: float | None) -> str:
    if sec is None or sec < 0 or sec > 3600 * 99:
        return "--"
    s = int(round(sec))
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m {s % 60:02d}s"
    return f"{s // 3600}h {(s % 3600) // 60:02d}m"


class ProgressUI:
    """Rate-limited single-line TTY progress bar with clean log interleaving."""

    def __init__(self, *, quiet: bool = False, json_mode: bool = False):
        self.quiet = quiet
        self.json_mode = json_mode
        self.stream = sys.stderr if json_mode else sys.stdout
        self.is_tty = bool(getattr(self.stream, "isatty", lambda: False)())
        self._line_active = False
        self._last_draw = 0.0
        self._last_t: float | None = None
        self._last_b = 0.0
        self._speed = 0.0
        self._last_label = ""

    def _clear_line(self) -> None:
        if self._line_active and self.is_tty:
            self.stream.write("\r" + " " * 100 + "\r")
            self.stream.flush()
            self._line_active = False

    def log(self, msg: str) -> None:
        if self.quiet or self.json_mode:
            return
        self._clear_line()
        self.stream.write(msg + "\n")
        self.stream.flush()

    def progress(self, done: float, total: float, label: str = "") -> None:
        if self.quiet or self.json_mode or not self.is_tty:
            return
        now = time.monotonic()
        # Reset speed estimator when phase/label changes (e.g. scan -> patch)
        if label != self._last_label and done < self._last_b:
            self._last_t = now
            self._last_b = done
            self._speed = 0.0
        self._last_label = label

        if self._last_t is None:
            self._last_t, self._last_b = now, done
        else:
            dt = now - self._last_t
            db = done - self._last_b
            if dt >= 0.4:
                inst = (db / dt) if dt > 0 and db > 0 else 0.0
                self._speed = inst if not self._speed else (self._speed * 0.6 + inst * 0.4)
                self._last_t, self._last_b = now, done

        if now - self._last_draw < 0.2 and (total <= 0 or done < total):
            return
        self._last_draw = now

        pct = min(100.0, 100.0 * done / total) if total > 0 else 0.0
        bar_w = 24
        filled = int(bar_w * pct / 100.0)
        bar = "#" * filled + "-" * (bar_w - filled)
        eta = ((total - done) / self._speed) if (total > done and self._speed > 1) else None
        speed_s = f"{_fmt_bytes(self._speed)}/s" if self._speed > 0 else "--"
        short_lbl = (label[:28] + "...") if len(label) > 31 else label
        line = (
            f"\r[{bar}] {pct:5.1f}% | {_fmt_bytes(done)} / {_fmt_bytes(total)} | "
            f"{speed_s} | ETA {_fmt_eta(eta)} | {short_lbl}"
        )
        self.stream.write(line[:110].ljust(100))
        self.stream.flush()
        self._line_active = True

    def finish(self) -> None:
        self._clear_line()


def _install_sigint(cancel_flag: list[bool], ui: ProgressUI):
    prev = signal.getsignal(signal.SIGINT)

    def _handler(signum, frame):
        if cancel_flag[0]:
            raise KeyboardInterrupt
        cancel_flag[0] = True
        ui._clear_line()
        sys.stderr.write("\nCancelling cleanly (saving checkpoint)... Press Ctrl+C again to force exit.\n")
        sys.stderr.flush()

    try:
        signal.signal(signal.SIGINT, _handler)
    except (ValueError, OSError):
        return None
    return prev


def _load_manifest(path: str | None) -> tuple[bytes | None, str | None, str]:
    if not path:
        return None, None, ""
    if not os.path.isfile(path):
        raise delta_repair.DeltaError(f"manifest file not found: {path}")
    with open(path, "rb") as f:
        raw = f.read()
    name = os.path.basename(path)
    kind = delta_repair.detect_manifest_kind(raw, name)
    if kind == "torrent":
        delta_repair.parse_torrent(raw)
    else:
        delta_repair.parse_checksum_file(raw, name)
    return raw, kind, name


def _confirm_warnings(args, src_p: str, dst_p: str, is_dir: bool, mode: str) -> None:
    """Show pre-flight warnings; require --yes (or an interactive 'y') to continue."""
    warns = delta_repair.transfer_warnings(src_p, dst_p, is_dir=is_dir, mode=mode)
    if getattr(args, "force", False):
        warns.insert(0, "--force is on: files that do not look like copies of the source will be overwritten")
    if not warns:
        return
    for w in warns:
        sys.stderr.write(f"WARNING: {w}\n")
    if args.yes or getattr(args, "dry_run", False):
        return
    if sys.stdin.isatty() and not args.json:
        ans = input("Proceed anyway? [y/N] ").strip().lower()
        if ans in ("y", "yes"):
            return
    raise delta_repair.DeltaError("refusing without confirmation (re-run with --yes to accept the warnings above)")


def _emit_json(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj, indent=2) + "\n")
    sys.stdout.flush()


def _dry_run_local_plan(src_p: str, dst_p: str, is_dir: bool) -> dict:
    """Inspect local source & destination without writing any bytes."""
    pairs: list[tuple[str, str, int]] = []
    if is_dir:
        for dirpath, dirnames, filenames in os.walk(src_p):
            dirnames.sort()
            rel = os.path.relpath(dirpath, src_p)
            tdir = dst_p if rel == "." else os.path.join(dst_p, rel)
            for fn in sorted(filenames):
                sp = os.path.join(dirpath, fn)
                dp = os.path.join(tdir, fn)
                pairs.append((sp, dp, os.path.getsize(sp)))
    else:
        pairs.append((src_p, dst_p, os.path.getsize(src_p)))
    total_bytes = sum(sz for _, _, sz in pairs)
    existing = sum(1 for _, dp, _ in pairs if os.path.isfile(dp))
    return {
        "files": len(pairs),
        "existing_on_dest": existing,
        "new_files": len(pairs) - existing,
        "total_bytes": total_bytes,
        "sample": [{"src": sp, "dst": dp, "size": sz, "exists": os.path.isfile(dp)} for sp, dp, sz in pairs[:20]],
    }


def cmd_copy(args, ui: ProgressUI, cancel_flag: list[bool]) -> int:
    src_rem, src_p = _split_remote(args.src)
    dst_rem, dst_p = _split_remote(args.dst)

    if src_rem is not None or dst_rem is not None:
        import server as server_mod
        if not server_mod.RCLONE:
            raise delta_repair.DeltaError("rclone.exe not found (install with: winget install Rclone.Rclone)")
        cmd = [
            server_mod.RCLONE, "copy", args.src, args.dst,
            "--retries", str(args.retries),
            "--low-level-retries", str(args.retries),
            "--progress",
        ]
        if args.dry_run:
            cmd.append("--dry-run")
        ui.log("$ " + subprocess.list2cmdline(cmd))
        proc = subprocess.run(cmd)
        if args.json:
            _emit_json({"success": proc.returncode == 0, "dry_run": bool(args.dry_run),
                        "mode": "rclone-copy", "returncode": proc.returncode})
        return proc.returncode

    if not os.path.exists(src_p):
        raise delta_repair.DeltaError(f"source not found: {src_p}")
    is_dir = os.path.isdir(src_p)
    if not is_dir and os.path.isdir(dst_p):
        dst_p = os.path.join(dst_p, os.path.basename(src_p))

    delta_repair.check_local_transfer_safety(src_p, dst_p, is_dir=is_dir)
    _confirm_warnings(args, src_p, dst_p, is_dir, "copy")

    if args.dry_run:
        plan = _dry_run_local_plan(src_p, dst_p, is_dir)
        ui.log(f"[dry-run:copy] {src_p} -> {dst_p}")
        ui.log(f"[dry-run:copy] {plan['files']} file(s), {_fmt_bytes(plan['total_bytes'])} total "
               f"({plan['existing_on_dest']} existing on dest, {plan['new_files']} new)")
        if args.json:
            _emit_json({"success": True, "dry_run": True, "mode": "copy", **plan})
        return 0

    res = delta_repair.local_verified_copy_paths(
        src_p, dst_p,
        is_dir=is_dir,
        use_checkpoint=not args.no_checkpoint,
        log=ui.log,
        progress_cb=ui.progress,
        cancel_check=lambda: cancel_flag[0],
        block_size=args.block_size * 1024 * 1024,
        read_retries=args.retries,
        force=args.force, verify_after=args.verify_after,
    )
    ui.finish()
    if args.json:
        _emit_json({"success": True, "mode": "copy", **res})
    return 0


def cmd_verify(args, ui: ProgressUI, cancel_flag: list[bool]) -> int:
    rem, target = _split_remote(args.path)
    if rem is not None:
        raise delta_repair.DeltaError("verify currently supports local paths only")
    if not os.path.exists(target):
        raise delta_repair.DeltaError(f"path not found: {target}")
    is_dir = os.path.isdir(target)
    m_bytes, m_kind, m_name = _load_manifest(args.manifest)

    if m_kind == "torrent" and m_bytes is not None:
        res = delta_repair.torrent_verify_local(
            m_bytes, target, is_dir=is_dir,
            log=ui.log, progress_cb=ui.progress,
            cancel_check=lambda: cancel_flag[0],
            chunk_size=args.block_size * 1024 * 1024,
        )
    else:
        res = delta_repair.checksum_verify_local(
            target, is_dir=is_dir,
            manifest_bytes=m_bytes, manifest_name=m_name,
            log=ui.log, progress_cb=ui.progress,
            cancel_check=lambda: cancel_flag[0],
            chunk_size=args.block_size * 1024 * 1024,
        )
    ui.finish()
    ok = (res["bad"] == 0 and res["missing"] == 0)
    if args.json:
        _emit_json({"success": ok, "mode": "verify", **res})
    return 0 if ok else 1


def cmd_repair(args, ui: ProgressUI, cancel_flag: list[bool]) -> int:
    src_rem, src_p = _split_remote(args.src)
    dst_rem, dst_p = _split_remote(args.dst)
    if dst_rem is not None:
        raise delta_repair.DeltaError("repair destination must be a local path")

    if src_rem is not None:
        import server as server_mod
        rcfg = server_mod.REMOTE_CFG.get(src_rem) or {}
        ssh_host = rcfg.get("ssh") or src_rem
        remote_os = rcfg.get("remote_os", "linux")
        remote_os_path = server_mod._rclone_to_os_path(src_p, remote_os)
        is_dir = bool(args.dir)
        if not is_dir and os.path.isdir(dst_p):
            # `repair nas:/x/big.iso C:\Games` means C:\Games\big.iso, like the local form
            dst_p = os.path.join(dst_p, os.path.basename(src_p.rstrip("/\\").replace("\\", "/")))
        res = delta_repair.repair_item(
            ssh_host, remote_os_path, dst_p,
            remote_os=remote_os, is_dir=is_dir,
            log=ui.log, progress_cb=ui.progress,
            cancel_check=lambda: cancel_flag[0],
            block_size=args.block_size * 1024 * 1024,
            force=args.force, verify_after=args.verify_after,
        )
        ui.finish()
        if args.json:
            _emit_json({"success": True, "mode": "ssh-repair", **res})
        return 0

    if not os.path.exists(src_p):
        raise delta_repair.DeltaError(f"source not found: {src_p}")
    is_dir = os.path.isdir(src_p)
    if not is_dir and os.path.isdir(dst_p):
        dst_p = os.path.join(dst_p, os.path.basename(src_p))

    delta_repair.check_local_transfer_safety(src_p, dst_p, is_dir=is_dir)
    _confirm_warnings(args, src_p, dst_p, is_dir, "repair")

    m_bytes, m_kind, m_name = _load_manifest(args.manifest)
    block_bytes = args.block_size * 1024 * 1024
    opts = {"force": args.force, "verify_after": args.verify_after}

    if args.dry_run:
        if m_kind == "torrent" and m_bytes is not None:
            if not os.path.exists(dst_p):
                t = delta_repair.parse_torrent(m_bytes)
                res = {"kind": "torrent", "total": len(t["pieces"]), "ok": 0,
                       "bad": len(t["pieces"]), "missing": 1, "bad_items": ["destination missing"]}
            else:
                res = delta_repair.torrent_verify_local(
                    m_bytes, dst_p, is_dir=is_dir,
                    log=ui.log, progress_cb=ui.progress,
                    cancel_check=lambda: cancel_flag[0],
                    chunk_size=block_bytes,
                )
            ui.finish()
            ui.log(f"[dry-run:torrent-repair] would fetch {res['bad']}/{res['total']} bad piece(s) from {src_p} -> {dst_p}")
            if args.json:
                _emit_json({"success": True, "dry_run": True, "mode": "torrent-repair", **res})
            return 0
        if m_kind == "checksum" and m_bytes is not None:
            res = delta_repair.checksum_verify_local(
                dst_p, is_dir=is_dir,
                manifest_bytes=m_bytes, manifest_name=m_name,
                log=ui.log, progress_cb=ui.progress,
                cancel_check=lambda: cancel_flag[0],
                chunk_size=block_bytes,
            )
            ui.finish()
            need = res["bad"] + res["missing"]
            ui.log(f"[dry-run:checksum-repair] would copy/repair {need}/{res['total']} file(s) from {src_p} -> {dst_p}")
            if args.json:
                _emit_json({"success": True, "dry_run": True, "mode": "checksum-repair", **res})
            return 0
        plan = _dry_run_local_plan(src_p, dst_p, is_dir)
        ui.log(f"[dry-run:delta-repair] would verify & patch {plan['files']} file(s) "
               f"({_fmt_bytes(plan['total_bytes'])}) from {src_p} -> {dst_p}")
        if args.json:
            _emit_json({"success": True, "dry_run": True, "mode": "delta-repair", **plan})
        return 0

    if m_kind == "torrent" and m_bytes is not None:
        res = delta_repair.torrent_repair_local(
            m_bytes, src_p, dst_p, is_dir=is_dir,
            log=ui.log, progress_cb=ui.progress,
            cancel_check=lambda: cancel_flag[0],
            chunk_size=block_bytes,
            read_retries=args.retries,
            **opts,
        )
        mode_out = "torrent-repair"
    elif m_kind == "checksum" and m_bytes is not None:
        res = delta_repair.checksum_repair_local(
            src_p, dst_p, is_dir=is_dir,
            manifest_bytes=m_bytes, manifest_name=m_name,
            log=ui.log, progress_cb=ui.progress,
            cancel_check=lambda: cancel_flag[0],
            block_size=block_bytes,
            read_retries=args.retries,
            **opts,
        )
        mode_out = "checksum-repair"
    else:
        res = delta_repair.local_verified_copy_paths(
            src_p, dst_p, is_dir=is_dir,
            use_checkpoint=not args.no_checkpoint,
            log=ui.log, progress_cb=ui.progress,
            cancel_check=lambda: cancel_flag[0],
            block_size=block_bytes,
            read_retries=args.retries,
            **opts,
        )
        mode_out = "delta-repair"

    ui.finish()
    if args.json:
        _emit_json({"success": True, "mode": mode_out, **res})
    return 0


def cmd_serve(args, _ui: ProgressUI, _cancel_flag: list[bool]) -> int:
    import server as server_mod
    argv = [sys.argv[0]]
    if args.port:
        argv.append(str(args.port))
    if args.no_browser:
        argv.append("--no-browser")
    sys.argv = argv
    server_mod.main()
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="fastcopy",
        description="Verified resumable file copy, .torrent/SFV/checksum repair, and multi-stream rclone GUI/CLI.",
    )
    sub = p.add_subparsers(dest="cmd", required=True)

    def positive(v: str) -> int:
        try:
            n = int(v)
        except ValueError:
            raise argparse.ArgumentTypeError(f"not a number: {v!r}")
        if not 1 <= n <= 1024:
            raise argparse.ArgumentTypeError("must be between 1 and 1024")
        return n

    def add_common(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--block-size", type=positive, default=4, metavar="MB",
                        help="Block/chunk size in MiB (default: 4)")
        sp.add_argument("--retries", type=int, default=delta_repair.LOCAL_READ_RETRIES,
                        help=f"Read retries on flaky drives (default: {delta_repair.LOCAL_READ_RETRIES})")
        sp.add_argument("-q", "--quiet", action="store_true", help="Suppress progress output")
        sp.add_argument("--json", action="store_true", help="Print machine-readable JSON summary to stdout")

    def add_writes(sp: argparse.ArgumentParser) -> None:
        sp.add_argument("--verify-after", action="store_true",
                        help="Paranoid: re-read the entire destination after writing and check every block")
        sp.add_argument("--force", action="store_true",
                        help="Overwrite destination files even if they do not look like copies of the source")
        sp.add_argument("-y", "--yes", action="store_true",
                        help="Accept pre-flight warnings (system files, drive roots, ...) without prompting")

    sp_copy = sub.add_parser("copy", help="Verified, resumable copy (local or remote:path)")
    sp_copy.add_argument("src", help="Source file, folder, or remote:path")
    sp_copy.add_argument("dst", help="Destination file, folder, or remote:path")
    sp_copy.add_argument("-n", "--dry-run", action="store_true", help="Show what would be copied without writing anything")
    sp_copy.add_argument("--no-checkpoint", action="store_true", help="Disable .fastcopy.ckpt resume sidecar")
    add_writes(sp_copy)
    add_common(sp_copy)
    sp_copy.set_defaults(func=cmd_copy)

    sp_ver = sub.add_parser("verify", help="Verify file/folder against .torrent, SFV, MD5, SHA, or inline checksums")
    sp_ver.add_argument("path", help="Local file or folder to verify")
    sp_ver.add_argument("-m", "--manifest", default=None,
                        help="Path to .torrent, .sfv, .md5, .sha1, .sha256, .sha512, or .b2 file (optional: auto-detects inline checksums)")
    add_common(sp_ver)
    sp_ver.set_defaults(func=cmd_verify)

    sp_rep = sub.add_parser("repair", help="Repair destination from source (.torrent/SFV/hash or 4 MiB delta)")
    sp_rep.add_argument("src", help="Source file, folder, or remote:path")
    sp_rep.add_argument("dst", help="Destination file or folder")
    sp_rep.add_argument("-m", "--manifest", default=None,
                        help="Path to .torrent or checksum file (scans destination first, reads ONLY bad pieces/files from source)")
    sp_rep.add_argument("-n", "--dry-run", action="store_true", help="Scan destination and report what would be repaired without writing anything")
    sp_rep.add_argument("--no-checkpoint", action="store_true", help="Disable .fastcopy.ckpt resume sidecar")
    sp_rep.add_argument("--dir", action="store_true", help="Treat remote SSH source as a folder")
    add_writes(sp_rep)
    add_common(sp_rep)
    sp_rep.set_defaults(func=cmd_repair)

    sp_srv = sub.add_parser("serve", help="Launch the local Web GUI")
    sp_srv.add_argument("port", nargs="?", type=int, default=None, help="Port to listen on (default: 8787)")
    sp_srv.add_argument("--no-browser", action="store_true", help="Do not open browser automatically")
    sp_srv.set_defaults(func=cmd_serve, quiet=False, json=False)

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    ui = ProgressUI(quiet=getattr(args, "quiet", False), json_mode=getattr(args, "json", False))
    cancel_flag = [False]
    prev_sig = _install_sigint(cancel_flag, ui) if args.cmd != "serve" else None
    try:
        return args.func(args, ui, cancel_flag)
    except delta_repair.DeltaCancelled:
        ui.finish()
        if getattr(args, "json", False):
            _emit_json({"success": False, "cancelled": True})
        else:
            sys.stderr.write("Cancelled.\n")
        return 130
    except delta_repair.DeltaError as exc:
        ui.finish()
        unrelated = isinstance(exc, delta_repair.DeltaUnrelated)
        if getattr(args, "json", False):
            _emit_json({"success": False, "error": str(exc), "needs_force": unrelated})
        else:
            sys.stderr.write(f"ERROR: {exc}\n")
            if unrelated:
                sys.stderr.write("(nothing was written; add --force to overwrite it anyway)\n")
        return 1
    except KeyboardInterrupt:
        ui.finish()
        return 130
    finally:
        if prev_sig is not None:
            try:
                signal.signal(signal.SIGINT, prev_sig)
            except (ValueError, OSError):
                pass


if __name__ == "__main__":
    sys.exit(main())

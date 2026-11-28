#!/usr/bin/env python3
"""Tests for delta_repair + the server.py 'repair' mode integration.

Two layers, per the task spec:
  1. Deterministic loopback tests — delta_repair's generated remote scripts are
     executed by a local Python subprocess against a temp "remote" directory,
     so the exact SSH-script/framing code paths run with zero network.
  2. A live server.py HTTP test on port 8798 — the real ThreadingHTTPServer +
     queue worker + POST /api/queue {mode: "repair"} path, with the SSH
     transport swapped for the same loopback. The production port 8787 is
     never touched, and no real remote host is contacted.

Run:  python C:\\Projects\\fast-copy\\test_delta_repair.py
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import delta_repair  # noqa: E402

MiB = 1024 * 1024


# ---------------------------------------------------------------- loopback transport

class LoopbackTransport:
    """Runs delta_repair's remote scripts with a local Python interpreter."""

    def __init__(self):
        self.scripts: list[str] = []
        self.data_bytes = 0          # stdout bytes of block-fetch calls (frame overhead + payload)
        self.payload_bytes = 0       # actual block payload bytes fetched
        self.fetched_indexes: list[list[int]] = []

    def __call__(self, script: str) -> bytes:
        self.scripts.append(script)
        proc = subprocess.run(
            [sys.executable, "-c", script], capture_output=True,
        )
        if proc.returncode != 0:
            raise delta_repair.DeltaError(
                f"loopback script failed: {proc.stderr.decode('utf-8', 'replace')[:400]}")
        if delta_repair.FETCH_MARKER in script:
            self.data_bytes += len(proc.stdout)
            for _idx, data in delta_repair.parse_frames(proc.stdout):
                self.payload_bytes += len(data)
            m = re.search(r"params = (\{.*\})\n", script)
            params = json.loads(m.group(1))
            self.fetched_indexes.append(params["indexes"])
        return proc.stdout


def make_file(path: str, n_blocks: int, block: int, seed: int = 1) -> bytes:
    data = bytes((i * 131 + seed * 7) % 251 for i in range(block))  # cheap deterministic filler
    content = (data * (n_blocks * block // len(data) + 1))[: n_blocks * block]
    with open(path, "wb") as f:
        f.write(content)
    return content


# ---------------------------------------------------------------- unit tests

class TestBlockEngine(unittest.TestCase):
    def test_default_block_size_is_4mib(self):
        self.assertEqual(delta_repair.BLOCK_SIZE, 4 * 1024 * 1024)

    def test_compute_bad_blocks(self):
        rh = ["a", "b", "c", "d"]
        self.assertEqual(delta_repair.compute_bad_blocks(rh, ["a", "b", "c", "d"]), [])
        self.assertEqual(delta_repair.compute_bad_blocks(rh, ["a", "x", "c"]), [1, 3])   # differ + missing tail
        self.assertEqual(delta_repair.compute_bad_blocks(rh, []), [0, 1, 2, 3])          # all missing
        self.assertEqual(delta_repair.compute_bad_blocks(rh, ["a", "b", "c", "d", "e"]), [])  # extra local tail

    def test_block_hash(self):
        self.assertEqual(delta_repair.block_hash(b"x"), delta_repair.block_hash(b"x"))
        self.assertEqual(len(delta_repair.block_hash(b"x")), 32)  # blake2b digest_size=16 hex
        self.assertNotEqual(delta_repair.block_hash(b"x"), delta_repair.block_hash(b"y"))

    def test_parse_frames_roundtrip_and_truncation(self):
        blob = struct.pack("<II", 3, 5) + b"hello" + struct.pack("<II", 0, 0)
        self.assertEqual(delta_repair.parse_frames(blob), [(3, b"hello"), (0, b"")])
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.parse_frames(blob[:-1])
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.parse_frames(blob[:-2])


class TestRepairLoopback(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="deltatest_")
        self.remote = os.path.join(self.dir, "remote")
        self.local = os.path.join(self.dir, "local")
        os.makedirs(self.remote)
        os.makedirs(self.local)
        self.transport = LoopbackTransport()
        self.logs: list[str] = []
        self.progress: list[tuple] = []

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _pcb(self, done, total, name):
        self.progress.append((done, total, name))

    def _repair(self, rpath, lpath, **kw):
        return delta_repair.repair_paths(
            rpath, lpath, self.transport,
            log=self.logs.append, progress_cb=self._pcb,
            block_size=kw.pop("block_size", 512 * 1024), **kw)

    def test_untouched_file_zero_bytes(self):
        content = make_file(os.path.join(self.remote, "ok.bin"), 6, 512 * 1024)
        shutil.copyfile(os.path.join(self.remote, "ok.bin"), os.path.join(self.local, "ok.bin"))
        s = self._repair(os.path.join(self.remote, "ok.bin"), os.path.join(self.local, "ok.bin"))
        self.assertEqual(s["bytes"], 0)
        self.assertEqual(s["ok"], 1)
        self.assertEqual(self.transport.fetched_indexes, [])
        self.assertIn("OK (verified 100%, 0 bytes needed)", "\n".join(self.logs))

    def test_one_percent_corruption_only_bad_block_transferred(self):
        block = 512 * 1024
        rfile = os.path.join(self.remote, "big.bin")
        lfile = os.path.join(self.local, "big.bin")
        content = make_file(rfile, 100, block)  # 100 blocks -> damaging 1 = exactly 1%
        with open(rfile, "rb") as f:
            local = bytearray(f.read())
        local[42 * block + 100: 42 * block + 300] = b"\xee" * 200  # damage inside block 42 only
        with open(lfile, "wb") as f:
            f.write(local)
        s = self._repair(rfile, lfile)
        self.assertEqual(s["repaired"], 1)
        self.assertEqual(self.transport.fetched_indexes, [[42]])       # ONLY the damaged block
        self.assertEqual(self.transport.payload_bytes, block)          # exactly one block of payload
        self.assertEqual(s["bytes"], block)                            # 1% of the file
        with open(lfile, "rb") as f:
            self.assertEqual(f.read(), content)
        self.assertIn("1/100 blocks differ", "\n".join(self.logs))
        self.assertIn("1.0% to transfer", "\n".join(self.logs))
        # progress: monotonic, totals == bytes needed
        self.assertTrue(self.progress)
        self.assertEqual(self.progress[-1][0], block)
        self.assertEqual(self.progress[-1][1], block)
        self.assertTrue(all(d <= t for d, t, _ in self.progress))

    def test_truncated_tail_repaired(self):
        block = 512 * 1024
        rfile = os.path.join(self.remote, "tr.bin")
        lfile = os.path.join(self.local, "tr.bin")
        content = make_file(rfile, 8, block)
        with open(rfile, "rb") as f:
            head = f.read(int(8 * block * 0.625))  # keep 5 of 8 blocks
        with open(lfile, "wb") as f:
            f.write(head)
        s = self._repair(rfile, lfile)
        self.assertEqual(self.transport.fetched_indexes, [[5, 6, 7]])
        self.assertEqual(s["bytes"], 3 * block)
        with open(lfile, "rb") as f:
            self.assertEqual(f.read(), content)

    def test_missing_local_streamed_in_full(self):
        block = 512 * 1024
        rfile = os.path.join(self.remote, "new.bin")
        content = make_file(rfile, 4, block)
        s = self._repair(rfile, os.path.join(self.local, "new.bin"))
        self.assertEqual(s["missing"], 1)
        self.assertEqual(s["bytes"], 4 * block)
        with open(os.path.join(self.local, "new.bin"), "rb") as f:
            self.assertEqual(f.read(), content)
        self.assertIn("missing locally", "\n".join(self.logs))

    def test_local_longer_is_truncated(self):
        block = 512 * 1024
        rfile = os.path.join(self.remote, "short.bin")
        lfile = os.path.join(self.local, "short.bin")
        content = make_file(rfile, 4, block)
        with open(rfile, "rb") as f:
            data = f.read()
        with open(lfile, "wb") as f:
            f.write(data + b"\x00" * block)  # zero-filled tail from a bad copy
        s = self._repair(rfile, lfile)
        self.assertEqual(s["bytes"], 0)
        self.assertEqual(os.path.getsize(lfile), len(content))
        with open(lfile, "rb") as f:
            self.assertEqual(f.read(), content)

    def test_batching_and_multi_batch(self):
        block = 64 * 1024
        rfile = os.path.join(self.remote, "many.bin")
        lfile = os.path.join(self.local, "many.bin")
        content = make_file(rfile, 40, block)
        with open(lfile, "wb") as f:
            f.write(b"\x00" * (40 * block))  # every block damaged
        s = self._repair(rfile, lfile, block_size=block, batch=16)
        self.assertEqual([len(ix) for ix in self.transport.fetched_indexes], [16, 16, 8])
        with open(lfile, "rb") as f:
            self.assertEqual(f.read(), content)

    def test_folder_repair(self):
        block = 512 * 1024
        rdir = os.path.join(self.remote, "pkg")
        os.makedirs(os.path.join(rdir, "sub"))
        a = make_file(os.path.join(rdir, "a.bin"), 4, block)
        b = make_file(os.path.join(rdir, "sub", "b.bin"), 2, block, seed=2)
        ldir = os.path.join(self.local, "pkg")
        os.makedirs(os.path.join(ldir, "sub"))
        shutil.copyfile(os.path.join(rdir, "a.bin"), os.path.join(ldir, "a.bin"))
        shutil.copyfile(os.path.join(rdir, "sub", "b.bin"), os.path.join(ldir, "sub", "b.bin"))
        with open(os.path.join(ldir, "a.bin"), "r+b") as f:  # damage a.bin only
            f.seek(2 * block)
            f.write(b"\xff" * 64)
        s = self._repair(rdir, ldir, is_dir=True)
        self.assertEqual((s["files"], s["repaired"], s["ok"]), (2, 1, 1))
        self.assertEqual(self.transport.fetched_indexes, [[2]])
        with open(os.path.join(ldir, "a.bin"), "rb") as f:
            self.assertEqual(f.read(), a)
        with open(os.path.join(ldir, "sub", "b.bin"), "rb") as f:
            self.assertEqual(f.read(), b)

    def test_cancel_mid_repair(self):
        block = 512 * 1024
        rfile = os.path.join(self.remote, "c.bin")
        lfile = os.path.join(self.local, "c.bin")
        make_file(rfile, 4, block)
        with open(lfile, "wb") as f:
            f.write(b"\x00" * (4 * block))
        with self.assertRaises(delta_repair.DeltaCancelled):
            delta_repair.repair_paths(
                rfile, lfile, self.transport, block_size=block, batch=1,
                log=self.logs.append, cancel_check=lambda: True)
        self.assertEqual(self.transport.fetched_indexes, [])


# ---------------------------------------------------------------- live server test

LIVE_PORT = 8798


class TestLiveServerRepair(unittest.TestCase):
    """Starts the real server.py stack on 8798 with a loopback SSH transport."""

    @classmethod
    def setUpClass(cls):
        import server as server_mod

        cls.server_mod = server_mod
        cls.dir = tempfile.mkdtemp(prefix="deltalive_")
        cls.remote_dir = os.path.join(cls.dir, "remote")
        cls.local_dir = os.path.join(cls.dir, "local")
        os.makedirs(cls.remote_dir)
        os.makedirs(cls.local_dir)

        # server.py's repair path always uses delta_repair's default 4 MiB blocks,
        # so build an 8 MiB file (2 blocks) and damage inside the SECOND one.
        block = 512 * 1024
        cls.block = block
        rfile = os.path.join(cls.remote_dir, "live.bin")
        content = make_file(rfile, 16, block, seed=3)  # 8 MiB = 2 x 4 MiB delta blocks
        cls.content = content
        with open(rfile, "rb") as f:
            data = bytearray(f.read())
        data[10 * block: 10 * block + 128] = b"\x99" * 128  # damage inside delta block 1
        with open(os.path.join(cls.local_dir, "live.bin"), "wb") as f:
            f.write(data)

        # --- patch points (restored in tearDownClass) ---
        cls._orig_list_remotes = server_mod.list_remotes
        cls._orig_transport = delta_repair.make_ssh_transport
        server_mod.list_remotes = lambda: ["deltatest"]
        server_mod.REMOTE_CFG["deltatest"] = {
            "ssh": "deltatest-host", "remote_os": "windows", "remote_temp": "C:\\tmp",
        }
        cls.loopback = LoopbackTransport()
        delta_repair.make_ssh_transport = lambda host, py: cls.loopback

        from http.server import ThreadingHTTPServer
        cls.httpd = ThreadingHTTPServer(("127.0.0.1", LIVE_PORT), server_mod.Handler)
        cls.httpd.daemon_threads = True
        threading.Thread(target=cls.httpd.serve_forever, daemon=True).start()
        threading.Thread(target=server_mod.worker, name="queue-worker-test", daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()
        del cls.server_mod.REMOTE_CFG["deltatest"]
        cls.server_mod.list_remotes = cls._orig_list_remotes
        delta_repair.make_ssh_transport = cls._orig_transport
        # drop the finished job so other runs start clean
        with cls.server_mod.JOBS_LOCK:
            cls.server_mod.JOBS.clear()
        shutil.rmtree(cls.dir, ignore_errors=True)

    # -- http helpers --
    def _post(self, path, obj):
        req = urllib.request.Request(
            f"http://127.0.0.1:{LIVE_PORT}{path}",
            data=json.dumps(obj).encode(), headers={"Content-Type": "application/json"},
            method="POST")
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return json.loads(r.read()), r.status
        except urllib.error.HTTPError as e:
            return json.loads(e.read()), e.code

    def _get(self, path):
        with urllib.request.urlopen(f"http://127.0.0.1:{LIVE_PORT}{path}", timeout=10) as r:
            return json.loads(r.read())

    def _wait_job(self, jid, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            st = self._get("/api/status")
            for j in st["jobs"]:
                if j["id"] == jid and j["state"] not in ("queued", "running"):
                    return j
            time.sleep(0.2)
        self.fail(f"job {jid} did not finish in {timeout}s")

    def test_repair_mode_end_to_end(self):
        # sanity: port 8787 production server untouched, we live on 8798 only
        rclone_path = "/" + self.remote_dir.replace("\\", "/")
        payload = {
            "mode": "repair",
            "items": [{
                "srcRemote": "deltatest", "srcPath": rclone_path, "name": "live.bin",
                "isDir": False, "size": len(self.content),
                "dstRemote": "local", "dstPath": self.local_dir,
            }],
            "settings": {},
        }
        resp, code = self._post("/api/queue", payload)
        self.assertEqual(code, 200, resp)
        jid = resp["id"]
        job = self._wait_job(jid)
        self.assertEqual(job["state"], "done", job)
        self.assertEqual(job["mode"], "repair")
        with open(os.path.join(self.local_dir, "live.bin"), "rb") as f:
            self.assertEqual(f.read(), self.content)
        self.assertEqual(self.loopback.fetched_indexes, [[1]])  # only the damaged 4 MiB block moved
        log = self._get(f"/api/joblog?id={jid}")["log"]
        self.assertTrue(any("[repair] done:" in ln for ln in log), log)
        self.assertTrue(any("1/2 blocks differ" in ln for ln in log), log)
        self.assertTrue(any("4.0 MiB / 8.0 MiB" in ln for ln in log), log)

    def test_bad_modes_rejected(self):
        item = {"srcRemote": "deltatest", "srcPath": "/x", "name": "a",
                "isDir": False, "size": 1, "dstRemote": "local", "dstPath": self.local_dir}
        for mode in ("sync", "bogus"):  # "" means "copy" by design, not an error
            resp, code = self._post("/api/queue", {"mode": mode, "items": [item], "settings": {}})
            self.assertEqual(code, 400, (mode, resp))
            self.assertIn("error", resp)

    def test_repair_to_remote_dest_fails_clearly(self):
        payload = {
            "mode": "repair",
            "items": [{
                "srcRemote": "local", "srcPath": self.local_dir, "name": "live.bin",
                "isDir": False, "size": 10,
                "dstRemote": "deltatest", "dstPath": "/x",
            }],
            "settings": {},
        }
        resp, code = self._post("/api/queue", payload)
        self.assertEqual(code, 200, resp)
        jid = resp["id"]
        job = self._wait_job(jid)
        self.assertEqual(job["state"], "failed", job)
        log = self._get(f"/api/joblog?id={jid}")["log"]
        self.assertTrue(any("needs a local or SSH remote source and a local destination" in ln for ln in log), log)

    def test_local_to_local_copy_and_repair_end_to_end(self):
        src_dir = os.path.join(self.dir, "usb_e")
        dst_dir = os.path.join(self.dir, "ssd_c")
        os.makedirs(src_dir, exist_ok=True)
        os.makedirs(dst_dir, exist_ok=True)
        src_file = os.path.join(src_dir, "huge.bin")
        dst_file = os.path.join(dst_dir, "huge.bin")
        content = make_file(src_file, 16, self.block, seed=9)  # 8 MiB = 2 x 4 MiB blocks

        # 1. Fresh local->local copy
        payload = {
            "mode": "copy",
            "items": [{
                "srcRemote": "local", "srcPath": src_dir, "name": "huge.bin",
                "isDir": False, "size": len(content),
                "dstRemote": "local", "dstPath": dst_dir,
            }],
            "settings": {},
        }
        resp, code = self._post("/api/queue", payload)
        self.assertEqual(code, 200, resp)
        job = self._wait_job(resp["id"])
        self.assertEqual(job["state"], "done", job)
        with open(dst_file, "rb") as f:
            self.assertEqual(f.read(), content)
        self.assertFalse(os.path.exists(dst_file + ".fastcopy.ckpt"))

        # 2. Corrupt 1 block on destination (like robocopy corruption) and run local->local repair
        with open(dst_file, "r+b") as f:
            f.seek(4 * MiB + 123)
            f.write(b"\xde\xad\xbe\xef" * 16)
        payload["mode"] = "repair"
        resp2, code2 = self._post("/api/queue", payload)
        self.assertEqual(code2, 200, resp2)
        job2 = self._wait_job(resp2["id"])
        self.assertEqual(job2["state"], "done", job2)
        with open(dst_file, "rb") as f:
            self.assertEqual(f.read(), content)
        log2 = self._get(f"/api/joblog?id={resp2['id']}")["log"]
        self.assertTrue(any("4.0 MiB written, 4.0 MiB already valid" in ln for ln in log2), log2)


class TestLocalVerifiedCopy(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="localcopy_")
        self.src = os.path.join(self.dir, "src")
        self.dst = os.path.join(self.dir, "dst")
        os.makedirs(self.src)
        os.makedirs(self.dst)
        self.logs: list[str] = []

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_fresh_copy_and_idempotent_reverify(self):
        block = 64 * 1024
        sf = os.path.join(self.src, "a.bin")
        df = os.path.join(self.dst, "a.bin")
        content = make_file(sf, 10, block, seed=4)
        res = delta_repair.local_verified_copy_file(sf, df, block_size=block, log=self.logs.append)
        self.assertEqual(res["blocks_written"], 10)
        self.assertEqual(res["bytes_written"], len(content))
        self.assertFalse(os.path.exists(df + ".fastcopy.ckpt"))
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)

        # Re-running repair writes 0 bytes
        res2 = delta_repair.local_verified_copy_file(
            sf, df, use_checkpoint=False, block_size=block, log=self.logs.append)
        self.assertEqual(res2["blocks_written"], 0)
        self.assertEqual(res2["bytes_written"], 0)

    def test_corrupt_dest_patches_only_bad_blocks(self):
        block = 64 * 1024
        sf = os.path.join(self.src, "b.bin")
        df = os.path.join(self.dst, "b.bin")
        content = make_file(sf, 20, block, seed=5)
        with open(df, "wb") as f:
            buf = bytearray(content)
            buf[7 * block + 10: 7 * block + 50] = b"\xff" * 40
            f.write(buf + b"\x00" * block)  # also extra trailing garbage
        res = delta_repair.local_verified_copy_file(
            sf, df, use_checkpoint=False, block_size=block, log=self.logs.append)
        self.assertEqual(res["blocks_written"], 1)
        self.assertEqual(res["bytes_written"], block)
        self.assertEqual(os.path.getsize(df), len(content))
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)

    def test_checkpoint_resume_skips_source_reads(self):
        block = 64 * 1024
        sf = os.path.join(self.src, "c.bin")
        df = os.path.join(self.dst, "c.bin")
        content = make_file(sf, 10, block, seed=6)
        calls = [0]

        def cancel_after_4():
            calls[0] += 1
            return calls[0] > 4

        with self.assertRaises(delta_repair.DeltaCancelled):
            delta_repair.local_verified_copy_file(
                sf, df, use_checkpoint=True, block_size=block,
                checkpoint_every=2, cancel_check=cancel_after_4, log=self.logs.append)
        self.assertTrue(os.path.isfile(df + ".fastcopy.ckpt"))

        # Resume should skip already-verified blocks via checkpoint
        res = delta_repair.local_verified_copy_file(
            sf, df, use_checkpoint=True, block_size=block,
            checkpoint_every=2, log=self.logs.append)
        self.assertGreater(res["blocks_ckpt_skipped"], 0)
        self.assertFalse(os.path.exists(df + ".fastcopy.ckpt"))
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)

    def test_flaky_usb_read_retries_and_succeeds(self):
        block = 64 * 1024
        sf = os.path.join(self.src, "usb.bin")
        df = os.path.join(self.dst, "usb.bin")
        content = make_file(sf, 6, block, seed=7)

        real_open = open
        fail_state = {"fails_left": 2}

        class FlakyFile:
            def __init__(self, inner):
                self._inner = inner
                self._pos = 0

            def seek(self, off):
                self._pos = off
                return self._inner.seek(off)

            def read(self, n):
                if self._pos == 2 * block and fail_state["fails_left"] > 0:
                    fail_state["fails_left"] -= 1
                    raise OSError("simulated USB I/O device error")
                return self._inner.read(n)

            def close(self):
                return self._inner.close()

        orig_read_fn = delta_repair.open if hasattr(delta_repair, "open") else None
        import builtins
        orig_builtin_open = builtins.open

        def patched_open(path, mode="r", *a, **kw):
            f = orig_builtin_open(path, mode, *a, **kw)
            if path == sf and mode == "rb":
                return FlakyFile(f)
            return f

        builtins.open = patched_open
        try:
            res = delta_repair.local_verified_copy_file(
                sf, df, block_size=block, read_retries=5,
                sleep_fn=lambda s: None, log=self.logs.append)
        finally:
            builtins.open = orig_builtin_open

        self.assertEqual(fail_state["fails_left"], 0)
        self.assertEqual(res["blocks_written"], 6)
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)
        self.assertTrue(any("read error on usb.bin" in ln for ln in self.logs), self.logs)

    def test_same_file_rejected(self):
        block = 64 * 1024
        sf = os.path.join(self.src, "same.bin")
        make_file(sf, 2, block)
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.local_verified_copy_file(sf, sf, block_size=block)

    def test_folder_local_copy(self):
        block = 64 * 1024
        sdir = os.path.join(self.src, "tree")
        os.makedirs(os.path.join(sdir, "sub"))
        a = make_file(os.path.join(sdir, "a.bin"), 3, block, seed=1)
        b = make_file(os.path.join(sdir, "sub", "b.bin"), 2, block, seed=2)
        ddir = os.path.join(self.dst, "tree")
        summary = delta_repair.local_verified_copy_paths(
            sdir, ddir, is_dir=True, block_size=block, log=self.logs.append)
        self.assertEqual((summary["files"], summary["copied"]), (2, 2))
        with open(os.path.join(ddir, "a.bin"), "rb") as f:
            self.assertEqual(f.read(), a)
        with open(os.path.join(ddir, "sub", "b.bin"), "rb") as f:
            self.assertEqual(f.read(), b)


def bencode(obj) -> bytes:
    """Minimal bencode encoder for building test .torrent files."""
    if isinstance(obj, int):
        return f"i{obj}e".encode()
    if isinstance(obj, bytes):
        return f"{len(obj)}:".encode() + obj
    if isinstance(obj, str):
        b = obj.encode("utf-8")
        return f"{len(b)}:".encode() + b
    if isinstance(obj, list):
        return b"l" + b"".join(bencode(x) for x in obj) + b"e"
    if isinstance(obj, dict):
        items = sorted(
            ((k.encode("utf-8") if isinstance(k, str) else k, v) for k, v in obj.items()),
            key=lambda kv: kv[0],
        )
        return b"d" + b"".join(bencode(k) + bencode(v) for k, v in items) + b"e"
    raise TypeError(type(obj))


def make_single_torrent(name: str, data: bytes, piece_len: int) -> bytes:
    pieces = b"".join(
        hashlib.sha1(data[i:i + piece_len]).digest()
        for i in range(0, len(data), piece_len)
    )
    return bencode({
        b"info": {
            b"name": name.encode("utf-8"),
            b"piece length": piece_len,
            b"length": len(data),
            b"pieces": pieces,
        }
    })


def make_multi_torrent(root_name: str, files: list[tuple[list[str], bytes]], piece_len: int) -> bytes:
    stream = b"".join(d for _, d in files)
    pieces = b"".join(
        hashlib.sha1(stream[i:i + piece_len]).digest()
        for i in range(0, len(stream), piece_len)
    )
    return bencode({
        b"info": {
            b"name": root_name.encode("utf-8"),
            b"piece length": piece_len,
            b"files": [
                {b"length": len(d), b"path": [p.encode("utf-8") for p in parts]}
                for parts, d in files
            ],
            b"pieces": pieces,
        }
    })


class TestTorrentRepair(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="torrenttest_")
        self.src = os.path.join(self.dir, "usb_e")
        self.dst = os.path.join(self.dir, "ssd_c")
        os.makedirs(self.src)
        os.makedirs(self.dst)
        self.logs: list[str] = []

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_single_file_only_bad_piece_read_from_source(self):
        piece_len = 256 * 1024
        sf = os.path.join(self.src, "movie.iso")
        df = os.path.join(self.dst, "movie.iso")
        content = make_file(sf, 8, piece_len, seed=11)  # 8 pieces
        tor = make_single_torrent("movie.iso", content, piece_len)

        # Copy to destination and corrupt ONLY piece 5
        buf = bytearray(content)
        buf[5 * piece_len + 42: 5 * piece_len + 100] = b"\xaa" * 58
        with open(df, "wb") as f:
            f.write(buf)

        # Spy on source reads to prove ONLY piece 5 is read from slow E:
        import builtins
        orig_open = builtins.open
        src_bytes_read = [0]

        class SpyFile:
            def __init__(self, inner):
                self._inner = inner

            def seek(self, off):
                return self._inner.seek(off)

            def read(self, n=-1):
                d = self._inner.read(n)
                src_bytes_read[0] += len(d)
                return d

            def close(self):
                return self._inner.close()

            def __enter__(self):
                return self

            def __exit__(self, *a):
                self.close()

        def spy_open(path, mode="r", *a, **kw):
            f = orig_open(path, mode, *a, **kw)
            if path == sf and mode == "rb":
                return SpyFile(f)
            return f

        builtins.open = spy_open
        try:
            res = delta_repair.torrent_repair_local(
                tor, sf, df, chunk_size=64 * 1024, log=self.logs.append)
        finally:
            builtins.open = orig_open

        self.assertEqual(res["pieces_total"], 8)
        self.assertEqual(res["pieces_ok"], 7)
        self.assertEqual(res["pieces_repaired"], 1)
        self.assertEqual(src_bytes_read[0], piece_len)  # ONLY 1 piece read from slow source!
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)

        # Second run: 0 bytes read from source!
        src_bytes_read[0] = 0
        builtins.open = spy_open
        try:
            res2 = delta_repair.torrent_repair_local(
                tor, sf, df, chunk_size=64 * 1024, log=self.logs.append)
        finally:
            builtins.open = orig_open
        self.assertEqual(res2["pieces_repaired"], 0)
        self.assertEqual(src_bytes_read[0], 0)

    def test_multi_file_torrent_folder_and_single_file(self):
        piece_len = 128 * 1024
        sdir = os.path.join(self.src, "pack")
        ddir = os.path.join(self.dst, "pack")
        os.makedirs(os.path.join(sdir, "sub"))
        os.makedirs(os.path.join(ddir, "sub"))
        # Sizes intentionally cross piece boundaries
        a = make_file(os.path.join(sdir, "a.bin"), 3, 64 * 1024, seed=1)       # 192 KiB
        b = make_file(os.path.join(sdir, "sub", "b.bin"), 5, 64 * 1024, seed=2)  # 320 KiB
        tor = make_multi_torrent("pack", [(["a.bin"], a), (["sub", "b.bin"], b)], piece_len)

        # Corrupt middle of b.bin on dst
        shutil.copyfile(os.path.join(sdir, "a.bin"), os.path.join(ddir, "a.bin"))
        bbuf = bytearray(b)
        bbuf[100 * 1024: 100 * 1024 + 50] = b"\x55" * 50
        with open(os.path.join(ddir, "sub", "b.bin"), "wb") as f:
            f.write(bbuf)

        res = delta_repair.torrent_repair_local(
            tor, sdir, ddir, is_dir=True, chunk_size=64 * 1024, log=self.logs.append)
        self.assertEqual(res["pieces_repaired"], 1)
        with open(os.path.join(ddir, "sub", "b.bin"), "rb") as f:
            self.assertEqual(f.read(), b)

        # Now corrupt b.bin again and repair by selecting ONLY b.bin (not the folder)
        with open(os.path.join(ddir, "sub", "b.bin"), "wb") as f:
            f.write(bbuf)
        res2 = delta_repair.torrent_repair_local(
            tor, os.path.join(sdir, "sub", "b.bin"), os.path.join(ddir, "sub", "b.bin"),
            is_dir=False, chunk_size=64 * 1024, log=self.logs.append)
        self.assertEqual(res2["pieces_repaired"], 1)
        with open(os.path.join(ddir, "sub", "b.bin"), "rb") as f:
            self.assertEqual(f.read(), b)

    def test_live_server_torrent_b64_and_path(self):
        # Verify server.py /api/queue accepts torrentB64 and torrentPath cleanly
        import server as server_mod
        piece_len = 256 * 1024
        sf = os.path.join(self.src, "game.pkg")
        df = os.path.join(self.dst, "game.pkg")
        content = make_file(sf, 4, piece_len, seed=13)
        tor = make_single_torrent("game.pkg", content, piece_len)
        tor_path = os.path.join(self.dir, "game.torrent")
        with open(tor_path, "wb") as f:
            f.write(tor)

        # Corrupt piece 2 on destination
        buf = bytearray(content)
        buf[2 * piece_len: 2 * piece_len + 32] = b"\x00" * 32
        with open(df, "wb") as f:
            f.write(buf)

        # Test direct api_queue validation + run_item with torrentPath
        resp, code = server_mod.api_queue({
            "mode": "repair",
            "items": [{
                "srcRemote": "local", "srcPath": self.src, "name": "game.pkg",
                "isDir": False, "size": len(content),
                "dstRemote": "local", "dstPath": self.dst,
            }],
            "settings": {},
            "torrentPath": tor_path,
        })
        self.assertEqual(code, 200, resp)
        with server_mod.JOBS_LOCK:
            job = next(j for j in server_mod.JOBS if j["id"] == resp["id"])
            server_mod.JOBS.remove(job)
        rc = server_mod.run_item(job, job["items"][0])
        self.assertEqual(rc, 0, job["log"])
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)
        self.assertTrue(any("1 repaired" in ln for ln in job["log"]), job["log"])

        # Also test torrentB64 validation
        resp2, code2 = server_mod.api_queue({
            "mode": "repair",
            "items": [{
                "srcRemote": "local", "srcPath": self.src, "name": "game.pkg",
                "isDir": False, "size": len(content),
                "dstRemote": "local", "dstPath": self.dst,
            }],
            "settings": {},
            "torrentB64": base64.b64encode(tor).decode("ascii"),
            "torrentName": "game.torrent",
        })
        self.assertEqual(code2, 200, resp2)
        with server_mod.JOBS_LOCK:
            job2 = next(j for j in server_mod.JOBS if j["id"] == resp2["id"])
            server_mod.JOBS.remove(job2)
        rc2 = server_mod.run_item(job2, job2["items"][0])
        self.assertEqual(rc2, 0, job2["log"])
        self.assertTrue(any("0 repaired" in ln for ln in job2["log"]), job2["log"])


class TestChecksumVerifyAndRepair(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="cksumtest_")
        self.src = os.path.join(self.dir, "src")
        self.dst = os.path.join(self.dir, "dst")
        self.other = os.path.join(self.dir, "somewhere_else")
        os.makedirs(self.src)
        os.makedirs(self.dst)
        os.makedirs(self.other)
        self.logs: list[str] = []

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_parse_sfv_md5_sha256_and_bsd_formats(self):
        sfv = b"; generated by test\r\nmy file 01.rar 0a1b2c3d\r\nsub\\part2.rar DEADBEEF\r\n"
        e_sfv = delta_repair.parse_checksum_file(sfv, "release.sfv")
        self.assertEqual(len(e_sfv), 2)
        strip = lambda e: {k: v for k, v in e.items() if k != "parts"}
        e_sfv = [strip(e) for e in e_sfv]
        self.assertEqual(e_sfv[0], {"path": "my file 01.rar", "algo": "crc32", "hash": "0a1b2c3d"})
        self.assertEqual(e_sfv[1], {"path": "sub/part2.rar", "algo": "crc32", "hash": "deadbeef"})

        sha256 = (
            b"# comment\n"
            + ("a" * 64 + " *disc1/data.bin\n").encode()
            + ("SHA256 (disc2/extra.bin) = " + "B" * 64 + "\n").encode()
        )
        e_sha = delta_repair.parse_checksum_file(sha256, "SHA256SUMS")
        self.assertEqual(len(e_sha), 2)
        e_sha = [strip(e) for e in e_sha]
        self.assertEqual(e_sha[0], {"path": "disc1/data.bin", "algo": "sha256", "hash": "a" * 64})
        self.assertEqual(e_sha[1], {"path": "disc2/extra.bin", "algo": "sha256", "hash": "b" * 64})

    def test_external_sfv_in_different_folder_repairs_only_bad_files(self):
        sdir = os.path.join(self.src, "Release")
        ddir = os.path.join(self.dst, "Release")
        os.makedirs(os.path.join(sdir, "sub"))
        os.makedirs(os.path.join(ddir, "sub"))

        d1 = make_file(os.path.join(sdir, "good file.bin"), 2, 64 * 1024, seed=1)
        d2 = make_file(os.path.join(sdir, "sub", "bad.bin"), 2, 64 * 1024, seed=2)
        crc1 = f"{zlib.crc32(d1) & 0xffffffff:08x}"
        crc2 = f"{zlib.crc32(d2) & 0xffffffff:08x}"

        # Put .sfv in a completely different folder
        sfv_bytes = f"good file.bin {crc1}\nsub\\bad.bin {crc2}\n".encode("utf-8")
        sfv_path = os.path.join(self.other, "external.sfv")
        with open(sfv_path, "wb") as f:
            f.write(sfv_bytes)

        # Copy both to dst, then corrupt ONLY sub/bad.bin
        shutil.copyfile(os.path.join(sdir, "good file.bin"), os.path.join(ddir, "good file.bin"))
        with open(os.path.join(ddir, "sub", "bad.bin"), "wb") as f:
            f.write(b"\x00" * len(d2))

        res = delta_repair.checksum_repair_local(
            sdir, ddir, is_dir=True, manifest_bytes=sfv_bytes, manifest_name="external.sfv",
            block_size=64 * 1024, log=self.logs.append)
        self.assertEqual((res["files"], res["ok"], res["repaired"]), (2, 1, 1))
        self.assertEqual(res["bytes_written"], len(d2))
        with open(os.path.join(ddir, "sub", "bad.bin"), "rb") as f:
            self.assertEqual(f.read(), d2)

    def test_inline_subfolders_verify_mode_via_server(self):
        import server as server_mod
        rel_dir = os.path.join(self.src, "Pack")
        sub_dir = os.path.join(rel_dir, "cd1")
        os.makedirs(sub_dir)
        a = make_file(os.path.join(sub_dir, "track01.bin"), 1, 64 * 1024, seed=3)
        b = make_file(os.path.join(sub_dir, "track02.bin"), 1, 64 * 1024, seed=4)
        sha_a = hashlib.sha256(a).hexdigest()
        sha_b = hashlib.sha256(b).hexdigest()
        # Inline .sha256 inside subfolder cd1/
        with open(os.path.join(sub_dir, "tracks.sha256"), "w", encoding="utf-8") as f:
            f.write(f"{sha_a}  track01.bin\n{sha_b}  track02.bin\n")

        # 1. Verify Source via server.py (no destination needed, auto-discovers inline .sha256)
        resp, code = server_mod.api_queue({
            "mode": "verify",
            "items": [{
                "srcRemote": "local", "srcPath": self.src, "name": "Pack",
                "isDir": True, "size": 0,
            }],
            "settings": {},
        })
        self.assertEqual(code, 200, resp)
        with server_mod.JOBS_LOCK:
            job = next(j for j in server_mod.JOBS if j["id"] == resp["id"])
            server_mod.JOBS.remove(job)
        rc = server_mod.run_item(job, job["items"][0])
        self.assertEqual(rc, 0, job["log"])

        # 2. Corrupt track02.bin and re-verify -> should fail clearly (rc=1)
        with open(os.path.join(sub_dir, "track02.bin"), "r+b") as f:
            f.write(b"\xff" * 16)
        rc2 = server_mod.run_item(job, job["items"][0])
        self.assertEqual(rc2, 1, job["log"])
        self.assertTrue(any("CORRUPT (SHA256 mismatch)" in ln for ln in job["log"]), job["log"])


class TestCLI(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="clitest_")
        self.src = os.path.join(self.dir, "src")
        self.dst = os.path.join(self.dir, "dst")
        os.makedirs(self.src)
        os.makedirs(self.dst)
        self.cli = os.path.join(HERE, "fastcopy.py")

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _run(self, *args):
        return subprocess.run(
            [sys.executable, self.cli, *args],
            capture_output=True, text=True, encoding="utf-8", errors="replace",
        )

    def test_cli_copy_verify_and_torrent_repair_json(self):
        piece_len = 256 * 1024
        sf = os.path.join(self.src, "disk.iso")
        content = make_file(sf, 4, piece_len, seed=21)
        tor = make_single_torrent("disk.iso", content, piece_len)
        tor_path = os.path.join(self.dir, "disk.torrent")
        with open(tor_path, "wb") as f:
            f.write(tor)

        # 1. copy into destination folder with --json
        p1 = self._run("copy", sf, self.dst, "--block-size", "1", "--json")
        self.assertEqual(p1.returncode, 0, p1.stderr + p1.stdout)
        j1 = json.loads(p1.stdout)
        self.assertTrue(j1["success"])
        df = os.path.join(self.dst, "disk.iso")
        self.assertTrue(os.path.isfile(df))

        # 2. verify OK -> exit code 0
        p2 = self._run("verify", df, "-m", tor_path, "--json")
        self.assertEqual(p2.returncode, 0, p2.stderr + p2.stdout)
        self.assertTrue(json.loads(p2.stdout)["success"])

        # 3. corrupt piece 1 -> verify fails with exit code 1
        with open(df, "r+b") as f:
            f.seek(piece_len + 10)
            f.write(b"\xfe" * 32)
        p3 = self._run("verify", df, "-m", tor_path, "--json")
        self.assertEqual(p3.returncode, 1, p3.stderr + p3.stdout)
        j3 = json.loads(p3.stdout)
        self.assertFalse(j3["success"])
        self.assertEqual(j3["bad"], 1)

        # 4. repair via .torrent -> patches only piece 1, exit code 0
        p4 = self._run("repair", sf, self.dst, "-m", tor_path, "--block-size", "1", "--json")
        self.assertEqual(p4.returncode, 0, p4.stderr + p4.stdout)
        j4 = json.loads(p4.stdout)
        self.assertTrue(j4["success"])
        self.assertEqual(j4["pieces_repaired"], 1)
        with open(df, "rb") as f:
            self.assertEqual(f.read(), content)

    def test_cli_verify_inline_sfv_and_repair(self):
        sdir = os.path.join(self.src, "Rel")
        ddir = os.path.join(self.dst, "Rel")
        os.makedirs(sdir)
        os.makedirs(ddir)
        a = make_file(os.path.join(sdir, "a.bin"), 1, 64 * 1024, seed=1)
        b = make_file(os.path.join(sdir, "b.bin"), 1, 64 * 1024, seed=2)
        sfv_path = os.path.join(sdir, "rel.sfv")
        with open(sfv_path, "w", encoding="utf-8") as f:
            f.write(f"a.bin {zlib.crc32(a) & 0xffffffff:08x}\n")
            f.write(f"b.bin {zlib.crc32(b) & 0xffffffff:08x}\n")

        # Auto-discover inline .sfv
        p1 = self._run("verify", sdir, "--json")
        self.assertEqual(p1.returncode, 0, p1.stderr + p1.stdout)
        self.assertTrue(json.loads(p1.stdout)["success"])

        # Corrupt b.bin on destination, repair via -m sfv_path
        shutil.copyfile(os.path.join(sdir, "a.bin"), os.path.join(ddir, "a.bin"))
        with open(os.path.join(ddir, "b.bin"), "wb") as f:
            f.write(b"\x00" * len(b))
        p2 = self._run("repair", sdir, ddir, "-m", sfv_path, "--json")
        self.assertEqual(p2.returncode, 0, p2.stderr + p2.stdout)
        j2 = json.loads(p2.stdout)
        self.assertEqual(j2["repaired"], 1)
        with open(os.path.join(ddir, "b.bin"), "rb") as f:
            self.assertEqual(f.read(), b)

    def test_cli_dry_run_and_safety_checks(self):
        piece_len = 256 * 1024
        sf = os.path.join(self.src, "dry.iso")
        content = make_file(sf, 4, piece_len, seed=31)
        tor = make_single_torrent("dry.iso", content, piece_len)
        tor_path = os.path.join(self.dir, "dry.torrent")
        with open(tor_path, "wb") as f:
            f.write(tor)

        # 1. copy --dry-run writes nothing
        p1 = self._run("copy", sf, self.dst, "--dry-run", "--json")
        self.assertEqual(p1.returncode, 0, p1.stderr + p1.stdout)
        j1 = json.loads(p1.stdout)
        self.assertTrue(j1["dry_run"])
        self.assertFalse(os.path.exists(os.path.join(self.dst, "dry.iso")))

        # 2. repair --dry-run with .torrent reports bad pieces without modifying destination
        df = os.path.join(self.dst, "dry.iso")
        buf = bytearray(content)
        buf[2 * piece_len: 2 * piece_len + 16] = b"\x00" * 16
        with open(df, "wb") as f:
            f.write(buf)
        p2 = self._run("repair", sf, self.dst, "-m", tor_path, "-n", "--json")
        self.assertEqual(p2.returncode, 0, p2.stderr + p2.stdout)
        j2 = json.loads(p2.stdout)
        self.assertTrue(j2["dry_run"])
        self.assertEqual(j2["bad"], 1)
        with open(df, "rb") as f:
            self.assertEqual(f.read(), bytes(buf))  # untouched!

        # 3. Safety checks: folder copied into itself & protected Windows path
        nested = os.path.join(self.src, "sub")
        os.makedirs(nested, exist_ok=True)
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.check_local_transfer_safety(self.src, nested, is_dir=True)
        if os.name == "nt":
            sys_drive = os.environ.get("SystemDrive", "C:").rstrip("\\") + "\\"
            with self.assertRaises(delta_repair.DeltaError):
                delta_repair.check_local_transfer_safety(sf, os.path.join(sys_drive, "Windows", "dry.iso"), is_dir=False)


class TestSafetyAndLooseMatching(unittest.TestCase):
    """Path traversal, loose folder matching, unrelated-file guard, origin checks, damage map."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="safety_")
        self.logs: list[str] = []

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def _mk(self, *parts, data=b"x"):
        p = os.path.join(self.dir, *parts)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        with open(p, "wb") as f:
            f.write(data)
        return p

    # -- untrusted manifest paths --
    def test_traversal_rejected_in_sfv_and_torrent(self):
        for bad in ("../evil.bin", "a/../../evil.bin", "sub/CON", "x/y:stream"):
            with self.assertRaises(delta_repair.DeltaError, msg=bad):
                delta_repair.parse_checksum_file(f"{bad} 0a1b2c3d\n".encode(), "x.sfv")
        tor = make_multi_torrent("Rel", [(["..", "evil.bin"], b"abc")], 16 * 1024)
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.parse_torrent(tor)
        # absolute paths are treated as relative (and matched loosely), never as absolute
        e = delta_repair.parse_checksum_file(b"0a1b2c3d  C:/dl/Rel/a.bin\n", "x.txt")
        self.assertEqual(e[0]["parts"], ["dl", "Rel", "a.bin"])

    def test_checksum_repair_with_root_prefixed_entries_and_missing_dest(self):
        src = os.path.join(self.dir, "E", "Release")
        a = self._mk("E", "Release", "a.bin", data=b"hello" * 1000)
        crc = f"{zlib.crc32(open(a, 'rb').read()) & 0xffffffff:08x}"
        dst = os.path.join(self.dir, "C", "Games", "Release")
        delta_repair.checksum_repair_local(src, dst, is_dir=True,
                                           manifest_bytes=f"Release/a.bin {crc}\n".encode(),
                                           manifest_name="r.sfv", log=self.logs.append)
        self.assertTrue(os.path.isfile(os.path.join(dst, "a.bin")))
        self.assertFalse(os.path.exists(os.path.join(dst, "Release")))

    def test_single_file_with_unrelated_manifest_errors(self):
        f = self._mk("E", "one.bin")
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.checksum_verify_local(f, manifest_bytes=b"a.bin 0a1b2c3d\nb.bin 0a1b2c3d\n",
                                               manifest_name="x.sfv")

    def test_sha256sums_autodiscovered_and_extra_files_reported(self):
        rel = os.path.join(self.dir, "Rel")
        d = self._mk("Rel", "a.bin", data=b"abc" * 100)
        self._mk("Rel", "stray.txt", data=b"?")
        with open(os.path.join(rel, "SHA256SUMS"), "w") as fh:
            fh.write(f"{hashlib.sha256(open(d, 'rb').read()).hexdigest()}  a.bin\n")
        res = delta_repair.checksum_verify_local(rel, is_dir=True, log=self.logs.append)
        self.assertEqual((res["ok"], res["bad"], res["extra"]), (1, 0, 1))
        self.assertEqual(res["extra_items"], ["stray.txt"])

    def test_b2sum_in_generic_txt_is_accepted(self):
        d = self._mk("b2", "a.bin", data=b"blake" * 99)
        digest = hashlib.blake2b(open(d, "rb").read()).hexdigest()
        res = delta_repair.checksum_verify_local(
            d, manifest_bytes=f"{digest}  a.bin\n".encode(), manifest_name="hashes.txt")
        self.assertEqual(res["ok"], 1)

    # -- loose torrent layout --
    def _torrent_tree(self):
        pl = 16 * 1024
        f1 = bytes((i * 7) % 251 for i in range(pl * 3 + 100))
        f2 = bytes((i * 11) % 251 for i in range(pl * 2 + 7))
        f3 = bytes((i * 13) % 251 for i in range(pl + 5))
        files = [(["disc1", "a.bin"], f1), (["disc1", "b.bin"], f2), (["disc2", "c.bin"], f3)]
        tor = make_multi_torrent("Release", files, pl)
        for parts, data in files:
            self._mk("E", "dl", "Release", *parts, data=data)
        return tor, files

    def test_torrent_verify_parent_root_and_inside_selection(self):
        tor, files = self._torrent_tree()
        root = os.path.join(self.dir, "E", "dl", "Release")
        for sel in (root, os.path.dirname(root)):          # the root itself, or its parent
            res = delta_repair.torrent_verify_local(tor, sel, is_dir=True, log=self.logs.append)
            self.assertEqual((res["bad"], res["missing"]), (0, 0), (sel, self.logs[-3:]))
        res = delta_repair.torrent_verify_local(tor, os.path.join(root, "disc1"), is_dir=True,
                                                log=self.logs.append)   # inside it
        self.assertEqual((res["bad"], res["missing"]), (0, 0), self.logs[-3:])
        self.assertGreater(res["total"], 0)

    def test_torrent_repair_from_inside_subfolder_and_single_deep_file(self):
        tor, files = self._torrent_tree()
        root = os.path.join(self.dir, "E", "dl", "Release")
        # user browsed INTO Release and selected disc1; destination folder C:\Games
        dst_games = os.path.join(self.dir, "C", "Games")
        os.makedirs(dst_games)
        res = delta_repair.torrent_repair_local(tor, os.path.join(root, "disc1"),
                                                os.path.join(dst_games, "disc1"), is_dir=True,
                                                log=self.logs.append)
        self.assertGreater(res["pieces_repaired"], 0)
        for name, (_, data) in zip(("a.bin", "b.bin"), files[:2]):
            with open(os.path.join(dst_games, "disc1", name), "rb") as fh:
                self.assertEqual(fh.read(), data)
        self.assertFalse(os.path.exists(os.path.join(dst_games, "disc2")))
        # single deep file into a flat destination; neighbours are read from the source
        flat = os.path.join(self.dir, "C", "flat")
        os.makedirs(flat)
        delta_repair.torrent_repair_local(tor, os.path.join(root, "disc2", "c.bin"),
                                          os.path.join(flat, "c.bin"), log=self.logs.append)
        with open(os.path.join(flat, "c.bin"), "rb") as fh:
            self.assertEqual(fh.read(), files[2][1])

    def test_zero_length_torrent_file_created(self):
        pl = 16 * 1024
        files = [(["a.bin"], b"q" * (pl + 3)), (["empty.txt"], b"")]
        tor = make_multi_torrent("Z", files, pl)
        src = os.path.join(self.dir, "E", "Z")
        for parts, data in files:
            self._mk("E", "Z", *parts, data=data)
        dst = os.path.join(self.dir, "C", "Z")
        os.makedirs(dst)
        with open(os.path.join(dst, "a.bin"), "wb") as fh:
            fh.write(files[0][1])
        delta_repair.torrent_repair_local(tor, src, dst, is_dir=True)
        self.assertTrue(os.path.isfile(os.path.join(dst, "empty.txt")))

    # -- unrelated destination guard / force / verify-after --
    def test_unrelated_destination_refused_unless_forced(self):
        blk = 64 * 1024
        src = os.path.join(self.dir, "s.bin")
        dst = os.path.join(self.dir, "d.bin")
        content = make_file(src, 8, blk, seed=5)
        make_file(dst, 8, blk, seed=99)                       # same name/size, different file
        with self.assertRaises(delta_repair.DeltaUnrelated):
            delta_repair.local_verified_copy_file(src, dst, block_size=blk)
        with open(dst, "rb") as fh:
            self.assertNotEqual(fh.read(), content)           # nothing written
        delta_repair.local_verified_copy_file(src, dst, block_size=blk, force=True, verify_after=True)
        with open(dst, "rb") as fh:
            self.assertEqual(fh.read(), content)
        # an all-zero placeholder (preallocated / failed copy) is not "unrelated"
        with open(dst, "wb") as fh:
            fh.write(b"\x00" * len(content))
        delta_repair.local_verified_copy_file(src, dst, block_size=blk)

    def test_free_space_check(self):
        with self.assertRaises(delta_repair.DeltaError):
            delta_repair.require_free_space(os.path.join(self.dir, "nope", "x.bin"), 1 << 62)
        delta_repair.require_free_space(os.path.join(self.dir, "x.bin"), 0)

    def test_transfer_warnings(self):
        src = self._mk("s", "thing.dll", data=b"a" * 10)
        dst = self._mk("d", "thing.dll", data=b"b" * (3 * 1024 * 1024))
        w = delta_repair.transfer_warnings(src, dst)
        self.assertTrue(any("program/system-type" in x for x in w), w)
        self.assertTrue(any("LARGER" in x for x in w), w)
        self.assertEqual(delta_repair.transfer_warnings(src, os.path.join(self.dir, "d", "new.bin")), [])

    # -- damage map --
    def test_damage_map_tracks_repaired_blocks(self):
        blk = 64 * 1024
        src = os.path.join(self.dir, "s.bin")
        dst = os.path.join(self.dir, "d.bin")
        content = make_file(src, 8, blk, seed=5)
        buf = bytearray(content)
        buf[3 * blk + 5] ^= 0xFF
        with open(dst, "wb") as fh:
            fh.write(buf)
        m = delta_repair.DamageMap(max_cells=4)
        delta_repair.local_verified_copy_file(src, dst, block_size=blk, map_cb=m)
        snap = m.snapshot()
        self.assertEqual(snap["n"], 8)
        self.assertEqual(snap["totals"], {"o": 7, "R": 1})
        self.assertEqual(snap["cells"], "oRoo")

    # -- HTTP hardening + confirmation --
    def test_origin_and_content_type_checks_and_confirm_flow(self):
        import server as server_mod
        from http.server import ThreadingHTTPServer
        port = LIVE_PORT + 2
        httpd = ThreadingHTTPServer(("127.0.0.1", port), server_mod.Handler)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        try:
            def call(path, body=None, headers=None):
                req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=body,
                                             headers=headers or {}, method="POST" if body is not None else "GET")
                try:
                    with urllib.request.urlopen(req, timeout=10) as r:
                        return r.status
                except urllib.error.HTTPError as e:
                    return e.code
            self.assertEqual(call("/api/status"), 200)
            self.assertEqual(call("/api/status", headers={"Host": "evil.example:80"}), 403)
            self.assertEqual(call("/api/queue", b"{}", {"Content-Type": "text/plain"}), 415)
            self.assertEqual(call("/api/queue", b"{}", {"Content-Type": "application/json",
                                                         "Origin": "http://evil.example"}), 403)
        finally:
            httpd.shutdown()
            httpd.server_close()

        src_dir = os.path.join(self.dir, "s")
        dst_dir = os.path.join(self.dir, "d")
        self._mk("s", "thing.dll", data=b"a" * 10)
        self._mk("d", "thing.dll", data=b"b" * 10)
        payload = {"mode": "repair", "settings": {}, "items": [{
            "srcRemote": "local", "srcPath": src_dir, "name": "thing.dll", "isDir": False,
            "size": 10, "dstRemote": "local", "dstPath": dst_dir}]}
        resp, code = server_mod.api_queue(dict(payload))
        self.assertEqual(code, 409, resp)
        self.assertTrue(resp["confirm"])
        resp, code = server_mod.api_queue({**payload, "confirmed": True})
        self.assertEqual(code, 200, resp)
        server_mod.api_action({"id": resp["id"], "action": "cancel"})


if __name__ == "__main__":
    unittest.main(verbosity=2)

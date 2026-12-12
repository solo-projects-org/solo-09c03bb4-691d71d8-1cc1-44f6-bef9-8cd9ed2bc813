#!/usr/bin/env python3
"""Empirically check the bounded-memory requirement.

Starts the service as a subprocess (unless BASE_URL is set), feeds N
fixed-length lines in fixed-size chunks without claiming them, and samples
the server process RSS from /proc.  The requirement: with fixed chunk size
and fixed max line length, RSS must not grow linearly with backlog count.

Usage:
    python3 scripts/memory_check.py [N_LINES]
    BASE_URL=http://127.0.0.1:8080 python3 scripts/memory_check.py 100000
"""

import json
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
PORT = int(os.environ.get("MEMCHECK_PORT", "18091"))
CHUNK = 8192
LINE = '<line role="甲">第{i}句固定长度台词，用于内存压测 abcdefghijklmnopqrstuvwxyz</line>'


def rss_kib(pid: int):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except OSError:
        return None
    return None


def post_json(base, path, data=None):
    payload = json.dumps(data or {}).encode()
    req = urllib.request.Request(
        base + path, data=payload, method="POST",
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode())


def post_raw(base, path, raw: bytes):
    req = urllib.request.Request(
        base + path, data=raw, method="POST",
        headers={"Content-Type": "application/octet-stream"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status


def get_json(base, path):
    with urllib.request.urlopen(base + path, timeout=10) as resp:
        return json.loads(resp.read().decode())


def wait_health(base, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            with urllib.request.urlopen(base + "/healthz", timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:
            time.sleep(0.3)
    return False


def main(argv):
    n = int(argv[1]) if len(argv) > 1 else 100_000
    external_base = os.environ.get("BASE_URL", "").rstrip("/")
    base = external_base or f"http://127.0.0.1:{PORT}"

    proc = None
    pid = None
    log_fh = None
    if not external_base:
        tmpdir = tempfile.mkdtemp(prefix="rp-memcheck-")
        env = dict(os.environ, RADIO_SPOOL_DIR=tmpdir, PORT=str(PORT))
        log_fh = open(Path(tmpdir) / "server.log", "w", encoding="utf-8")
        proc = subprocess.Popen(
            [sys.executable, "-m", "radio_play.server", "--port", str(PORT),
             "--spool-dir", tmpdir],
            cwd=str(REPO), env=env,
            stdout=log_fh, stderr=subprocess.STDOUT, text=True)
        pid = proc.pid
        if not wait_health(base):
            print("server failed to start; recent log:")
            print((Path(tmpdir) / "server.log").read_text(errors="replace")[-4000:])
            return 2
    elif not wait_health(base):
        print(f"cannot reach {base}")
        return 2

    try:
        targets = sorted({max(1, n // 5), max(1, n // 2), n})
        rss_samples = {}

        post_json(base, "/api/reset")
        post_raw(base, "/api/feed", b"<play>")
        buf = bytearray()
        done = 0
        for target in targets:
            while done < target:
                done += 1
                buf.extend(LINE.format(i=done).encode("utf-8"))
                while len(buf) >= CHUNK:
                    post_raw(base, "/api/feed", bytes(buf[:CHUNK]))
                    del buf[:CHUNK]
            if buf:
                post_raw(base, "/api/feed", bytes(buf))
                buf.clear()
            time.sleep(0.2)  # let SQLite/allocator settle
            if pid:
                rss_samples[target] = rss_kib(pid)

        post_raw(base, "/api/feed", b"</play>")
        post_json(base, "/api/finish")
        state = get_json(base, "/api/state")

        print(f"fed {n} lines; closed={state['stats']['closed_lines']} "
              f"delivered={state['stats']['delivered_lines']}")
        if not pid:
            print("(external BASE_URL; RSS not measurable from this script)")
            return 0

        print("RSS samples (KiB) at backlog depth:")
        for k in targets:
            rss = rss_samples[k]
            print(f"  lines={k:>7d}  VmRSS={rss} KiB "
                  f"({(rss or 0) / 1024:.1f} MiB)")
        first, last = rss_samples[targets[0]], rss_samples[n]
        growth_mib = (last - first) / 1024 if first and last else -1
        print(f"RSS growth {targets[0]} -> {n} lines: {growth_mib:.1f} MiB")

        # ---- dictionary phase: many lexemes + a large re-record queue -----
        # Deliver every line (one role -> one voice), then upload a big PLS
        # lexicon whose shared entry changes every line.  RSS must stay flat
        # across the upload, the whole-dict swap and queue draining.
        dict_rss = {}
        post_json(base, "/api/assign", {"role": "甲", "voice": "v1"})
        for _ in range(n + 1):
            claimed = get_json(base, "/api/claim")["line"]
            if claimed is None:
                break
        rss_after_claim = rss_kib(pid)

        n_entries = max(1000, n // 10)
        head = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<lexicon xmlns="http://www.w3.org/2005/01/pronunciation-lexicon">'
            '<lexeme><grapheme>台词</grapheme><alias>台辞</alias></lexeme>'
        ).encode()
        tail = b"</lexicon>"
        body = "".join(
            f"<lexeme><grapheme>词{i:06d}</grapheme>"
            f"<alias>替{i:06d}</alias></lexeme>" for i in range(n_entries)
        ).encode()
        doc = head + body + tail
        buf = bytearray(doc)
        while buf:
            piece = bytes(buf[:CHUNK])
            del buf[:CHUNK]
            post_raw(base, "/api/dict/feed", piece)
        dict_rss["uploaded"] = rss_kib(pid)
        finished = post_json(base, "/api/dict/finish")
        dict_rss["swapped"] = rss_kib(pid)
        pending = finished["pending_rerecord"]
        print(f"dictionary: entries={n_entries + 1} pending_rerecord={pending}")

        # Drain half the queue, sample RSS, then drain the rest.
        drained = 0
        target_half = max(1, pending // 2)
        while drained < target_half:
            if post_json(base, "/api/rerecord/claim", {})["line"] is None:
                break
            drained += 1
        dict_rss["half_drained"] = rss_kib(pid)
        while post_json(base, "/api/rerecord/claim", {})["line"] is not None:
            pass
        dict_rss["drained"] = rss_kib(pid)
        print("RSS samples (KiB) across dictionary phase:")
        for label, value in dict_rss.items():
            print(f"  {label:>12s}  VmRSS={value} KiB "
                  f"({(value or 0) / 1024:.1f} MiB)")

        dict_growth = ((dict_rss["drained"] or 0) - (rss_after_claim or 0)) / 1024
        print(f"RSS growth across dictionary phase: {dict_growth:.1f} MiB")
        # Generous thresholds: Python + SQLite baseline with bounded caches;
        # neither line count nor entry count may inflate the heap.
        ok_lines = last is not None and last < 200 * 1024 and growth_mib < 60
        ok_dict = (
            dict_rss["drained"] is not None
            and dict_rss["drained"] < 220 * 1024
            and dict_growth < 80
        )
        ok = ok_lines and ok_dict
        print("MEMORY CHECK:", "PASS" if ok else "REVIEW (inspect numbers)")
        return 0 if ok else 1
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
        if log_fh is not None:
            log_fh.close()


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))

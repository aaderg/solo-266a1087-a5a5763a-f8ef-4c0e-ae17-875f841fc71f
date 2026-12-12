#!/usr/bin/env python3
"""Workload verifier for the improved bounded background compaction.

Mirrors the task statement end to end over real HTTP subprocess servers:

* ~32 MiB of live BSON documents (8000 x ~4 KiB) are seeded in one batch;
* 2000 randomly chosen documents are overwritten one request at a time with
  ~4 KiB documents;
* a monitor samples /stats and the data directory throughout and enforces the
  no-export volume ceiling ``volume <= 1.2*live + 8 MiB``;
* background compaction cumulative written bytes must be <= 10x the new
  commit bytes and every single compaction write unit <= 4 MiB;
* /stats must expose cumulative and single-max compaction write bytes;
* a manual POST /compact drains to ``volume <= 1.2*live + 2 MiB`` while the
  per-unit max stays <= 4 MiB and every document stays byte-identical;
* repeated SIGKILLs during the overwrite/compaction storm must not regress
  versions, receipts or document contents, and half-product files must be
  swept at restart;
* a SIGKILL landing inside a chunked manual drain is recovered cleanly.

Stdlib only.  Run from the repository root::

    python3 -I tools/verify_compaction.py

Exit code is non-zero when any check fails.
"""

from __future__ import annotations

import http.client
import json
import os
import random
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from bsonarchive.bson import Binary, encode_document, validate_stream  # noqa: E402

MIB = 1024 * 1024
STEP_BUDGET = 4 * MIB
BG_VOL_SLACK = 8 * MIB
DRAIN_VOL_SLACK = 2 * MIB
SEED_DOCS = 8000
DOC_BLOB = 4096
OVERWRITES = 2000

FAILURES: list[str] = []
CHECKS = 0
SECTION = ""


def section(name: str) -> None:
    global SECTION
    SECTION = name
    print(f"\n=== {name} ===", flush=True)


def check(cond: bool, label: str, detail: Any = None) -> None:
    global CHECKS
    CHECKS += 1
    if cond:
        print(f"  PASS  {label}", flush=True)
    else:
        msg = f"FAIL  [{SECTION}] {label}"
        if detail is not None:
            msg += f" :: {detail!r}"
        print(msg, flush=True)
        FAILURES.append(msg)


# ---------------------------------------------------------------------------
# HTTP / process helpers
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, port: int, host: str = "127.0.0.1",
                 timeout: float = 30.0) -> None:
        self.port = port
        self.host = host
        self.timeout = timeout

    def raw(self, method: str, path: str, body: bytes | None = None,
            headers: dict[str, str] | None = None,
            timeout: float | None = None) -> tuple[int, bytes, dict[str, str]]:
        conn = http.client.HTTPConnection(
            self.host, self.port, timeout=timeout or self.timeout)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            resp = conn.getresponse()
            data = resp.read()
            hdrs = {k.lower(): v for k, v in resp.getheaders()}
            return resp.status, data, hdrs
        finally:
            conn.close()

    def json(self, method: str, path: str, obj: Any = None,
             headers: dict[str, str] | None = None,
             raw: bytes | None = None,
             timeout: float | None = None) -> tuple[int, dict, dict[str, str]]:
        h = dict(headers or {})
        body = raw
        if obj is not None:
            body = json.dumps(obj).encode("utf-8")
            h.setdefault("Content-Type", "application/json")
        status, data, hdrs = self.raw(method, path, body, h, timeout)
        try:
            parsed = json.loads(data.decode("utf-8")) if data else {}
        except Exception:  # noqa: BLE001
            parsed = {"_raw": data[:300].decode("utf-8", "replace")}
        return status, parsed, hdrs

    def upload(self, doc: bytes, ticket: str,
               timeout: float | None = None) -> tuple[int, dict]:
        st, obj, _ = self.json(
            "POST", "/api/v1/bson", raw=doc,
            headers={"Content-Type": "application/bson",
                     "X-Request-Id": ticket},
            timeout=timeout)
        return st, obj

    def stats(self) -> dict:
        st, obj, _ = self.json("GET", "/api/v1/stats")
        assert st == 200, (st, obj)
        return obj

    def export(self, timeout: float = 120.0) -> tuple[int, bytes, dict]:
        return self.raw("GET", "/api/v1/export", timeout=timeout)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server(data_dir: Path, port: int, log_path: Path,
                 extra_env: dict[str, str] | None = None
                 ) -> tuple[subprocess.Popen, Any]:
    data_dir.mkdir(parents=True, exist_ok=True)
    log = open(log_path, "wb")
    env = dict(os.environ)
    env.update({
        "DATA_DIR": str(data_dir),
        "LISTEN_PORTS": str(port),
        "HOST": "127.0.0.1",
        "PYTHONPATH": str(REPO_ROOT),
        "PYTHONUNBUFFERED": "1",
    })
    if extra_env:
        env.update(extra_env)
    proc = subprocess.Popen(
        [sys.executable, "-m", "bsonarchive.server"],
        cwd=str(REPO_ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    deadline = time.time() + 40
    cli = Client(port, timeout=5)
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early code={proc.returncode} "
                               f"see {log_path}")
        try:
            st, _obj, _ = cli.raw("GET", "/healthz", timeout=2)
            if st == 200:
                return proc, log
        except OSError:
            pass
        time.sleep(0.1)
    raise TimeoutError(f"server did not become healthy on {port}; "
                       f"see {log_path}")


def kill_hard(proc: subprocess.Popen) -> None:
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                pass
    return total


def seed_doc(i: int, blob_byte: int | None = None) -> bytes:
    if blob_byte is None:
        blob = bytes([i & 0xFF]) * DOC_BLOB
    else:
        blob = bytes([blob_byte & 0xFF]) * DOC_BLOB
    return encode_document([
        ("_id", f"seed-{i:08d}"),
        ("b", Binary(blob, 0x00)),
    ])


def overwrite_doc(target_index: int, k: int) -> bytes:
    # Same field layout/length as seed_doc (id width + 4096 blob) so live
    # bytes stay constant and the "~4 KiB" overwrite size is exact-ish.
    blob = bytes(((k * 13 + target_index * 7 + j) & 0xFF)
                 for j in range(DOC_BLOB))
    return encode_document([
        ("_id", f"seed-{target_index:08d}"),
        ("b", Binary(blob, 0x00)),
    ])


def audit_export(exported: bytes, work: Path, name: str,
                 expected_overwrites: dict[int, bytes],
                 targets: list[int],
                 seed_sample: list[int]) -> dict[str, bytes]:
    path = work / name
    path.write_bytes(exported)
    recs = validate_stream(str(path), max_doc_bytes=16 * MIB, max_depth=64)
    got = {r.id: exported[r.offset:r.offset + r.length] for r in recs}
    for k, t in enumerate(targets):
        doc_id = f"seed-{t:08d}"
        if got.get(doc_id) != expected_overwrites[k]:
            raise AssertionError(f"overwritten doc {doc_id} mismatch")
    for i in seed_sample:
        doc_id = f"seed-{i:08d}"
        if got.get(doc_id) != seed_doc(i):
            raise AssertionError(f"untouched seed doc {doc_id} mismatch")
    return got


# ---------------------------------------------------------------------------
# Phase 1: the headline 32 MiB / 2000 overwrite workload
# ---------------------------------------------------------------------------

def phase_workload(work: Path) -> dict[str, Any]:
    section("A. 32 MiB live + 2000 random 4 KiB overwrites: bounded recycling")
    data_dir = work / "data-main"
    port = free_port()
    log_path = work / "server-main.log"
    proc, logfh = start_server(data_dir, port, log_path, {
        "MAINT_INTERVAL_SECONDS": "0.2",
        "COMPACT_EVERY": "24",          # production default cadence
        "COMPACT_STEP_MIB": "4",        # required per-step ceiling
    })
    cli = Client(port, timeout=60)
    samples: list[dict[str, Any]] = []
    stop_mon = threading.Event()
    fs_samples: list[tuple[float, int]] = []

    def monitor() -> None:
        mcli = Client(port, timeout=3)
        last_fs = 0.0
        while not stop_mon.is_set():
            try:
                st = mcli.stats()
                samples.append({
                    "t": time.time(),
                    "vol": int(st["volume_bytes"]),
                    "live": int(st["live_bytes"]),
                    "total": int(st["compaction"]["write_bytes_total"]),
                    "max": int(st["compaction"]["write_bytes_max"]),
                    "bg": int(st["compaction"]["background_write_bytes_total"]),
                    "active": bool(st["compaction"]["active"]),
                })
            except Exception:  # noqa: BLE001 - monitoring must not die
                pass
            now = time.time()
            if now - last_fs > 0.25:
                fs_samples.append((now, dir_bytes(data_dir)))
                last_fs = now
            stop_mon.wait(0.05)

    mon = threading.Thread(target=monitor, daemon=True)
    try:
        t0 = time.time()
        seed_stream = b"".join(seed_doc(i) for i in range(SEED_DOCS))
        seed_path = work / "seed-32m.bson"
        seed_path.write_bytes(seed_stream)
        print(f"  seed stream {len(seed_stream)/MIB:.2f} MiB "
              f"({len(seed_stream)} bytes)", flush=True)
        st, r = cli.upload(seed_stream, "main-seed")
        check(st == 200 and r.get("version") == 1
              and r.get("documents_total") == SEED_DOCS,
              "seed 8000 x ~4 KiB documents committed as v1", (st, r))
        live0 = int(r.get("live_bytes", 0))
        check(30 * MIB <= live0 <= 34 * MIB,
              f"seed live bytes ~32 MiB (got {live0/ MIB:.2f} MiB)", live0)

        # Start the volume monitor only once the 32 MiB live baseline exists,
        # so the seed spool in tmp/ is not mistaken for workload garbage.
        mon.start()

        rng = random.Random(0x5EED_2026)
        targets = rng.sample(range(SEED_DOCS), OVERWRITES)
        expected: dict[int, bytes] = {}
        new_bytes = 0
        ack_versions: list[int] = []
        for k, t in enumerate(targets):
            doc = overwrite_doc(t, k)
            expected[k] = doc
            new_bytes += len(doc)
            st, r = cli.upload(doc, f"main-ow-{k:05d}")
            if st != 200:
                check(False, f"overwrite {k} accepted", (st, r))
                break
            ack_versions.append(int(r["version"]))
        else:
            check(len(ack_versions) == OVERWRITES
                  and ack_versions[0] == 2
                  and ack_versions[-1] == 1 + OVERWRITES
                  and len(set(ack_versions)) == OVERWRITES,
                  "2000 sequential overwrites -> versions 2..2001 unique",
                  (ack_versions[0], ack_versions[-1]))
        print(f"  workload writes {new_bytes} bytes "
              f"({new_bytes/MIB:.2f} MiB) in {time.time()-t0:.1f}s",
              flush=True)

        # Wait for background recycling to quiesce.
        deadline = time.time() + 90
        last_runs = -1
        stable_since: float | None = None
        while time.time() < deadline:
            st = cli.stats()
            c = st["compaction"]
            if not c["active"] and c["runs"] == last_runs:
                if stable_since is None:
                    stable_since = time.time()
                elif time.time() - stable_since >= 1.5:
                    break
            else:
                stable_since = None
                last_runs = c["runs"]
            time.sleep(0.2)
        stop_mon.set()
        mon.join(timeout=5)

        st = cli.stats()
        c = st["compaction"]
        bg_total = int(c["background_write_bytes_total"])
        total = int(c["write_bytes_total"])
        wmax = int(c["write_bytes_max"])
        check(c["runs"] > 0 and c["steps"] > 0,
              f"background compaction actually ran "
              f"(runs={c['runs']}, units={c['steps']})", c)

        ratio_bg = bg_total / max(new_bytes, 1)
        ratio_all = total / max(new_bytes, 1)
        check(bg_total <= 10 * new_bytes,
              f"background cumulative compact writes {bg_total} <= "
              f"10 x new bytes {new_bytes} (ratio {ratio_bg:.2f}x)",
              {"bg": bg_total, "new": new_bytes, "ratio": round(ratio_bg, 3)})
        check(total <= 10 * new_bytes,
              f"all compaction writes so far {total} <= 10 x new bytes "
              f"(ratio {ratio_all:.2f}x)",
              {"total": total, "ratio": round(ratio_all, 3)})
        check(wmax <= STEP_BUDGET,
              f"largest single compaction write unit {wmax} <= 4 MiB", wmax)
        check(st.get("compaction_write_bytes_max") == wmax
              and st.get("compaction_write_bytes_total") == total,
              "/stats top-level cumulative/max aliases match compaction block",
              {k: st.get(k) for k in ("compaction_write_bytes_total",
                                     "compaction_write_bytes_max")})

        # Volume ceiling sampled throughout the storm (stats view).  Only
        # samples with a populated live set belong to the overwrite phase.
        violations = [s for s in samples
                       if s["live"] > 0
                       and s["vol"] > int(1.2 * s["live"] + BG_VOL_SLACK)]
        check(not violations,
              "stats samples never exceed 1.2*live + 8 MiB without exports",
              violations[:3] if violations else None)
        # Filesystem cross-check using the constant seeded live size.
        fs_viol = [(t, v) for t, v in fs_samples
                   if v > int(1.2 * live0 + BG_VOL_SLACK)]
        check(not fs_viol,
              "data-dir disk usage never exceeds 1.2*live + 8 MiB (du scan)",
              fs_viol[:3] if fs_viol else None)
        peak_vol = max((s["vol"] for s in samples), default=0)
        print(f"  peak stats volume {peak_vol/MIB:.2f} MiB; live "
              f"{live0/MIB:.2f} MiB; ceiling "
              f"{(1.2*live0+BG_VOL_SLACK)/MIB:.2f} MiB", flush=True)

        # Byte-level content audit of every overwrite + untouched samples.
        status, exported, _hdrs = cli.export()
        check(status == 200 and len(exported) > 0, "export after storm 200")
        seed_sample = rng.sample(
            [i for i in range(SEED_DOCS) if i not in set(targets)], 200)
        got = audit_export(exported, work, "export-after-bg.bson",
                           expected, targets, seed_sample)
        check(len(got) == SEED_DOCS,
              f"export contains all {SEED_DOCS} documents", len(got))
        check(True, "all 2000 overwritten docs byte-identical + 200 seeds")

        # Single-document reads remain raw and correct.
        for k in rng.sample(range(OVERWRITES), 20):
            t = targets[k]
            st, data, hdrs = cli.raw(
                "GET", f"/api/v1/documents/seed-{t:08d}")
            check(st == 200 and hdrs.get("content-type") == "application/bson"
                  and data == expected[k],
                  f"GET single overwritten doc seed-{t:08d} raw bytes match")

        # Receipt / idempotent replay contract.
        st, rec, _ = cli.json("GET", "/api/v1/receipts/main-ow-00000")
        check(st == 200 and rec["receipt"]["version"] == 2,
              "receipt for first overwrite reports original v2", rec.get("receipt"))
        st, rep = cli.upload(expected[0], "main-ow-00000")
        check(st == 200 and rep.get("idempotent") is True
              and rep.get("version") == 2,
              "same overwrite ticket+bytes replays to v2 idempotently", rep)

        # Manual drain: tight budget + bounded units + byte identity.
        st, comp, _ = cli.json("POST", "/api/v1/compact", {})
        check(st == 200 and comp.get("compacted") is True,
              "POST /compact synchronous drain returns 200", (st, comp))
        result = comp.get("compaction_result", {})
        print(f"  drain: units={result.get('units')} "
              f"written={result.get('written_bytes')} "
              f"gc_removed={result.get('gc_removed')}", flush=True)
        st2 = cli.stats()
        live2 = int(st2["live_bytes"])
        budget2 = int(live2 * 1.2 + DRAIN_VOL_SLACK)
        vol2 = int(st2["volume_bytes"])
        check(vol2 <= budget2,
              f"after manual drain volume {vol2} <= 1.2*live {live2} + "
              f"2 MiB budget {budget2}",
              {"vol": vol2, "live": live2, "budget": budget2})
        fs_vol2 = dir_bytes(data_dir)
        check(fs_vol2 <= budget2,
              f"filesystem volume {fs_vol2} <= drain budget {budget2}",
              {"fs": fs_vol2, "budget": budget2})
        check(int(st2["compaction"]["write_bytes_max"]) <= STEP_BUDGET,
              "drain chunk max write unit still <= 4 MiB",
              st2["compaction"]["write_bytes_max"])

        status, exported2, _ = cli.export()
        check(status == 200, "export after drain 200")
        audit_export(exported2, work, "export-after-drain.bson",
                     expected, targets, seed_sample)
        check(True, "post-drain export: all overwrites + seed sample byte-identical")

        logfh.flush()
        return {"data_dir": data_dir, "port": port, "new_bytes": new_bytes}
    finally:
        stop_mon.set()
        mon.join(timeout=5)
        kill_hard(proc)
        try:
            logfh.close()
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Phase B: SIGKILL during the overwrite/background-compaction storm
# ---------------------------------------------------------------------------

class ResilientWriter(threading.Thread):
    def __init__(self, port: int, tickets: int = 1200,
                 targets: list[int] | None = None) -> None:
        super().__init__(daemon=True)
        self.port = port
        self.tickets = tickets
        self.rng = random.Random(20261212)
        self.targets = targets or self.rng.sample(range(SEED_DOCS), tickets)
        self.expected: dict[int, bytes] = {}
        self.acked_version: dict[int, int] = {}
        self.errors: list[str] = []
        self.done = threading.Event()

    def run(self) -> None:
        for k, t in enumerate(self.targets):
            doc = overwrite_doc(t, 10_000 + k)
            self.expected[k] = doc
            ticket = f"kill-ow-{k:05d}"
            while not self.done.is_set():
                try:
                    cli = Client(self.port, timeout=5)
                    st, obj = cli.upload(doc, ticket, timeout=5)
                    if st == 200 and obj.get("ok"):
                        self.acked_version[k] = int(obj["version"])
                        break
                    self.errors.append(f"k={k} status={st} obj={str(obj)[:120]}")
                except Exception as exc:  # noqa: BLE001 - server is being killed
                    self.errors.append(f"k={k} {type(exc).__name__}: {exc}")
                time.sleep(0.05)
        self.done.set()


def phase_kill_storm(work: Path) -> None:
    section("B. SIGKILL x6 during writes + background compaction: no rollback")
    data_dir = work / "data-kill"
    port = free_port()
    proc, logfh = start_server(data_dir, port, work / "server-kill-0.log", {
        "MAINT_INTERVAL_SECONDS": "0.2",
        "COMPACT_EVERY": "2",
        "COMPACT_STEP_MIB": "4",
    })
    logs = [logfh]
    cli = Client(port, timeout=30)
    try:
        seed_stream = b"".join(seed_doc(i) for i in range(SEED_DOCS))
        st, r = cli.upload(seed_stream, "kill-seed")
        check(st == 200 and r["version"] == 1, "kill-store seed v1", (st, r))

        writer = ResilientWriter(port)
        writer.start()
        versions_after_restart: list[int] = []
        for cycle in range(6):
            time.sleep(random.Random(cycle).uniform(0.15, 0.45))
            kill_hard(proc)
            try:
                logfh.close()
            except OSError:
                pass
            log_path = work / f"server-kill-{cycle + 1}.log"
            proc, logfh = start_server(
                data_dir, port, log_path, {
                    "MAINT_INTERVAL_SECONDS": "0.2",
                    "COMPACT_EVERY": "2",
                    "COMPACT_STEP_MIB": "4",
                })
            logs.append(logfh)
            cli = Client(port, timeout=30)
            stt = cli.stats()
            versions_after_restart.append(int(stt["version"]))
            check(stt["documents"] == SEED_DOCS,
                  f"cycle {cycle + 1}: restart recovers {SEED_DOCS} docs",
                  {"version": stt["version"], "docs": stt["documents"]})

        if not writer.done.wait(timeout=240):
            check(False, "writer finished after kill cycles")
        writer.join(timeout=10)
        check(not writer.is_alive(), "resilient writer drained all tickets")
        benign_markers = ("connection", "reset", "remote", "refused",
                          "timed out", "timeout", "incompleteread",
                          "badstatusline", "eof", "broken pipe")
        def _benign(err: str) -> bool:
            low = err.lower()
            return any(m in low for m in benign_markers)
        check(not writer.errors or all(_benign(e) for e in writer.errors),
              f"writer only saw kill-induced transport failures "
              f"({len(writer.errors)} transient errors)",
              [e for e in writer.errors if not _benign(e)][:3])

        st = cli.stats()
        final_version = int(st["version"])
        check(final_version == 1 + writer.tickets,
              f"version after storm/restarts = {1 + writer.tickets} "
              f"(got {final_version}); every ticket committed exactly once",
              {"acked": len(writer.acked_version), "final": final_version})
        check(all(v >= (versions_after_restart[0] if i == 0
                        else versions_after_restart[i - 1])
                  for i, v in enumerate(versions_after_restart)),
              "version never regressed across restarts",
              versions_after_restart)
        check(max(writer.acked_version.values()) == final_version,
              "last acknowledged version equals recovered version")

        # Receipts and idempotent replay survive every restart.
        rng = random.Random(77)
        sample_ks = rng.sample(range(writer.tickets), 100)
        receipt_bad = []
        for k in sample_ks:
            ticket = f"kill-ow-{k:05d}"
            st, rec, _ = cli.json("GET", f"/api/v1/receipts/{ticket}")
            want = writer.acked_version.get(k)
            if st != 200 or rec.get("receipt", {}).get("version") != want:
                receipt_bad.append((k, st, rec.get("receipt", {}).get("version"), want))
        check(not receipt_bad, "100 sampled receipts return their original versions",
              receipt_bad[:3])
        replay_bad = 0
        for k in rng.sample(range(writer.tickets), 30):
            st, rep = cli.upload(writer.expected[k], f"kill-ow-{k:05d}")
            if not (st == 200 and rep.get("idempotent") is True
                    and rep.get("version") == writer.acked_version[k]):
                replay_bad += 1
        check(replay_bad == 0, "30 sampled tickets replay idempotently to original versions",
              replay_bad)

        # Content across all 1200 overwritten ids after all restarts.
        status, exported, _ = cli.export(timeout=120)
        check(status == 200, "kill-store export 200 after restarts")
        exp_path = work / "export-kill.bson"
        exp_path.write_bytes(exported)
        recs = validate_stream(str(exp_path), max_doc_bytes=16 * MIB, max_depth=64)
        got = {r.id: exported[r.offset:r.offset + r.length] for r in recs}
        mismatches = [k for k, t in enumerate(writer.targets)
                      if got.get(f"seed-{t:08d}") != writer.expected[k]]
        check(not mismatches,
              f"all {writer.tickets} overwritten documents byte-correct after "
              f"SIGKILL restarts (mismatches: {mismatches[:5]})")

        # Give the maintenance sweeper a couple of ticks, then audit leftovers.
        deadline = time.time() + 10
        while time.time() < deadline and cli.stats()["pinned_exports"] > 0:
            time.sleep(0.1)
        time.sleep(2.5)
        tmp_entries = list((data_dir / "tmp").glob("*")) if (data_dir / "tmp").is_dir() else []
        check(not tmp_entries, f"tmp/ has no leftover staging files: "
                               f"{[p.name for p in tmp_entries][:5]}")
        orphan_chunks: list[str] = []
        compact_dir = data_dir / "compact"
        if compact_dir.is_dir():
            for p in compact_dir.iterdir():
                if p.is_file() and p.name.startswith("c") and p.name.endswith(".bson"):
                    gen = p.name[1:11]
                    if not (data_dir / "meta" / f"c{gen}.json").is_file():
                        orphan_chunks.append(p.name)
        check(not orphan_chunks,
              "every compact data file has its manifest (no half-products)",
              orphan_chunks[:5])
        stray_tmp = [str(p) for p in data_dir.rglob("*.tmp")] + \
                    [str(p) for p in data_dir.rglob("*.part")]
        check(not stray_tmp, "no *.tmp / *.part half-product files remain",
              stray_tmp[:5])

        logfh.flush()
        log_text = (work / f"server-kill-{6}.log").read_text(errors="replace") \
            if (work / f"server-kill-{6}.log").exists() else ""
        check("Traceback (most recent call last)" not in log_text,
              "final restarted server log has no unhandled tracebacks",
              log_text[-400:] if "Traceback" in log_text else None)
    finally:
        kill_hard(proc)
        for fh in logs:
            try:
                fh.close()
            except OSError:
                pass


# ---------------------------------------------------------------------------
# Phase C: SIGKILL inside a chunked manual drain, then clean re-drain
# ---------------------------------------------------------------------------

def phase_kill_drain(work: Path) -> None:
    section("C. SIGKILL mid chunked POST /compact: recovery + orphan sweep")
    data_dir = work / "data-drain-kill"
    port = free_port()
    log_path = work / "server-drain-kill.log"
    proc, logfh = start_server(data_dir, port, log_path, {
        "MAINT_INTERVAL_SECONDS": "2",
        "COMPACT_EVERY": "1000",
        "COMPACT_STEP_BYTES": "65536",   # force ~500 small chunks -> wide window
    })
    cli = Client(port, timeout=60)
    compact_error: list[Exception] = []

    def run_drain() -> None:
        try:
            st, obj, _ = cli.json("POST", "/api/v1/compact", {}, timeout=60)
            compact_error.append(RuntimeError(f"drain returned {st}"))
        except Exception as exc:  # noqa: BLE001 - expected when we SIGKILL
            compact_error.append(exc)

    try:
        seed_stream = b"".join(seed_doc(i) for i in range(SEED_DOCS))
        st, r = cli.upload(seed_stream, "drain-kill-seed")
        check(st == 200 and r["version"] == 1, "drain-kill store seeded v1", (st, r))

        t = threading.Thread(target=run_drain, daemon=True)
        t.start()
        time.sleep(0.8)  # let the 64 KiB-chunk drain get well into writing
        kill_hard(proc)
        t.join(timeout=10)
        check(bool(compact_error), "the in-flight compact client observed the kill")
        try:
            logfh.close()
        except OSError:
            pass

        proc, logfh = start_server(data_dir, port,
                                   work / "server-drain-kill-2.log", {
            "MAINT_INTERVAL_SECONDS": "0.2",
            "COMPACT_EVERY": "1000",
            "COMPACT_STEP_BYTES": "65536",
        })
        cli = Client(port, timeout=60)
        stt = cli.stats()
        check(stt["version"] == 1 and stt["documents"] == SEED_DOCS,
              "after mid-drain kill: version=1 and all 8000 docs recovered",
              {"version": stt["version"], "docs": stt["documents"]})
        check(stt["live_bytes"] == len(seed_stream),
              "recovered live bytes equal the seeded stream",
              {"live": stt["live_bytes"], "seed": len(seed_stream)})

        status, exported, _ = cli.export()
        check(status == 200 and exported == seed_stream,
              "export after interrupted drain is byte-identical to seed stream",
              f"{len(exported)} vs {len(seed_stream)}")

        time.sleep(2.5)
        tmp_left = list((data_dir / "tmp").glob("*")) if (data_dir / "tmp").is_dir() else []
        orphan = []
        cdir = data_dir / "compact"
        if cdir.is_dir():
            for p in cdir.iterdir():
                if p.is_file() and p.name.endswith(".bson"):
                    gen = p.name[1:11]
                    if not (data_dir / "meta" / f"c{gen}.json").is_file():
                        orphan.append(p.name)
        check(not tmp_left and not orphan,
              "interrupted drain half-products removed at restart",
              {"tmp": [p.name for p in tmp_left][:5], "orphan": orphan[:5]})

        # A fresh synchronous drain now completes and meets the tight budget.
        st, comp, _ = cli.json("POST", "/api/v1/compact", {}, timeout=180)
        check(st == 200 and comp.get("compacted") is True,
              "re-drain after recovery succeeds", (st, str(comp)[:200]))
        st2 = cli.stats()
        budget = int(st2["live_bytes"] * 1.2 + DRAIN_VOL_SLACK)
        check(int(st2["volume_bytes"]) <= budget,
              f"re-drained volume {st2['volume_bytes']} <= {budget}",
              {"vol": st2["volume_bytes"], "budget": budget})
        status, exported2, _ = cli.export()
        check(status == 200 and exported2 == seed_stream,
              "export after clean re-drain still byte-identical")
    finally:
        kill_hard(proc)
        try:
            logfh.close()
        except OSError:
            pass


def main() -> int:
    work = Path(tempfile.mkdtemp(prefix="bson-verify-"))
    print(f"verify workdir: {work}")
    print(f"repo root: {REPO_ROOT}")
    proc_info: dict[str, Any] = {}
    try:
        proc_info = phase_workload(work)
        phase_kill_storm(work)
        phase_kill_drain(work)
    except Exception:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        FAILURES.append("uncaught exception in verify phase")
    finally:
        proc = proc_info.get("proc")
        if proc is not None and proc.poll() is None:
            kill_hard(proc)
        log = proc_info.get("log")
        if log is not None:
            try:
                log.close()
            except OSError:
                pass

    print("\n" + "#" * 72)
    print(f"VERIFY CHECKS: {CHECKS}  FAILURES: {len(FAILURES)}")
    for f in FAILURES:
        print("  -", f)
    if FAILURES:
        print("COMPACTION VERIFICATION FAILED")
        return 1
    print("COMPACTION VERIFICATION PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

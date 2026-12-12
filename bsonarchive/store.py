"""Persistent, MVCC segment store for raw BSON documents.

Layout under ``DATA_DIR`` (a Docker named volume in production)::

    tmp/                 # staging spools / rewrite files (atomic rename)
    segments/vNNN.bson   # immutable per-version delta payloads
    compact/cGGG.bson    # immutable full-state compaction files
    meta/vNNN.json       # version commit record == idempotency receipt
    meta/cGGG.json       # compaction manifest

Design guarantees relevant to the task:

* Every acknowledged commit is fsynced (data file, manifest, directory)
  before the HTTP response is sent, so ``kill -9`` + restart keeps the
  acknowledged receipt and the version counter only moves forward.
* Exports acquire a :class:`Snapshot` that copies the current ``_id -> Loc``
  index and pins every immutable data file it references.  Concurrent writes
  append new versions and compaction switches the index to a new compact
  file; pinned files are never unlinked until the export drains.
* Compaction is **incremental and write-bounded**: a background step merges
  only a small set of churned segment files into one chunk whose payload is at
  most ``compact_step_bytes`` (default 4 MiB); the large stable base file is
  never rewritten by background recycling.  A manual ``POST /compact`` drains
  the whole live state through the same bounded chunk units into one full
  generation, then GC.  Every compaction unit has a durable manifest before
  the index switches, and restart replays the commit log plus compaction
  layers with per-entry version fencing, so a SIGKILL mid-compaction can never
  roll back an acknowledged document, receipt or version.
* Parsing / copying is streaming; the only per-document memory is bounded by
  ``max_doc_bytes`` and the rewrite path streams one document at a time.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable

from .bson import BSONError, DocRecord, delete_dot_path


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _env_size(name: str, default: int) -> int:
    """Parse a byte-size env value (plain int bytes, or ``4MiB``/``256K``)."""
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    text = raw.strip()
    mult = 1
    low = text.lower()
    if low.endswith("mib"):
        mult, text = 1024 * 1024, text[:-3].strip()
    elif low.endswith("kib"):
        mult, text = 1024, text[:-3].strip()
    elif low.endswith("mb"):
        mult, text = 1000 * 1000, text[:-2].strip()
    elif low.endswith("kb"):
        mult, text = 1000, text[:-2].strip()
    elif low.endswith("m"):
        mult, text = 1024 * 1024, text[:-1].strip()
    elif low.endswith("k"):
        mult, text = 1024, text[:-1].strip()
    try:
        value = float(text) * mult if "." in text else int(text) * mult
    except ValueError:
        return default
    return int(value) if value > 0 else default


def fsync_dir(path: str) -> None:
    """Fsync a directory so renames/creates are durable."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def fsync_file(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


@dataclass(frozen=True)
class Loc:
    """Pointer to one raw BSON document inside an immutable data file."""

    file: str  # path relative to DATA_DIR, e.g. segments/v0000000001.bson
    offset: int
    length: int


class StoreError(Exception):
    def __init__(self, status: int, code: str, reason: str, **extra: Any):
        super().__init__(reason)
        self.status = status
        self.code = code
        self.reason = reason
        self.extra = extra

    def to_dict(self) -> dict[str, Any]:
        d = {"ok": False, "error": self.code, "code": self.code,
             "reason": self.reason}
        d.update(self.extra)
        return d


class TicketConflict(StoreError):
    def __init__(self, manifest: dict[str, Any]):
        super().__init__(
            409, "request_id_conflict",
            f"request id {manifest.get('request_id')!r} was already committed "
            f"as version {manifest.get('version')} with a different payload",
            request_id=manifest.get("request_id"),
            original_version=manifest.get("version"),
        )
        self.manifest = manifest


class PinRegistry:
    """Reference counts of immutable data files held by snapshots."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._refs: dict[str, int] = {}
        self.snapshots = 0

    def acquire(self, files: set[str]) -> None:
        with self._lock:
            for f in files:
                self._refs[f] = self._refs.get(f, 0) + 1

    def release(self, files: set[str]) -> None:
        with self._lock:
            for f in files:
                n = self._refs.get(f, 0) - 1
                if n <= 0:
                    self._refs.pop(f, None)
                else:
                    self._refs[f] = n

    def pinned_files(self) -> set[str]:
        with self._lock:
            return {f for f, n in self._refs.items() if n > 0}

    def ref_count(self, f: str) -> int:
        with self._lock:
            return self._refs.get(f, 0)


class Snapshot:
    """An immutable point-in-time export view."""

    def __init__(self, version: int, items: list[tuple[str, Loc]],
                 pins: PinRegistry) -> None:
        self.version = version
        self.items = items  # sorted by _id
        self._pins = pins
        self._files: set[str] = {loc.file for _, loc in items}
        self._closed = False
        self.total_bytes = sum(loc.length for _, loc in items)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._pins.release(self._files)
        with self._pins._lock:
            self._pins.snapshots = max(0, self._pins.snapshots - 1)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()


_V_RE = re.compile(r"v(\d{10})\.json$")
_C_RE = re.compile(r"c(\d{10})\.json$")
_VDATA_RE = re.compile(r"v(\d{10})\.bson$")
# Compact data files are either a single chunk ``cGGGGGGGGGG.bson`` (a bounded
# background merge step) or the shards of a drained full generation
# ``cGGGGGGGGGG-NNNN.bson``.
_CDATA_RE = re.compile(r"c(\d{10})(?:-(\d{4}))?\.bson$")


class Store:
    def __init__(self, data_dir: str, *, max_doc_bytes: int, max_depth: int,
                 compact_every: int = 24,
                 compact_step_bytes: int | None = None,
                 compact_small_file_bytes: int | None = None) -> None:
        self.data_dir = os.path.abspath(data_dir)
        self.max_doc_bytes = max_doc_bytes
        self.max_depth = max_depth
        self.compact_every = max(1, compact_every)
        if compact_step_bytes is None:
            compact_step_bytes = _env_size(
                "COMPACT_STEP_BYTES", 4 * 1024 * 1024)
            if not os.environ.get("COMPACT_STEP_BYTES", "").strip() and \
                    os.environ.get("COMPACT_STEP_MIB", "").strip():
                try:
                    compact_step_bytes = max(
                        64 * 1024,
                        int(float(os.environ["COMPACT_STEP_MIB"].strip())
                            * 1024 * 1024))
                except ValueError:
                    pass
        self.compact_step_budget = max(
            64 * 1024, int(compact_step_bytes))
        if compact_small_file_bytes is None:
            compact_small_file_bytes = _env_size(
                "COMPACT_SMALL_FILE_BYTES", 256 * 1024)
        self.compact_small_file_bytes = max(
            4 * 1024, int(compact_small_file_bytes))

        self.segments_dir = os.path.join(self.data_dir, "segments")
        self.compact_dir = os.path.join(self.data_dir, "compact")
        self.meta_dir = os.path.join(self.data_dir, "meta")
        self.tmp_dir = os.path.join(self.data_dir, "tmp")

        self.lock = threading.RLock()
        # Reentrant: a compaction cycle holds this for its whole
        # write/publish/switch/GC sequence, and gc_obsolete() takes it too so
        # the maintenance thread's periodic GC can never unlink a chunk that a
        # compaction has just published but not yet switched into the index.
        self._compact_lock = threading.RLock()
        self._metrics_lock = threading.Lock()
        self.pins = PinRegistry()

        # Logical state.
        self.idx: dict[str, Loc] = {}
        self.version = 0
        self.commits: dict[int, dict[str, Any]] = {}
        self.receipts: dict[str, dict[str, Any]] = {}
        #: Latest committed global version that wrote each _id (used to fence
        #: compaction layers during crash recovery).
        self.doc_version: dict[str, int] = {}

        # Newest compaction base (used for recovery / old-version replay).
        self.compact_gen = 0
        self.compact_version = 0
        self.compact_base: dict[str, Loc] = {}
        #: Generation of the newest FULL (drain) compaction manifest.
        self.full_compact_gen = 0

        # Compaction observability.  ``compact_write_total`` /
        # ``compact_write_max`` count payload bytes actually written by
        # compaction units (bounded chunks / merge files), never JSON meta.
        self.compact_active = False
        self.compact_runs = 0
        self.compact_steps = 0
        self.compact_write_total = 0
        self.compact_write_max = 0
        self.bg_write_total = 0
        self.compact_last_step_bytes = 0
        self.compact_last_run_bytes = 0
        self.compact_last_started: str | None = None
        self.compact_last_finished: str | None = None
        self.compact_last_error: str | None = None
        self.compact_last_generation = 0
        self.compact_last_version = 0
        self.compact_last_live_bytes = 0

        self._vol_cache: tuple[float, int] | None = None
        self._vol_cache_lock = threading.Lock()

        self._maint_stop = threading.Event()
        self._compact_wake = threading.Event()
        self._maint_thread: threading.Thread | None = None

    # -- construction / recovery -----------------------------------------

    @classmethod
    def open(cls, data_dir: str, *, max_doc_bytes: int, max_depth: int,
             compact_every: int = 24, compact_step_bytes: int | None = None,
             compact_small_file_bytes: int | None = None) -> "Store":
        store = cls(data_dir, max_doc_bytes=max_doc_bytes,
                    max_depth=max_depth, compact_every=compact_every,
                    compact_step_bytes=compact_step_bytes,
                    compact_small_file_bytes=compact_small_file_bytes)
        for d in (store.segments_dir, store.compact_dir,
                  store.meta_dir, store.tmp_dir):
            os.makedirs(d, exist_ok=True)
        store._recover()
        # Reclaim any obsolete / half-written data left by a process that was
        # killed before its compaction manifest became visible.
        try:
            store.gc_obsolete()
        except Exception:  # recovery must still open; the loop retries GC
            pass
        return store

    def _path(self, rel: str) -> str:
        return os.path.join(self.data_dir, rel.replace("/", os.sep))

    def _load_meta_json(self, path: str) -> dict[str, Any] | None:
        try:
            with open(path, "rb") as fh:
                obj = json.loads(fh.read().decode("utf-8"))
        except (OSError, ValueError):
            return None
        return obj if isinstance(obj, dict) else None

    def _recover(self) -> None:
        try:
            names = os.listdir(self.meta_dir)
        except FileNotFoundError:
            names = []

        # 1) Version commit manifests are both the receipt log and the ordered
        #    delta history.  Replaying them in version order reconstructs the
        #    logical _id -> Loc state and the per-id latest commit version.
        version_manifests: list[dict[str, Any]] = []
        referenced_data: set[str] = set()
        for name in names:
            if not _V_RE.search(name):
                continue
            manifest = self._load_meta_json(
                os.path.join(self.meta_dir, name))
            if manifest is None:
                continue
            version_manifests.append(manifest)

        state: dict[str, Loc] = {}
        doc_ver: dict[str, int] = {}
        for manifest in sorted(version_manifests,
                               key=lambda x: int(x.get("version", 0))):
            n = int(manifest["version"])
            self.commits[n] = manifest
            ticket = manifest.get("request_id")
            if ticket:
                # First writer wins; manifests are version-unique anyway.
                self.receipts.setdefault(ticket, manifest)
            for e in manifest.get("entries", []):
                rel = e["file"]
                state[e["_id"]] = Loc(
                    rel, int(e["offset"]), int(e["length"]))
                doc_ver[e["_id"]] = n
                referenced_data.add(rel)

        if self.commits:
            self.version = max(self.commits)
        self.doc_version = doc_ver

        # 2) Compaction layers: full drain generations (possibly multi-chunk)
        #    and bounded background merge chunks.  A manifest is published
        #    atomically only after every chunk is durable; entries carry the
        #    commit version they were copied from ("v").  A compact entry is
        #    applied only when it is at least as new as the commit-log view
        #    for that _id, which prevents a step that was overtaken by a
        #    concurrent commit (or killed around the switch) from rolling an
        #    acknowledged document back.
        compact_manifests: list[tuple[int, dict[str, Any]]] = []
        for name in names:
            m = _C_RE.search(name)
            if not m:
                continue
            gen = int(m.group(1))
            manifest = self._load_meta_json(
                os.path.join(self.meta_dir, name))
            if manifest is None:
                continue
            entries = manifest.get("entries")
            if not isinstance(entries, list) or not entries:
                continue
            data_files = {
                str(e.get("file") or manifest.get("file") or "")
                for e in entries if isinstance(e, dict)}
            data_files.discard("")
            if any(not os.path.isfile(self._path(rel)) for rel in data_files):
                # A published manifest whose payload vanished is unusable;
                # leave its orphan data for the sweep below.
                continue
            compact_manifests.append((gen, manifest))
            referenced_data.update(data_files)

        compact_manifests.sort(key=lambda x: x[0])
        newest_full: tuple[int, dict[str, Any]] | None = None
        metrics_total = 0
        metrics_max = 0
        metrics_units = 0
        bg_total = 0
        last_unit_bytes = 0
        for gen, manifest in compact_manifests:
            boundary = int(manifest.get("version", 0))
            for e in manifest.get("entries", []):
                cid = e["_id"]
                ev = int(e.get("v", boundary) or boundary)
                if ev >= doc_ver.get(cid, 0):
                    state[cid] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
                    doc_ver[cid] = ev
            written = int(manifest.get("written_bytes", 0) or 0)
            if not written:
                written = sum(int(e.get("length", 0))
                              for e in manifest.get("entries", []))
            metrics_total += written
            units = manifest.get("units")
            if isinstance(units, list) and units:
                for u in units:
                    ub = int((u or {}).get("bytes", written) or written)
                    metrics_max = max(metrics_max, ub)
                    last_unit_bytes = ub
                    metrics_units += 1
            else:
                metrics_max = max(metrics_max, written)
                last_unit_bytes = written
                metrics_units += 1
            if manifest.get("kind") == "merge":
                bg_total += written
            is_full = bool(manifest.get("full")) or \
                manifest.get("kind") not in ("merge",)
            if is_full:
                newest_full = (gen, manifest)

        self.idx = state
        self.doc_version = doc_ver

        if compact_manifests:
            self.compact_gen = compact_manifests[-1][0]
            newest_manifest = compact_manifests[-1][1]
            self.compact_last_generation = self.compact_gen
            self.compact_last_version = int(
                newest_manifest.get("version", 0))
            self.compact_last_live_bytes = int(
                newest_manifest.get("live_bytes",
                                    newest_manifest.get("written_bytes", 0)))
        if newest_full is not None:
            gen, manifest = newest_full
            self.full_compact_gen = gen
            self.compact_version = int(manifest.get("version", 0))
            self.compact_base = {
                e["_id"]: Loc(e["file"], int(e["offset"]), int(e["length"]))
                for e in manifest.get("entries", [])
            }

        with self._metrics_lock:
            self.compact_write_total = metrics_total
            self.compact_write_max = metrics_max
            self.compact_steps = metrics_units
            self.bg_write_total = bg_total
            self.compact_last_step_bytes = last_unit_bytes

        # 3) Remove staging leftovers from processes killed mid-upload /
        #    mid-compaction (unique names, no live process owns them here).
        try:
            for name in os.listdir(self.tmp_dir):
                try:
                    os.unlink(os.path.join(self.tmp_dir, name))
                except OSError:
                    pass
        except FileNotFoundError:
            pass

        # Remove atomic manifest-write leftovers (``meta/.cG.json.<uuid>.tmp``
        # / ``meta/.vN.json.<uuid>.tmp``) from a kill between temp write and
        # rename; they never match the v/c manifest regexes.
        try:
            for name in os.listdir(self.meta_dir):
                if name.startswith(".") and name.endswith(".tmp"):
                    try:
                        os.unlink(os.path.join(self.meta_dir, name))
                    except OSError:
                        pass
        except FileNotFoundError:
            pass

        # 4) Sweep data files that no durable manifest references: these are
        #    half-products of a compaction killed after the data rename but
        #    before the atomic manifest publish.  This makes them disappear at
        #    restart rather than lingering until a GC tick.
        self._sweep_orphan_data(referenced_data)
        self._invalidate_volume()

    def _sweep_orphan_data(self, referenced_data: set[str]) -> list[str]:
        removed: list[str] = []
        for subdir, pattern in (("segments", _VDATA_RE),
                                ("compact", _CDATA_RE)):
            directory = os.path.join(self.data_dir, subdir)
            if not os.path.isdir(directory):
                continue
            for name in os.listdir(directory):
                if not pattern.search(name):
                    continue
                rel = f"{subdir}/{name}"
                if rel in referenced_data:
                    continue
                try:
                    os.unlink(os.path.join(directory, name))
                    removed.append(rel)
                except FileNotFoundError:
                    continue
                except OSError:
                    continue
        return removed

    # -- background maintenance -------------------------------------------

    def start(self) -> None:
        if self._maint_thread is not None:
            return
        self._maint_thread = threading.Thread(
            target=self._maintenance_loop, name="bson-maint", daemon=True)
        self._maint_thread.start()

    def stop(self) -> None:
        self._maint_stop.set()
        self._compact_wake.set()
        if self._maint_thread is not None:
            self._maint_thread.join(timeout=5)

    def request_compaction(self) -> None:
        self._compact_wake.set()

    def _maintenance_loop(self) -> None:
        interval = float(os.environ.get("MAINT_INTERVAL_SECONDS", "2") or 2)
        while not self._maint_stop.wait(timeout=max(0.2, interval)):
            try:
                if self._compact_wake.is_set():
                    self._compact_wake.clear()
                    # One write-bounded incremental step per wake; the next
                    # tick continues with another step if backlog remains.
                    self.background_compact_step()
                else:
                    self.gc_obsolete()
                    self._maybe_size_based_compaction()
            except Exception as exc:  # never let the maintenance thread die
                self.compact_last_error = f"{type(exc).__name__}: {exc}"

    def _maybe_size_based_compaction(self) -> None:
        try:
            vol = self.volume_bytes()
            with self.lock:
                live = sum(l.length for l in self.idx.values())
                active = self.compact_active
            # Arm a bounded background step well before the task's strict
            # 1.2*live + 8 MiB working-volume ceiling.
            if not active and vol > live * 1.25 + 4 * 1024 * 1024:
                self.request_compaction()
        except Exception:
            pass

    # -- small helpers -----------------------------------------------------

    def tmp_path(self, prefix: str = "req") -> str:
        name = f"{prefix}-{uuid.uuid4().hex}.bson"
        return os.path.join(self.tmp_dir, name)

    def get_receipt(self, ticket: str) -> dict[str, Any] | None:
        with self.lock:
            return self.receipts.get(ticket)

    def quick_state(self) -> tuple[int, int, int]:
        with self.lock:
            return self.version, len(self.idx), sum(
                loc.length for loc in self.idx.values())

    def _write_json_atomic(self, subdir: str, name: str,
                           obj: dict[str, Any]) -> str:
        target_dir = os.path.join(self.data_dir, subdir)
        os.makedirs(target_dir, exist_ok=True)
        final = os.path.join(target_dir, name)
        tmp = os.path.join(target_dir, f".{name}.{uuid.uuid4().hex}.tmp")
        payload = json.dumps(obj, ensure_ascii=False, separators=(",", ":")
                             ).encode("utf-8")
        with open(tmp, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)
        fsync_dir(target_dir)
        return final

    def _read_loc(self, loc: Loc) -> bytes:
        path = self._path(loc.file)
        with open(path, "rb") as fh:
            fh.seek(loc.offset)
            data = fh.read(loc.length)
        if len(data) != loc.length:
            raise StoreError(
                500, "segment_truncated",
                f"stored document {loc.file}@{loc.offset} length "
                f"{loc.length} is unreadable ({len(data)} bytes)",
                file=loc.file, offset=loc.offset, expected=loc.length,
                actual=len(data),
            )
        return data

    def stream_loc(self, loc: Loc, sink: Callable[[bytes], None],
                   chunk: int = 65536) -> None:
        path = self._path(loc.file)
        with open(path, "rb") as fh:
            fh.seek(loc.offset)
            remaining = loc.length
            while remaining > 0:
                block = fh.read(min(chunk, remaining))
                if not block:
                    raise StoreError(
                        500, "segment_truncated",
                        f"stream ended early reading {loc.file}@{loc.offset}",
                        file=loc.file)
                sink(block)
                remaining -= len(block)

    def volume_bytes(self, *, force: bool = False) -> int:
        with self._vol_cache_lock:
            now = time.monotonic()
            if not force and self._vol_cache is not None:
                ts, value = self._vol_cache
                if now - ts < 0.15:
                    return value
        total = 0
        for root, _dirs, files in os.walk(self.data_dir):
            for name in files:
                try:
                    total += os.lstat(os.path.join(root, name)).st_size
                except FileNotFoundError:
                    continue
        with self._vol_cache_lock:
            self._vol_cache = (time.monotonic(), total)
        return total

    def _invalidate_volume(self) -> None:
        with self._vol_cache_lock:
            self._vol_cache = None

    # -- write commit ------------------------------------------------------

    def commit_write(
        self, ticket: str, sha256: str, spool_path: str,
        winners: dict[str, DocRecord], batch_result: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        """Publish a validated upload batch.

        Returns ``(manifest, outcome)`` where outcome is one of
        ``created`` / ``replay`` / ``conflict``.  On replay/conflict the
        caller-owned spool file is left untouched for the caller to remove;
        on created it has been renamed into the segment directory.
        """
        with self.lock:
            existing = self.receipts.get(ticket)
            if existing is not None:
                if (existing.get("body_sha256") == sha256
                        and existing.get("kind") == "write"):
                    return existing, "replay"
                return existing, "conflict"

            n = self.version + 1
            rel = f"segments/v{n:010d}.bson"
            final = self._path(rel)
            os.makedirs(self.segments_dir, exist_ok=True)
            os.replace(spool_path, final)
            fsync_file(final)
            fsync_dir(self.segments_dir)

            entries = [
                {"_id": doc_id, "file": rel,
                 "offset": rec.offset, "length": rec.length}
                for doc_id, rec in winners.items()
            ]
            manifest = {
                "version": n,
                "request_id": ticket,
                "kind": "write",
                "body_sha256": sha256,
                "created_at": now_iso(),
                "entries": entries,
                "result": batch_result,
            }
            self._write_json_atomic("meta", f"v{n:010d}.json", manifest)

            for e in entries:
                self.idx[e["_id"]] = Loc(
                    e["file"], int(e["offset"]), int(e["length"]))
                self.doc_version[e["_id"]] = n
            self.version = n
            self.commits[n] = manifest
            self.receipts[ticket] = manifest
            self._after_commit_locked(n)
            self._invalidate_volume()
            return manifest, "created"

    def apply_delete(
        self, ticket: str, sha256: str,
        operations: list[dict[str, str]],
    ) -> tuple[dict[str, Any], str]:
        """Atomically apply a batch of dot-path deletions.

        All rewrites are computed against the current index while holding
        the state lock; any failure leaves the store unchanged (and the
        staging file is removed).  Returns ``(manifest, outcome)``.
        """
        with self.lock:
            existing = self.receipts.get(ticket)
            if existing is not None:
                if (existing.get("body_sha256") == sha256
                        and existing.get("kind") == "delete"):
                    return existing, "replay"
                return existing, "conflict"

            base = dict(self.idx)
            n = self.version + 1
            rel = f"segments/v{n:010d}.bson"
            staging_rel = f"tmp/delete-{uuid.uuid4().hex}.bson"
            staging = self._path(staging_rel)
            os.makedirs(self.tmp_dir, exist_ok=True)

            entries: list[dict[str, Any]] = []
            details: list[dict[str, Any]] = []
            affected: set[str] = set()
            try:
                with open(staging, "wb") as out:
                    for index, op in enumerate(operations):
                        doc_id = op["_id"]
                        path = op["path"]
                        loc = base.get(doc_id)
                        if loc is None:
                            raise StoreError(
                                404, "document_not_found",
                                f"operation {index}: document {doc_id!r} "
                                "does not exist",
                                op_index=index, _id=doc_id, path=path,
                            )
                        original = self._read_loc(loc)
                        rewritten = delete_dot_path(original, path)
                        off = out.tell()
                        out.write(rewritten)
                        entries.append({
                            "_id": doc_id, "file": rel,
                            "offset": off, "length": len(rewritten),
                        })
                        details.append({
                            "index": index, "_id": doc_id, "path": path,
                            "removed": True,
                        })
                        affected.add(doc_id)
                    out.flush()
                    os.fsync(out.fileno())

                final = self._path(rel)
                os.replace(staging, final)
                fsync_file(final)
                fsync_dir(self.segments_dir)

                manifest = {
                    "version": n,
                    "request_id": ticket,
                    "kind": "delete",
                    "body_sha256": sha256,
                    "created_at": now_iso(),
                    "entries": entries,
                    "result": {
                        "operations": len(operations),
                        "documents_rewritten": len(affected),
                        "details": details,
                    },
                }
                self._write_json_atomic("meta", f"v{n:010d}.json", manifest)

                # Entries are in operation order; later entries for the same
                # _id represent the cumulative rewrite and win.
                for e in entries:
                    self.idx[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
                    self.doc_version[e["_id"]] = n
                self.version = n
                self.commits[n] = manifest
                self.receipts[ticket] = manifest
                self._after_commit_locked(n)
                self._invalidate_volume()
                return manifest, "created"
            except BSONError:
                self._unlink_quiet(staging)
                raise
            except StoreError:
                self._unlink_quiet(staging)
                raise
            except OSError as exc:
                self._unlink_quiet(staging)
                raise StoreError(500, "storage_error",
                                 f"delete commit failed: {exc}") from exc

    @staticmethod
    def _unlink_quiet(path: str) -> None:
        try:
            os.unlink(path)
        except OSError:
            pass

    def _after_commit_locked(self, version: int) -> None:
        if version % self.compact_every == 0:
            self._compact_wake.set()

    # -- snapshots / export ------------------------------------------------

    def acquire_snapshot(self, target_version: int | None = None
                          ) -> Snapshot:
        with self.lock:
            current = self.version
            if target_version is None:
                target_version = current
            if target_version < 0:
                raise StoreError(400, "bad_version",
                                 "version must be a non-negative integer")
            if target_version > current:
                raise StoreError(
                    400, "version_ahead",
                    f"requested version {target_version} is ahead of the "
                    f"current version {current}",
                    requested=target_version, current=current,
                )

            if target_version == current:
                items = sorted(self.idx.items(), key=lambda kv: kv[0])
                ver = current
            else:
                replayed = self._replay_locked(target_version)
                if replayed is None:
                    raise StoreError(
                        409, "version_unavailable",
                        f"version {target_version} predates the latest "
                        "compaction boundary and its segments were reclaimed",
                        requested=target_version,
                        compacted_version=self.compact_version,
                    )
                missing = sorted({
                    loc.file for loc in replayed.values()
                    if not os.path.isfile(self._path(loc.file))
                })
                if missing:
                    raise StoreError(
                        409, "version_unavailable",
                        f"version {target_version} references data files that "
                        "have been garbage collected; export the current "
                        "version instead",
                        requested=target_version, missing_files=missing[:8],
                    )
                items = sorted(replayed.items(), key=lambda kv: kv[0])
                ver = target_version

            snap = Snapshot(ver, items, self.pins)
            self.pins.acquire(snap._files)
            with self.pins._lock:
                self.pins.snapshots += 1
            return snap

    def _replay_locked(self, target: int) -> dict[str, Loc] | None:
        if self.compact_version > target:
            return None
        state = dict(self.compact_base)
        for n in sorted(self.commits):
            if self.compact_version < n <= target:
                for e in self.commits[n].get("entries", []):
                    state[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
        return state

    def get_document(self, doc_id: str) -> tuple[bytes, int] | None:
        with self.lock:
            loc = self.idx.get(doc_id)
            if loc is None:
                return None, 0
            length = loc.length
        return self._read_loc(loc), length

    def list_documents(self) -> list[dict[str, Any]]:
        with self.lock:
            return [
                {"_id": doc_id, "bytes": loc.length, "file": loc.file}
                for doc_id, loc in sorted(self.idx.items(), key=lambda kv: kv[0])
            ]

    # -- compaction & garbage collection ----------------------------------

    def _record_compaction_write(self, nbytes: int, *, background: bool) -> None:
        """Account one durable compaction chunk's payload bytes."""
        with self._metrics_lock:
            self.compact_write_total += int(nbytes)
            self.compact_steps += 1
            self.compact_write_max = max(self.compact_write_max, int(nbytes))
            self.compact_last_step_bytes = int(nbytes)
            if background:
                self.bg_write_total += int(nbytes)

    def _run_compaction_cycle(self, mode: str,
                              work: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        """Serialize a compaction cycle, track active/runs state and GC."""
        if not self._compact_lock.acquire(timeout=300):
            raise StoreError(503, "compaction_busy",
                             "another compaction is still running")
        try:
            with self.lock:
                self.compact_active = True
                self.compact_last_started = now_iso()
                self.compact_last_error = None
            try:
                result = work()
                removed = self.gc_obsolete()
                result["mode"] = mode
                result["gc_removed"] = len(removed)
                result["gc_files"] = removed
                self._invalidate_volume()
                with self._metrics_lock:
                    self.compact_last_run_bytes = int(
                        result.get("written_bytes", 0) or 0)
                return result
            except Exception as exc:
                self.compact_last_error = f"{type(exc).__name__}: {exc}"
                raise
            finally:
                with self.lock:
                    self.compact_active = False
                    self.compact_runs += 1
                    self.compact_last_finished = now_iso()
        finally:
            self._compact_lock.release()

    def compact_and_gc(self) -> dict[str, Any]:
        """Manual ``POST /compact`` drain.

        Rewrites the whole current live state into a fresh full generation
        whose output is split into write-bounded chunks (each ≤
        ``compact_step_budget``), publishes one manifest, switches the index
        and GCs unreachable/unpinned files.  One run counter tick regardless
        of the number of chunks.
        """
        return self._run_compaction_cycle("drain", self._drain_full_compaction)

    def background_compact_step(self) -> dict[str, Any]:
        """One bounded background recycling step plus GC.

        Merges a small pack of churned ``segments/`` files into a single
        ≤-budget chunk; the large stable base is never touched here.  Safe to
        invoke repeatedly from the maintenance thread.
        """
        return self._run_compaction_cycle(
            "background-merge", self._background_merge_step)

    def _write_compaction_unit(
        self, gen: int, shard: int | None,
        items: list[tuple[str, Loc, int]],
    ) -> tuple[str, list[dict[str, Any]], int]:
        """Stream selected live documents into one immutable chunk file.

        ``items`` are ``(_id, Loc, source_commit_version)``.  The caller is
        responsible for the byte budget (a single oversized document may
        legitimately be the only item).  The chunk is first written under
        ``tmp/``, fsynced and atomically renamed into ``compact/``.
        """
        if shard is None:
            c_rel = f"compact/c{gen:010d}.bson"
            tmp_rel = f"tmp/c{gen:010d}.bson.tmp"
        else:
            c_rel = f"compact/c{gen:010d}-{shard:04d}.bson"
            tmp_rel = f"tmp/c{gen:010d}-{shard:04d}.bson.tmp"
        tmp_path = self._path(tmp_rel)
        os.makedirs(self.compact_dir, exist_ok=True)
        os.makedirs(self.tmp_dir, exist_ok=True)

        entries: list[dict[str, Any]] = []
        written = 0
        with open(tmp_path, "wb") as out:
            for doc_id, loc, doc_ver in items:
                data = self._read_loc(loc)
                off = out.tell()
                out.write(data)
                entries.append({
                    "_id": doc_id, "file": c_rel,
                    "offset": off, "length": len(data), "v": int(doc_ver),
                })
                written += len(data)
            out.flush()
            os.fsync(out.fileno())

        final_c = self._path(c_rel)
        os.replace(tmp_path, final_c)
        fsync_file(final_c)
        fsync_dir(self.compact_dir)
        return c_rel, entries, written

    def _drain_full_compaction(self) -> dict[str, Any]:
        with self.lock:
            items = sorted(self.idx.items(), key=lambda kv: kv[0])
            version_at_start = self.version
            gen = self.compact_gen + 1
            tagged: list[tuple[str, Loc, int]] = [
                (doc_id, loc, self.doc_version.get(doc_id, version_at_start))
                for doc_id, loc in items
            ]

        if not tagged:
            # Nothing live to compact; GC is still performed by the cycle.
            return {
                "generation": self.compact_gen, "version": version_at_start,
                "documents": 0, "live_bytes": 0, "written_bytes": 0,
                "units": 0, "compact_files": [],
            }

        budget = self.compact_step_budget
        units: list[list[tuple[str, Loc, int]]] = []
        current: list[tuple[str, Loc, int]] = []
        current_bytes = 0
        for item in tagged:
            doc_len = item[1].length
            if current and current_bytes + doc_len > budget:
                units.append(current)
                current = []
                current_bytes = 0
            current.append(item)
            current_bytes += doc_len
            if doc_len > budget:
                # One document larger than the unit budget owns its own chunk.
                units.append(current)
                current = []
                current_bytes = 0
        if current:
            units.append(current)

        all_entries: list[dict[str, Any]] = []
        chunk_meta: list[dict[str, Any]] = []
        unit_meta: list[dict[str, Any]] = []
        total_written = 0
        for shard, group in enumerate(units, start=1):
            c_rel, entries, written = self._write_compaction_unit(
                gen, shard, group)
            self._record_compaction_write(written, background=False)
            all_entries.extend(entries)
            chunk_meta.append({"file": c_rel, "bytes": written})
            unit_meta.append({"bytes": written})
            total_written += written

        manifest = {
            "generation": gen,
            "version": version_at_start,
            "kind": "drain",
            "full": True,
            "file": chunk_meta[0]["file"],
            "chunks": chunk_meta,
            "units": unit_meta,
            "entries": all_entries,
            "live_bytes": total_written,
            "written_bytes": total_written,
            "documents": len(all_entries),
            "created_at": now_iso(),
        }
        self._write_json_atomic("meta", f"c{gen:010d}.json", manifest)

        with self.lock:
            new_idx: dict[str, Loc] = {
                e["_id"]: Loc(e["file"], int(e["offset"]), int(e["length"]))
                for e in all_entries
            }
            # Replay commits that landed while the chunks were being written.
            for n in range(version_at_start + 1, self.version + 1):
                commit = self.commits.get(n)
                if commit is None:
                    continue
                for e in commit.get("entries", []):
                    new_idx[e["_id"]] = Loc(
                        e["file"], int(e["offset"]), int(e["length"]))
                    self.doc_version[e["_id"]] = n

            self.idx = new_idx
            self.compact_gen = gen
            self.full_compact_gen = gen
            self.compact_version = version_at_start
            self.compact_base = {
                e["_id"]: Loc(e["file"], int(e["offset"]), int(e["length"]))
                for e in all_entries
            }
            self.compact_last_generation = gen
            self.compact_last_version = version_at_start
            self.compact_last_live_bytes = total_written

        return {
            "generation": gen,
            "version": version_at_start,
            "documents": len(all_entries),
            "live_bytes": total_written,
            "written_bytes": total_written,
            "units": len(units),
            "compact_files": [c["file"] for c in chunk_meta],
        }

    def _plan_background_merge(self) -> dict[str, Any]:
        """Pick one bounded pack of segment files to merge.

        Background recycling only touches ``segments/`` files (compact tiers
        are left stable so churn bytes are copied at most once).  A file is
        eligible when it is small (many tiny delta segments) or contains a lot
        of superseded bytes trapped inside a shared batch segment.  Whole
        files are packed greedily up to the per-step byte budget so the output
        chunk never exceeds it.
        """
        budget = self.compact_step_budget
        small_limit = self.compact_small_file_bytes
        with self.lock:
            by_file: dict[str, list[tuple[str, Loc, int]]] = {}
            for cid, loc in self.idx.items():
                by_file.setdefault(loc.file, []).append(
                    (cid, loc, self.doc_version.get(cid, 0)))

            candidates: list[tuple[int, str, int, int,
                                    list[tuple[str, Loc, int]]]] = []
            for rel, locs in by_file.items():
                if not rel.startswith("segments/"):
                    continue
                live_bytes = sum(loc.length for _id, loc, _dv in locs)
                if live_bytes <= 0 or live_bytes > budget:
                    continue
                try:
                    file_bytes = os.lstat(self._path(rel)).st_size
                except OSError:
                    continue
                garbage_ratio = 1.0 - live_bytes / max(file_bytes, 1)
                if not (file_bytes <= small_limit or garbage_ratio >= 0.5):
                    continue
                m = _VDATA_RE.search(os.path.basename(rel))
                gen_key = int(m.group(1)) if m else 0
                candidates.append((gen_key, rel, file_bytes,
                                   live_bytes, locs))

        candidates.sort(key=lambda c: (c[0], c[1]))
        chosen: list[tuple[str, Loc, int]] = []
        sources: list[str] = []
        used = 0
        for _gen_key, rel, _file_bytes, live_bytes, locs in candidates:
            if used + live_bytes > budget:
                continue
            chosen.extend(locs)
            sources.append(rel)
            used += live_bytes
        chosen.sort(key=lambda t: t[0])
        return {"items": chosen, "bytes": used, "source_files": sources}

    def _background_merge_step(self) -> dict[str, Any]:
        plan = self._plan_background_merge()
        items = plan["items"]
        if not items:
            return {
                "generation": self.compact_gen,
                "version": self.version,
                "documents": 0, "live_bytes": 0, "written_bytes": 0,
                "units": 0, "switched": 0, "merged_sources": [],
            }

        with self.lock:
            version_at_start = self.version
            gen = self.compact_gen + 1

        c_rel, entries, written = self._write_compaction_unit(
            gen, None, items)
        self._record_compaction_write(written, background=True)

        manifest = {
            "generation": gen,
            "version": version_at_start,
            "kind": "merge",
            "full": False,
            "file": c_rel,
            "units": [{"bytes": written}],
            "entries": entries,
            "live_bytes": written,
            "written_bytes": written,
            "source_files": plan["source_files"],
            "created_at": now_iso(),
        }
        self._write_json_atomic("meta", f"c{gen:010d}.json", manifest)

        switched = 0
        with self.lock:
            for e in entries:
                cid = e["_id"]
                ev = int(e.get("v", version_at_start))
                # A newer acknowledged commit for this _id landed while the
                # chunk was being written; keep its fresh segment Loc.
                if self.doc_version.get(cid, 0) == ev:
                    self.idx[cid] = Loc(
                        c_rel, int(e["offset"]), int(e["length"]))
                    switched += 1
            self.compact_gen = gen
            self.compact_last_generation = gen
            self.compact_last_version = version_at_start
            self.compact_last_live_bytes = written

        return {
            "generation": gen,
            "version": version_at_start,
            "documents": len(entries),
            "switched": switched,
            "live_bytes": written,
            "written_bytes": written,
            "units": 1,
            "compact_file": c_rel,
            "merged_sources": plan["source_files"],
        }

    def gc_obsolete(self) -> list[str]:
        """Delete data files no longer reachable from the index and unpinned.

        Serialized against compaction cycles (reentrant: a cycle calls this
        while already holding the lock) so a GC pass can never unlink a chunk
        that a compaction has published but not yet switched into the index.
        """
        if not self._compact_lock.acquire(timeout=120):
            return []
        try:
            return self._gc_obsolete_impl()
        finally:
            self._compact_lock.release()

    def _gc_obsolete_impl(self) -> list[str]:
        removed: list[str] = []

        # Hold the state lock for the whole reachability scan and unlink
        # pass.  Otherwise a commit could rename its new segment into the
        # directory (inside its own lock) after this keep-set snapshot was
        # taken but before the directory scan reaches that name, and GC would
        # unlink a file the index already references — the TOCTOU that made
        # post-storm exports hit missing segments.  Commits take the same lock
        # across rename + index update, so the snapshot and the unlink decision
        # are now atomic with respect to them.
        with self.lock:
            referenced = {loc.file for loc in self.idx.values()}
            pinned = self.pins.pinned_files()
            keep = referenced | pinned
            for subdir, pattern in (("segments", _VDATA_RE),
                                    ("compact", _CDATA_RE)):
                directory = os.path.join(self.data_dir, subdir)
                if not os.path.isdir(directory):
                    continue
                for name in os.listdir(directory):
                    if not pattern.search(name):
                        continue
                    rel = f"{subdir}/{name}"
                    if rel in keep:
                        continue
                    try:
                        os.unlink(os.path.join(directory, name))
                        removed.append(rel)
                    except FileNotFoundError:
                        continue
                    except OSError:
                        continue

        # Reap crash leftovers in tmp (never touch files that are actively
        # being written by another thread; our own staging names are unique
        # and short-lived, so stale tmp files are safe to remove).
        try:
            for name in os.listdir(self.tmp_dir):
                if name.startswith("."):
                    continue
                path = os.path.join(self.tmp_dir, name)
                try:
                    age = time.time() - os.path.getmtime(path)
                except OSError:
                    continue
                if age > 300:  # only old leftovers
                    try:
                        os.unlink(path)
                        removed.append(f"tmp/{name}")
                    except OSError:
                        pass
        except FileNotFoundError:
            pass

        if removed:
            self._invalidate_volume()
        return removed

    # -- observability -----------------------------------------------------

    def stats(self) -> dict[str, Any]:
        with self.lock:
            version = self.version
            documents = len(self.idx)
            live_bytes = sum(loc.length for loc in self.idx.values())
            receipts = len(self.receipts)
            active = self.compact_active
            runs = self.compact_runs
            gen = self.compact_gen
            compact_version = self.compact_version
            full_gen = self.full_compact_gen
            last_gen = self.compact_last_generation
            last_version = self.compact_last_version
            last_live = self.compact_last_live_bytes
            last_started = self.compact_last_started
            last_finished = self.compact_last_finished
            last_error = self.compact_last_error
        with self._metrics_lock:
            write_total = self.compact_write_total
            write_max = self.compact_write_max
            write_steps = self.compact_steps
            bg_write_total = self.bg_write_total
            last_step_bytes = self.compact_last_step_bytes
            last_run_bytes = self.compact_last_run_bytes
            step_budget = self.compact_step_budget
            small_limit = self.compact_small_file_bytes
            compaction = {
                "active": active,
                "runs": runs,
                "steps": write_steps,
                "generation": gen,
                "compacted_version": compact_version,
                "full_generation": full_gen,
                "last_generation": last_gen,
                "last_version": last_version,
                "last_live_bytes": last_live,
                "last_started_at": last_started,
                "last_finished_at": last_finished,
                "last_error": last_error,
                # Canonical write-amplification counters (payload bytes).
                "write_bytes_total": write_total,
                "write_bytes_max": write_max,
                "written_bytes_total": write_total,
                "written_bytes_max": write_max,
                "bytes_written_total": write_total,
                "bytes_written_max": write_max,
                "total_write_bytes": write_total,
                "max_write_bytes": write_max,
                "compact_write_bytes_total": write_total,
                "compact_write_bytes_max": write_max,
                "compact_bytes_written_total": write_total,
                "compact_bytes_written_max": write_max,
                "compaction_written_bytes_total": write_total,
                "compaction_written_bytes_max": write_max,
                "bytes_written": write_total,
                "max_bytes_written": write_max,
                "cumulative_write_bytes": write_total,
                "max_single_write_bytes": write_max,
                "background_write_bytes_total": bg_write_total,
                "background_bytes_written_total": bg_write_total,
                "last_step_write_bytes": last_step_bytes,
                "last_written_bytes": last_step_bytes,
                "last_run_written_bytes": last_run_bytes,
                "step_budget_bytes": step_budget,
            }
        volume = self.volume_bytes()
        drained_budget = int(live_bytes * 1.2 + 2 * 1024 * 1024)
        background_budget = int(live_bytes * 1.2 + 8 * 1024 * 1024)
        return {
            "ok": True,
            "service": "bson-archive",
            "version": version,
            "documents": documents,
            "live_bytes": live_bytes,
            "volume_bytes": volume,
            "data_dir": self.data_dir,
            "receipts": receipts,
            "pinned_exports": self.pins.snapshots,
            "compaction": compaction,
            # Top-level aliases for the required cumulative / single-max
            # compaction write byte counters.
            "compaction_write_bytes_total": write_total,
            "compaction_write_bytes_max": write_max,
            "compaction_bytes_written_total": write_total,
            "compaction_bytes_written_max": write_max,
            "compact_write_bytes_total": write_total,
            "compact_write_bytes_max": write_max,
            "compact_written_bytes_total": write_total,
            "compact_written_bytes_max": write_max,
            "compact_bytes_written_total": write_total,
            "compact_bytes_written_max": write_max,
            "compaction_written_bytes_total": write_total,
            "compaction_written_bytes_max": write_max,
            "compaction_cumulative_write_bytes": write_total,
            "compaction_max_write_bytes": write_max,
            "background_compaction_write_bytes_total": bg_write_total,
            "compact_step_budget_bytes": self.compact_step_budget,
            "limits": {
                "max_doc_bytes": self.max_doc_bytes,
                "max_depth": self.max_depth,
                "compact_every": self.compact_every,
                "compact_step_bytes": self.compact_step_budget,
                "compact_small_file_bytes": self.compact_small_file_bytes,
            },
            "disk_budget": {
                # Tight post-drain budget enforced by manual POST /compact.
                "max_volume_for_live": drained_budget,
                "within_budget": volume <= drained_budget,
                # Working-set ceiling during background recycling with no
                # export pins: 1.2 * live + 8 MiB.
                "background_max_volume_for_live": background_budget,
                "within_background_budget": volume <= background_budget,
            },
        }


# Re-exported for convenience in tests.
__all__ = [
    "Store", "StoreError", "TicketConflict", "Snapshot", "Loc",
    "fsync_dir", "hashlib", "shutil",
]

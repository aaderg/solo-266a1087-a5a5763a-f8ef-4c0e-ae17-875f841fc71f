"""Runtime configuration, all overridable through environment variables."""

from __future__ import annotations

import os


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw.strip())
    except ValueError:
        return default
    return value if value > 0 else default


def _env_ports() -> list[int]:
    raw = os.environ.get("LISTEN_PORTS") or os.environ.get("PORT") or "8080"
    ports: list[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            port = int(part)
        except ValueError:
            continue
        if 1 <= port <= 65535 and port not in ports:
            ports.append(port)
    return ports or [8080]


#: Root of the persistent volume (Docker named volume mounted here).
DATA_DIR: str = os.environ.get("DATA_DIR", "/data")

#: Bind address.
HOST: str = os.environ.get("HOST", "0.0.0.0")

#: One or more comma separated listen ports (defaults to 8080).
PORTS: list[int] = _env_ports()

#: Maximum accepted size in bytes of a single BSON document (declared and
#: actual structure are both enforced).  16 MiB by default.
MAX_DOC_BYTES: int = _env_int("MAX_DOC_BYTES", 16 * 1024 * 1024)

#: Maximum nesting depth of embedded documents (top-level doc is depth 0).
MAX_DEPTH: int = _env_int("MAX_DEPTH", 64)

#: Number of committed versions between automatic background compactions.
COMPACT_EVERY: int = _env_int("COMPACT_EVERY", 24)


def _env_bytes(name: str, default: int) -> int:
    """Parse a byte size env value: plain int bytes, or ``<n>MiB``/``<n>K``."""
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    text = raw.strip()
    mult = 1
    suffix = text[-3:].lower() if len(text) >= 3 else ""
    if suffix in ("mib",):
        mult = 1024 * 1024
        text = text[:-3].strip()
    elif suffix[-2:].lower() == "kb" and len(text) >= 2:
        mult = 1024
        text = text[:-2].strip()
    elif text[-1:].lower() == "m":
        mult = 1024 * 1024
        text = text[:-1].strip()
    elif text[-1:].lower() == "k":
        mult = 1024
        text = text[:-1].strip()
    try:
        value = float(text) * mult if "." in text else int(text) * mult
    except ValueError:
        return default
    return int(value) if value > 0 else default


#: Maximum payload bytes a single background compaction step (or one drain
#: chunk) may rewrite.  The task budget is 4 MiB per single compaction write.
COMPACT_STEP_BYTES: int = _env_bytes("COMPACT_STEP_BYTES", 4 * 1024 * 1024)
#: Backwards-compatible MiB knob (only used when COMPACT_STEP_BYTES unset).
if not (os.environ.get("COMPACT_STEP_BYTES") or "").strip():
    _mib = os.environ.get("COMPACT_STEP_MIB")
    if _mib and _mib.strip():
        try:
            COMPACT_STEP_BYTES = max(
                64 * 1024, int(float(_mib.strip()) * 1024 * 1024))
        except ValueError:
            pass

#: Segment files at or below this size are eligible for opportunistic merge
#: in one bounded background step (the per-step byte budget still caps output).
COMPACT_SMALL_FILE_BYTES: int = _env_bytes(
    "COMPACT_SMALL_FILE_BYTES", 256 * 1024)

#: Poll interval (seconds) for the maintenance/reaper thread.
MAINT_INTERVAL_SECONDS: float = float(
    os.environ.get("MAINT_INTERVAL_SECONDS", "2") or "2"
)

#: JSON control-body limit (delete batches / envelopes).
MAX_JSON_BYTES: int = _env_int("MAX_JSON_BYTES", 4 * 1024 * 1024)

#: Ticket length cap.
MAX_TICKET_LEN: int = _env_int("MAX_TICKET_LEN", 200)

SERVICE_NAME = "bson-archive"
SERVICE_VERSION = "1.1.0"
BSON_SPEC = "BSON 1.1"

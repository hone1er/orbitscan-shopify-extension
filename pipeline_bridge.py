# SPDX-License-Identifier: AGPL-3.0-or-later
"""Scan-to-Print-to-Store Pipeline Bridge for OrbitScan Studio.

Provides an optional FastAPI APIRouter (`/api/pipeline`) connecting OrbitScan Studio
sessions and direct scan uploads to an external Scan-to-Print-to-Store automation
workspace (`inbox_watch.py`, `bin/meshkit`, `t3` CLI, NAS drop folder, and store sync).
All external workspace/NAS/store paths default to disabled unless configured via
`ORBITSCAN_PIPELINE_*` environment variables.
"""

from __future__ import annotations

import asyncio
import base64
from contextlib import suppress
import datetime as dt
import importlib.util
import inspect
import io
import json
import math
import mimetypes
import os
import re
import shutil
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.parse import quote, unquote

from fastapi import APIRouter, HTTPException, Query, Request, UploadFile
from fastapi.responses import FileResponse
from PIL import Image

from security import ensure_within_dir, read_upload_limited

ROOT_DIR = Path(__file__).resolve().parent
DEFAULT_SCANS_DIR = ROOT_DIR / "scans"


def _env_path(primary: str, legacy: str = "", default: Optional[Path] = None) -> Path:
    raw = os.environ.get(primary) or (os.environ.get(legacy) if legacy else None)
    if raw and raw.strip():
        return Path(raw.strip()).expanduser()
    if default is not None:
        return default
    return ROOT_DIR / ".unconfigured" / primary.lower()


DEFAULT_WORKSPACE = _env_path("ORBITSCAN_PIPELINE_WORKSPACE", "PIPELINE_WORKSPACE")
DEFAULT_STATE_PATH = _env_path(
    "ORBITSCAN_PIPELINE_STATE_PATH",
    "PIPELINE_STATE_PATH",
    default=DEFAULT_SCANS_DIR / "_pipeline_state.json",
)
DEFAULT_NAS_MOUNT = _env_path("ORBITSCAN_PIPELINE_NAS_MOUNT", "PIPELINE_NAS_MOUNT")
DEFAULT_NAS_INBOX = _env_path("ORBITSCAN_PIPELINE_NAS_INBOX", "PIPELINE_NAS_INBOX")
DEFAULT_SHOPIFY_DIR = _env_path("ORBITSCAN_PIPELINE_STORE_DIR", "PIPELINE_SHOPIFY_DIR")
DEFAULT_T3_BIN = _env_path(
    "ORBITSCAN_PIPELINE_T3_BIN",
    "PIPELINE_T3_BIN",
    default=Path(shutil.which("t3") or str(Path.home() / ".local/bin/t3")),
)
WORKFLOW_THREAD_ID = (
    os.environ.get("ORBITSCAN_WORKFLOW_THREAD")
    or os.environ.get("MESHKIT_WORKFLOW_THREAD")
    or ""
).strip()

SUPPORTED_MODELS: Tuple[str, ...] = ("opus", "sonnet", "fable", "neon", "carbon", "hydrogen")

MODEL_CATALOG: List[Dict[str, str]] = [
    {"id": "opus", "label": "Claude Opus 5.5 (Recommended)", "provider": "claudeAgent", "model": "claude-opus-5-5"},
    {"id": "sonnet", "label": "Claude Sonnet 5.5", "provider": "claudeAgent", "model": "claude-sonnet-5-5"},
    {"id": "fable", "label": "Claude Fable 5.2", "provider": "claudeAgent", "model": "claude-fable-5-2"},
    {"id": "neon", "label": "Gemini 4 Neon", "provider": "antigravity", "model": "gemini-4-neon"},
    {"id": "carbon", "label": "Gemini 4 Carbon", "provider": "antigravity", "model": "gemini-4-carbon"},
    {"id": "hydrogen", "label": "Gemini 4 Hydrogen", "provider": "antigravity", "model": "gemini-4-hydrogen"},
]

MODEL_ALIAS_MAP: Dict[str, Tuple[str, str, str]] = {
    "opus": ("opus", "claudeAgent", "claude-opus-5-5"),
    "opus 5.5": ("opus", "claudeAgent", "claude-opus-5-5"),
    "claude-opus-5-5": ("opus", "claudeAgent", "claude-opus-5-5"),
    "claude": ("opus", "claudeAgent", "claude-opus-5-5"),
    "sonnet": ("sonnet", "claudeAgent", "claude-sonnet-5-5"),
    "sonnet 5.5": ("sonnet", "claudeAgent", "claude-sonnet-5-5"),
    "claude-sonnet-5-5": ("sonnet", "claudeAgent", "claude-sonnet-5-5"),
    "fable": ("fable", "claudeAgent", "claude-fable-5-2"),
    "fable 5.2": ("fable", "claudeAgent", "claude-fable-5-2"),
    "claude-fable-5-2": ("fable", "claudeAgent", "claude-fable-5-2"),
    "gemini": ("neon", "antigravity", "gemini-4-neon"),
    "neon": ("neon", "antigravity", "gemini-4-neon"),
    "gemini 4 neon": ("neon", "antigravity", "gemini-4-neon"),
    "gemini-4-neon": ("neon", "antigravity", "gemini-4-neon"),
    "carbon": ("carbon", "antigravity", "gemini-4-carbon"),
    "gemini 4 carbon": ("carbon", "antigravity", "gemini-4-carbon"),
    "gemini-4-carbon": ("carbon", "antigravity", "gemini-4-carbon"),
    "hydrogen": ("hydrogen", "antigravity", "gemini-4-hydrogen"),
    "gemini 4 hydrogen": ("hydrogen", "antigravity", "gemini-4-hydrogen"),
    "gemini-4-hydrogen": ("hydrogen", "antigravity", "gemini-4-hydrogen"),
}

DEFAULT_MATERIALS: List[str] = ["PETG", "PETG-CF", "ASA", "PLA", "TPU", "PPS-CF", "you decide"]
VALID_KICKOFF_MODES: Tuple[str, ...] = ("instant", "nas_drop", "dry_run")

SCAN_EXTENSIONS = {".stl", ".obj", ".mtl", ".3mf", ".ply", ".glb", ".usdz", ".zip"}
PHOTO_EXTENSIONS = {".jpg", ".jpeg", ".png", ".heic", ".heif", ".webp"}
ALLOWED_ARTIFACT_EXTENSIONS = {
    ".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg",
    ".stl", ".3mf", ".obj", ".mtl", ".ply", ".glb", ".usdz",
    ".step", ".stp", ".sc",
    ".md", ".txt", ".json", ".csv", ".pdf", ".gcode",
}

# Exact notes.txt key order matching notes-template.txt and meshkit.inbox_prep.FIELD_ALIASES
NOTES_FIELD_SPEC: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    ("part", ("part", "part_name", "name")),
    ("what it fits", ("what_it_fits", "what it fits", "compatibility", "fits")),
    ("material", ("material", "filament")),
    ("how many to print", ("how_many_to_print", "how many to print", "quantity", "qty")),
    ("one real measurement in mm", ("one_real_measurement_mm", "one real measurement in mm", "measurement_primary", "scale_measurement_mm")),
    ("other measurements (mm)", ("other_measurements_mm", "other measurements (mm)", "measurements_other")),
    ("holes / mounts", ("holes_mounts", "holes / mounts", "holes")),
    ("hardware in the scan that is NOT part of the print", ("non_plastic_hardware", "hardware in the scan that is NOT part of the print", "hardware_to_ignore", "hardware")),
    ("damage to repair", ("damage_to_repair", "damage to repair", "damage")),
    ("what passes through or mates against it", ("mating_parts", "what passes through or mates against it", "mating_and_pass_through")),
    ("inside / wall thickness", ("wall_thickness", "inside / wall thickness", "inside_wall_thickness", "wall_and_inside")),
    ("logos, text, or surface texture", ("logos_texture", "logos, text, or surface texture", "logos_and_text", "surface_texture")),
    ("supports", ("supports", "support_strategy")),
    ("test piece first", ("test_piece_first", "test piece first", "test_piece")),
    ("shop listing", ("shop_listing", "shop listing", "store_listing")),
    ("price", ("price", "retail_price")),
    ("anything else", ("anything_else", "anything else", "extra", "notes")),
    ("model", ("model", "ai_model")),
)

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$")
CANONICAL_STATUSES = ("queued", "claimed", "started", "need_help", "handoff", "failed")
VALID_TEST_PRINT_OUTCOMES = ("pass", "tweak", "fail")
TEST_PRINT_TO_MESHKIT_RESULT = {"pass": "worked", "tweak": "partly", "fail": "failed"}

# Dead-center HSV matches for meshkit.image_analysis.photo_detect_markups:
# red (H<=18 or >=330, S>=0.62, V>=0.45), yellow (H 42..68, S>=0.68, V>=0.65), cyan (H 168..202, S>=0.65, V>=0.55)
MARKUP_COLORS: List[Dict[str, str]] = [
    {"id": "red", "label": "Defect / Cut / Fix", "hex": "#ff1e1e", "meaning": "Defect, collision, or geometry to remove/fix"},
    {"id": "yellow", "label": "Dimension / Tweak", "hex": "#ffe600", "meaning": "Clearance, tolerance, or dimension to adjust"},
    {"id": "cyan", "label": "Keep / Reference / Add", "hex": "#00e5ff", "meaning": "Feature to preserve, smooth, or match"},
]
MAX_MARKUP_PNG_BYTES = 25 * 1024 * 1024


@dataclass
class PipelineSettings:
    scans_dir: Path = DEFAULT_SCANS_DIR
    workspace_dir: Path = DEFAULT_WORKSPACE
    state_path: Path = DEFAULT_STATE_PATH
    nas_mount: Path = DEFAULT_NAS_MOUNT
    nas_inbox_dir: Path = DEFAULT_NAS_INBOX
    shopify_dir: Path = DEFAULT_SHOPIFY_DIR
    t3_bin: Path = DEFAULT_T3_BIN
    workflow_thread_id: str = WORKFLOW_THREAD_ID

    @property
    def local_drops_dir(self) -> Path:
        return self.scans_dir / "_pipeline_drops"

    @property
    def queue_config_path(self) -> Path:
        return self.scans_dir / "_pipeline_queue.json"

    @property
    def meshkit_bin(self) -> Path:
        return self.workspace_dir / "bin" / "meshkit"

    @property
    def inbox_watch_path(self) -> Path:
        return self.workspace_dir / "tools" / "inbox" / "inbox_watch.py"


settings = PipelineSettings()


class _TTLCache:
    def __init__(self) -> None:
        self._store: Dict[str, Tuple[float, Any]] = {}

    def get(self, key: str, ttl_s: float) -> Tuple[bool, Any]:
        entry = self._store.get(key)
        if entry is None:
            return False, None
        ts, val = entry
        if time.monotonic() - ts > ttl_s:
            self._store.pop(key, None)
            return False, None
        return True, val

    def set(self, key: str, value: Any) -> None:
        self._store[key] = (time.monotonic(), value)

    def invalidate(self, prefix: str = "") -> None:
        if not prefix:
            self._store.clear()
            return
        for k in list(self._store.keys()):
            if k.startswith(prefix):
                self._store.pop(k, None)


_cache = _TTLCache()
_pipeline_lock = asyncio.Lock()
_inbox_watch_cache: Dict[str, ModuleType] = {}

_drainer_task: Optional[asyncio.Task] = None
_drainer_stop_event: Optional[asyncio.Event] = None
_drainer_notify_cb: Optional[Callable[..., Any]] = None

router = APIRouter(prefix="/api/pipeline", tags=["pipeline"])
pipeline_router = router  # Convenience alias for server mounting


# ---------------------------------------------------------------------------
# Helpers: validation, JSON reading, subprocess execution, inbox_watch loader
# ---------------------------------------------------------------------------

def _now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def _read_json_safe(path: Path) -> Optional[Dict[str, Any]]:
    try:
        if not path.is_file():
            return None
        data = json.loads(path.read_text(encoding="utf-8", errors="replace"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _read_text_safe(path: Path, max_bytes: int = 200_000) -> Optional[str]:
    try:
        if not path.is_file():
            return None
        raw = path.read_bytes()[:max_bytes]
        return raw.decode("utf-8", errors="replace")
    except OSError:
        return None


def _write_json_atomic(path: Path, data: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _validate_slug(slug: str) -> str:
    if not slug or not SAFE_ID_RE.match(slug):
        raise HTTPException(status_code=400, detail="Invalid job slug")
    return slug


def _validate_session_id(session_id: str) -> str:
    if not session_id or not SAFE_ID_RE.match(session_id):
        raise HTTPException(status_code=400, detail="Invalid source_session_id")
    return session_id


def _slugify(name: str) -> str:
    s = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:60]
    return s or "part"


def _safe_folder_name(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9 _-]+", " ", name).strip()
    cleaned = re.sub(r"\s+", " ", cleaned)[:64].strip(" ._-")
    return cleaned or "OrbitScan Part"


def _safe_upload_filename(filename: Optional[str], fallback: str) -> str:
    base = Path(filename or fallback).name
    base = re.sub(r"[^A-Za-z0-9._ -]+", "_", base).strip()
    if not base or base in (".", "..") or base.startswith("."):
        return fallback
    return base


def _is_nas_mounted() -> bool:
    mount = settings.nas_mount
    inbox = settings.nas_inbox_dir
    try:
        return mount.is_dir() and os.path.ismount(mount) and inbox.is_dir()
    except OSError:
        return False


def _normalize_model(raw: Optional[str]) -> Tuple[str, str, str, str]:
    """Return (short_id, provider, full_model, note)."""
    asked = (raw or "").strip().lower()
    if not asked:
        return ("opus", "claudeAgent", "claude-opus-5-5", "")
    if asked in MODEL_ALIAS_MAP:
        sid, prov, mod = MODEL_ALIAS_MAP[asked]
        return (sid, prov, mod, "")
    return (
        "opus",
        "claudeAgent",
        "claude-opus-5-5",
        f"Requested model {asked[:60]!r} is not supported; defaulted to opus (claude-opus-5-5).",
    )


def _load_inbox_watch() -> Optional[ModuleType]:
    path = settings.inbox_watch_path
    if not path.is_file():
        return None
    key = str(path.resolve())
    cached = _inbox_watch_cache.get(key)
    if cached is not None:
        return cached
    spec = importlib.util.spec_from_file_location("meshkit_inbox_watch", str(path))
    if spec is None or spec.loader is None:
        return None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    _inbox_watch_cache[key] = mod
    return mod


async def _run_subprocess_async(
    cmd: Sequence[str],
    timeout_s: float = 5.0,
    cwd: Optional[Path] = None,
    input_text: Optional[str] = None,
) -> Tuple[int, str, str]:
    try:
        proc = await asyncio.create_subprocess_exec(
            *[str(c) for c in cmd],
            stdin=asyncio.subprocess.PIPE if input_text is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(cwd) if cwd else None,
        )
        stdin_bytes = input_text.encode("utf-8") if input_text is not None else None
        try:
            stdout_b, stderr_b = await asyncio.wait_for(
                proc.communicate(input=stdin_bytes),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError:
            try:
                proc.kill()
                await proc.wait()
            except ProcessLookupError:
                pass
            return (-1, "", f"Command timed out after {timeout_s:.1f}s")
        return (
            proc.returncode or 0,
            stdout_b.decode("utf-8", errors="replace"),
            stderr_b.decode("utf-8", errors="replace"),
        )
    except OSError as exc:
        return (-2, "", str(exc))


# ---------------------------------------------------------------------------
# Notes serialization & atomic write
# ---------------------------------------------------------------------------

def _clean_note_value(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, bool):
        return "yes" if val else "no"
    text = str(val).strip()
    # Prevent multiline injection of bogus keys like "\nmodel: ..."
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    return "; ".join(lines)


def build_notes_text(fields: Dict[str, Any], auto_measurement: Optional[str] = None) -> str:
    """Serialize form/JSON fields into the exact `notes.txt` format expected by inbox_watch & meshkit."""
    lowered: Dict[str, Any] = {str(k).strip().lower(): v for k, v in fields.items()}

    lines: List[str] = []
    for label, aliases in NOTES_FIELD_SPEC:
        raw_val: Any = ""
        for alias in aliases:
            if alias in fields and str(fields[alias] or "").strip():
                raw_val = fields[alias]
                break
            al_low = alias.lower()
            if al_low in lowered and str(lowered[al_low] or "").strip():
                raw_val = lowered[al_low]
                break

        val = _clean_note_value(raw_val)
        if label == "one real measurement in mm" and not val and auto_measurement:
            val = _clean_note_value(auto_measurement)
        elif label == "model":
            short_id, _, _, _ = _normalize_model(val)
            val = short_id

        lines.append(f"{label}: {val}" if val else f"{label}:")
    return "\n".join(lines) + "\n"


def write_notes_atomic(folder: Path, content: str) -> Path:
    """Atomically write notes.txt via .notes.tmp -> notes.txt AFTER media files are staged."""
    folder.mkdir(parents=True, exist_ok=True)
    tmp_path = folder / ".notes.tmp"
    final_path = folder / "notes.txt"
    with tmp_path.open("w", encoding="utf-8") as fh:
        fh.write(content)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, final_path)
    return final_path


# ---------------------------------------------------------------------------
# OrbitScan Studio session bundling (best mesh + top 8 sharpest photos + bbox)
# ---------------------------------------------------------------------------

def _frame_sharpness_score(frame: Dict[str, Any]) -> Tuple[int, float, float]:
    analysis = frame.get("analysis") or {}
    verdict = str(analysis.get("verdict") or "pass")
    not_rejected = 0 if verdict == "reject" else 1
    quality = analysis.get("quality") or {}
    center = float(quality.get("sharpness_center") or 0.0)
    glob = float(quality.get("sharpness_global") or 0.0)
    blended = center * 0.6 + glob * 0.4
    q_score = float(analysis.get("quality_score") or 0.0)
    return (not_rejected, blended, q_score)


def _format_auto_measurement(metrology: Optional[Dict[str, Any]]) -> Optional[str]:
    if not isinstance(metrology, dict):
        return None
    dims = metrology.get("dimensions_mm")
    if not isinstance(dims, dict):
        return None
    try:
        x = float(dims["x"])
        y = float(dims["y"])
        z = float(dims["z"])
    except (KeyError, TypeError, ValueError):
        return None
    if max(x, y, z) <= 0.0:
        return None

    longest_axis, longest_val = max((("X", x), ("Y", y), ("Z", z)), key=lambda item: item[1])
    calibrated = bool(metrology.get("calibrated"))
    rms = metrology.get("rms_error_mm")
    if calibrated and rms is not None:
        qual = f"OrbitScan Studio ArUco calibrated, RMS +/-{float(rms):.2f} mm"
    elif calibrated:
        qual = "OrbitScan Studio ArUco calibrated"
    else:
        qual = "OrbitScan Studio bounding box (uncalibrated scale)"
    return (
        f"overall {longest_axis} span {longest_val:.2f} mm "
        f"(bounding box {x:.2f} mm x {y:.2f} mm x {z:.2f} mm; {qual})"
    )


def select_session_bundle(session_dir: Path, max_photos: int = 8) -> Dict[str, Any]:
    """Inspect a OrbitScan session directory and choose the best calibrated mesh(es), sharpest photos, and mm bbox."""
    meta = _read_json_safe(session_dir / "session.json")
    if meta is None:
        raise HTTPException(status_code=404, detail=f"OrbitScan session '{session_dir.name}' not found")

    out_dir = session_dir / "output"
    mesh_priority = (
        "print_ready_cad_mm.stl",
        "stitched_full_360_mm.stl",
        "calibrated_part_mm.stl",
    )
    selected_meshes: List[Path] = []
    primary_mesh: Optional[Path] = None
    for name in mesh_priority:
        cand = out_dir / name
        if cand.is_file():
            primary_mesh = cand
            selected_meshes.append(cand)
            break

    # Always include calibrated_part_mm.obj (plus companion .mtl / texture) if present
    obj_cand = out_dir / "calibrated_part_mm.obj"
    if obj_cand.is_file():
        selected_meshes.append(obj_cand)
        for comp in sorted(out_dir.iterdir()):
            if not comp.is_file():
                continue
            low = comp.name.lower()
            if comp.suffix.lower() == ".mtl" or (
                comp.suffix.lower() in (".png", ".jpg", ".jpeg")
                and ("tex" in low or "material" in low or comp.stem == obj_cand.stem)
            ):
                if comp not in selected_meshes:
                    selected_meshes.append(comp)

    frames_dir = session_dir / "frames"
    candidates: List[Tuple[Tuple[int, float, float], Dict[str, Any], Path]] = []
    for frame in meta.get("frames") or []:
        fname = frame.get("filename")
        if not fname:
            continue
        fpath = frames_dir / Path(str(fname)).name
        if fpath.is_file():
            candidates.append((_frame_sharpness_score(frame), frame, fpath))

    candidates.sort(key=lambda item: item[0], reverse=True)
    # Prefer non-rejected frames; fall back to rejected only if none are non-rejected
    non_rejected = [c for c in candidates if c[0][0] == 1]
    chosen_pool = non_rejected if non_rejected else candidates
    chosen_photos = chosen_pool[: max(0, max_photos)]

    metrology = meta.get("metrology")
    auto_measurement = _format_auto_measurement(metrology)
    dims = (metrology or {}).get("dimensions_mm") if isinstance(metrology, dict) else None

    return {
        "session_id": meta.get("id") or session_dir.name,
        "session_name": meta.get("name") or session_dir.name,
        "primary_mesh": primary_mesh,
        "mesh_paths": selected_meshes,
        "photo_paths": [p for _, _, p in chosen_photos],
        "photo_records": [
            {
                "id": f.get("id"),
                "filename": f.get("filename"),
                "thumb_url": f.get("thumb_url"),
                "sharpness_center": (f.get("analysis") or {}).get("quality", {}).get("sharpness_center"),
                "sharpness_global": (f.get("analysis") or {}).get("quality", {}).get("sharpness_global"),
                "verdict": (f.get("analysis") or {}).get("verdict"),
            }
            for _, f, _ in chosen_photos
        ],
        "dimensions_mm": dims,
        "calibrated": bool((metrology or {}).get("calibrated")) if isinstance(metrology, dict) else False,
        "rms_error_mm": (metrology or {}).get("rms_error_mm") if isinstance(metrology, dict) else None,
        "auto_measurement_mm": auto_measurement,
    }


# ---------------------------------------------------------------------------
# Spec open questions, Shopify receipts, Concurrency & Live CLI queries
# ---------------------------------------------------------------------------

def _spec_item_answered(item: Dict[str, Any]) -> bool:
    if item.get("tag") == "measured":
        return True
    conf = item.get("confirmed_by_user")
    return isinstance(conf, dict) and bool(conf.get("said"))


def extract_open_questions(spec: Optional[Dict[str, Any]]) -> List[str]:
    """Extract unanswered build questions from spec.json (matching meshkit.spec.open_questions)."""
    if not isinstance(spec, dict):
        return []
    out: List[str] = []
    scale = spec.get("scale")
    if isinstance(scale, dict) and scale.get("status") not in (None, "confirmed"):
        reason = scale.get("reason") or "scale not confirmed yet"
        out.append(f"Scale is unconfirmed: {reason}. Ask for one real measurement.")
    for d in spec.get("dimensions") or []:
        if isinstance(d, dict) and d.get("critical") and not _spec_item_answered(d):
            out.append(
                f"Critical dimension '{d.get('name')}' = {d.get('value_mm')} mm is {d.get('tag')} "
                f"({d.get('source', 'unspecified')}). Confirm it with the user."
            )
    for f in spec.get("fit_checks") or []:
        if isinstance(f, dict) and not _spec_item_answered(f):
            size = f" {f['size_mm']} mm" if "size_mm" in f else ""
            out.append(
                f"Fit check '{f.get('name')}'{size} rests on a size that is {f.get('tag')} "
                f"({f.get('source', 'unspecified')}). Confirm it with the user."
            )
    if spec.get("mode") == "new_design":
        dims = [d for d in (spec.get("dimensions") or []) if isinstance(d, dict)]
        if not any(_spec_item_answered(d) for d in dims):
            out.append("New design with no measured dimension: ask for the sizes of whatever it mounts to or holds.")
    for explicit_key in ("ask_user_before_building", "open_questions"):
        extra = spec.get(explicit_key)
        if isinstance(extra, list):
            for q in extra:
                qs = str(q).strip()
                if qs and qs not in out:
                    out.append(qs)
    return out


def _read_shopify_folder(folder: Path) -> Dict[str, Any]:
    sync_data = _read_json_safe(folder / ".shopify-sync.json")
    receipt_data = _read_json_safe(folder / "_pipeline_receipt.json")
    sync_err = _read_text_safe(folder / "_SYNC_ERROR.txt", max_bytes=16_000)
    entry: Dict[str, Any] = {
        "folder": folder.name,
        "path": str(folder),
        "synced": sync_data is not None and not sync_err,
        "status": (sync_data or {}).get("status") or ("error" if sync_err else "staged"),
        "title": (sync_data or {}).get("title") or (receipt_data or {}).get("part_name") or folder.name,
        "price": (sync_data or {}).get("price"),
        "handle": (sync_data or {}).get("handle"),
        "product_id": (sync_data or {}).get("product_id"),
        "admin_url": (sync_data or {}).get("admin_url"),
        "storefront_url": (sync_data or {}).get("storefront_url"),
        "synced_at": (sync_data or {}).get("synced_at"),
        "staged_at": (receipt_data or {}).get("staged_at"),
        "sync_receipt": sync_data,
        "pipeline_receipt": receipt_data,
        "sync_error": sync_err.strip() if sync_err else None,
    }
    return entry


def _scan_shopify_index() -> List[Dict[str, Any]]:
    sdir = settings.shopify_dir
    if not sdir.is_dir():
        return []
    entries: List[Dict[str, Any]] = []
    try:
        for child in sorted(sdir.iterdir()):
            if not child.is_dir() or child.name.startswith((".", "_")):
                continue
            entries.append(_read_shopify_folder(child))
    except OSError:
        return []
    return entries


def _norm_tokens(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def _match_shopify_entries(
    slug: str,
    part_name: str,
    part_dir: Optional[Path],
    run_dirs: List[Path],
    staged_shop_folders: Any,
    shopify_index: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    matched: List[Dict[str, Any]] = []
    seen_paths: set[str] = set()

    def _add_path(p: Path) -> None:
        key = str(p)
        if key in seen_paths or not p.is_dir():
            return
        seen_paths.add(key)
        matched.append(_read_shopify_folder(p))

    # 1. Explicit paths recorded in pipeline.json staged_shop_folders
    if isinstance(staged_shop_folders, dict):
        for v in staged_shop_folders.values():
            if isinstance(v, str) and v.strip():
                _add_path(Path(v))
    elif isinstance(staged_shop_folders, list):
        for v in staged_shop_folders:
            if isinstance(v, str) and v.strip():
                _add_path(Path(v))
    elif isinstance(staged_shop_folders, str) and staged_shop_folders.strip():
        _add_path(Path(staged_shop_folders))

    # 2. Match via _pipeline_receipt.json run_dir / output_dir or folder slug match
    run_dir_strs = {str(r.resolve()) for r in run_dirs if r.exists()}
    part_dir_str = str(part_dir.resolve()) if part_dir and part_dir.exists() else None
    slug_norm = _norm_tokens(slug)
    slug_singular = slug_norm[:-1] if slug_norm.endswith("s") and len(slug_norm) > 4 else slug_norm
    part_norm = _norm_tokens(part_name) if part_name else ""

    for entry in shopify_index:
        if entry["path"] in seen_paths:
            continue
        receipt = entry.get("pipeline_receipt") or {}
        r_run = receipt.get("run_dir")
        r_out = receipt.get("output_dir")
        hit = False
        if r_run and str(Path(r_run)) in run_dir_strs:
            hit = True
        elif r_out and part_dir_str and str(Path(r_out)).startswith(part_dir_str):
            hit = True
        else:
            fnorm = _norm_tokens(entry["folder"])
            if slug_norm and (fnorm == slug_norm or fnorm.startswith(slug_norm + "_") or fnorm.startswith(slug_singular + "_")):
                hit = True
            elif part_norm and len(part_norm) >= 5 and (fnorm == part_norm or fnorm.startswith(part_norm + "_")):
                hit = True
        if hit:
            seen_paths.add(entry["path"])
            matched.append(entry)

    return matched


async def _check_concurrency_status(use_cache: bool = True) -> Dict[str, Any]:
    """Check whether any inbox thread is actively executing (non-blocking with short timeout + TTL cache)."""
    cache_key = f"concurrency:{settings.state_path}:{settings.workspace_dir}"
    if use_cache:
        ok, val = _cache.get(cache_key, ttl_s=12.0)
        if ok:
            return val

    state = _read_json_safe(settings.state_path) or {"snapshots": {}, "threads": {}}
    tracked = [(tid, meta) for tid, meta in (state.get("threads") or {}).items() if isinstance(meta, dict) and not meta.get("done")]
    result: Dict[str, Any] = {
        "max_concurrent_builds": 1,
        "busy": False,
        "busy_thread_id": None,
        "busy_slug": None,
        "tracked_open_threads": len(tracked),
        "note": "One active CAD/slicer build runs at a time on this 24 GB Mac; threads waiting for user replies do not block new builds.",
    }
    if not tracked or not settings.t3_bin.is_file() or not settings.workspace_dir.is_dir():
        _cache.set(cache_key, result)
        return result

    rc, stdout, _ = await _run_subprocess_async(
        [str(settings.t3_bin), "thread", "list", "--project", str(settings.workspace_dir), "--json"],
        timeout_s=4.0,
    )
    if rc != 0:
        _cache.set(cache_key, result)
        return result
    try:
        all_threads = json.loads(stdout)
        if not isinstance(all_threads, list):
            all_threads = []
    except ValueError:
        _cache.set(cache_key, result)
        return result

    def _is_active(info: Dict[str, Any]) -> bool:
        if info.get("status") in ("running", "starting", "queued", "preparing", "waiting"):
            return True
        return bool(info.get("pendingBackgroundTasks")) or bool(info.get("blockedOnThreadWait"))

    by_id = {t.get("threadId"): t for t in all_threads if isinstance(t, dict) and t.get("threadId")}
    active_parents = {
        t.get("parentThreadId") for t in all_threads
        if isinstance(t, dict) and t.get("parentThreadId") and _is_active(t)
    }
    for tid, meta in tracked:
        info = by_id.get(tid)
        if info and (_is_active(info) or tid in active_parents):
            result["busy"] = True
            result["busy_thread_id"] = tid
            result["busy_slug"] = meta.get("slug")
            break

    _cache.set(cache_key, result)
    return result


async def _fetch_t3_thread(thread_id: str, messages: int = 10, refresh: bool = False) -> Dict[str, Any]:
    cache_key = f"t3_show:{thread_id}:{messages}"
    if not refresh:
        ok, cached = _cache.get(cache_key, ttl_s=10.0)
        if ok:
            return {**cached, "cached": True}

    if not settings.t3_bin.is_file():
        return {"available": False, "thread_id": thread_id, "error": "t3 CLI not installed", "messages": [], "cached": False}

    rc, stdout, stderr = await _run_subprocess_async(
        [str(settings.t3_bin), "thread", "show", thread_id, "--messages", str(messages), "--json"],
        timeout_s=4.5,
    )
    if rc != 0:
        out = {
            "available": False,
            "thread_id": thread_id,
            "error": (stderr or stdout or f"exit {rc}").strip()[-300:],
            "messages": [],
            "cached": False,
        }
        _cache.set(cache_key, out)
        return out

    try:
        raw = json.loads(stdout)
    except ValueError:
        out = {"available": False, "thread_id": thread_id, "error": "Invalid JSON from t3 thread show", "messages": [], "cached": False}
        _cache.set(cache_key, out)
        return out

    tinfo = raw.get("thread") if isinstance(raw, dict) else {}
    tinfo = tinfo if isinstance(tinfo, dict) else {}
    raw_msgs = raw.get("messages") if isinstance(raw, dict) else []
    msgs = []
    if isinstance(raw_msgs, list):
        for m in raw_msgs[-messages:]:
            if isinstance(m, dict):
                msgs.append({
                    "role": m.get("role", "assistant"),
                    "text": (m.get("text") or "").strip(),
                    "run_id": m.get("runId"),
                })

    out = {
        "available": True,
        "thread_id": tinfo.get("threadId") or thread_id,
        "title": tinfo.get("title"),
        "status": tinfo.get("status"),
        "link": tinfo.get("link"),
        "model": tinfo.get("model"),
        "provider": tinfo.get("providerInstanceId"),
        "run_count": tinfo.get("runCount"),
        "settled": tinfo.get("settled"),
        "blocked_on_wait": tinfo.get("blockedOnThreadWait"),
        "pending_background_tasks": len(tinfo.get("pendingBackgroundTasks") or []),
        "created_at": tinfo.get("createdAt"),
        "updated_at": tinfo.get("updatedAt"),
        "messages": msgs,
        "error": None,
        "cached": False,
    }
    _cache.set(cache_key, out)
    return out


async def _fetch_meshkit_ledger_status(run_dir: Path, refresh: bool = False) -> Optional[Dict[str, Any]]:
    if not run_dir.is_dir():
        return None
    cache_key = f"meshkit_ledger:{run_dir}"
    if not refresh:
        ok, cached = _cache.get(cache_key, ttl_s=15.0)
        if ok:
            return cached

    if settings.meshkit_bin.is_file():
        rc, stdout, _ = await _run_subprocess_async(
            [str(settings.meshkit_bin), "ledger_status", str(run_dir)],
            timeout_s=5.0,
            cwd=settings.workspace_dir,
        )
        if rc == 0 and stdout.strip():
            try:
                parsed = json.loads(stdout)
                if isinstance(parsed, dict):
                    _cache.set(cache_key, parsed)
                    return parsed
            except ValueError:
                pass

    # Lightweight direct fallback if meshkit CLI is unavailable
    fallback = _read_ledger_summary_fast(run_dir)
    if fallback:
        _cache.set(cache_key, fallback)
    return fallback


async def _fetch_meshkit_verify_bundle(out_dir: Path, run_dir: Path, refresh: bool = False) -> Optional[Dict[str, Any]]:
    if not out_dir.is_dir() or not settings.meshkit_bin.is_file():
        return None
    cache_key = f"meshkit_verify:{out_dir}:{run_dir}"
    if not refresh:
        ok, cached = _cache.get(cache_key, ttl_s=20.0)
        if ok:
            return cached

    cmd = [str(settings.meshkit_bin), "verify_bundle", str(out_dir)]
    if run_dir.is_dir():
        cmd.extend(["--run-dir", str(run_dir)])
    rc, stdout, stderr = await _run_subprocess_async(cmd, timeout_s=6.0, cwd=settings.workspace_dir)
    if stdout.strip():
        try:
            parsed = json.loads(stdout)
            if isinstance(parsed, dict):
                _cache.set(cache_key, parsed)
                return parsed
        except ValueError:
            pass
    if rc != 0:
        err = {"ok": False, "passed": False, "error": (stderr or stdout or f"exit {rc}").strip()[-300:]}
        _cache.set(cache_key, err)
        return err
    return None


def _read_ledger_summary_fast(run_dir: Path) -> Optional[Dict[str, Any]]:
    """Fast local parse of run_meta.json + ledger.jsonl without spawning a subprocess (used for list view)."""
    if not run_dir.is_dir():
        return None
    meta = _read_json_safe(run_dir / "run_meta.json") or {}
    ledger_path = run_dir / "ledger.jsonl"
    iterations = 0
    latest_version = None
    latest_qa_passed = None
    latest_review = None
    latest_ts = meta.get("created_at")
    if ledger_path.is_file():
        try:
            with ledger_path.open("r", encoding="utf-8", errors="replace") as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        ev = json.loads(line)
                    except ValueError:
                        continue
                    if not isinstance(ev, dict):
                        continue
                    etype = ev.get("event")
                    if ev.get("timestamp"):
                        latest_ts = ev.get("timestamp")
                    if etype == "iteration":
                        iterations += 1
                        latest_version = ev.get("version_tag") or f"v{iterations}"
                        latest_qa_passed = ev.get("qa_passed")
                    elif etype == "review":
                        latest_review = {
                            "reviewer": ev.get("reviewer"),
                            "verdict": ev.get("verdict"),
                            "timestamp": ev.get("timestamp"),
                        }
        except OSError:
            pass

    if not meta and iterations == 0 and latest_review is None:
        return None
    return {
        "run_dir": str(run_dir),
        "part_name": meta.get("part_name"),
        "spec_path": meta.get("spec_path"),
        "created_at": meta.get("created_at"),
        "updated_at": latest_ts,
        "iteration_count": iterations,
        "latest_version": latest_version,
        "latest_qa_passed": latest_qa_passed,
        "latest_review": latest_review,
    }


# ---------------------------------------------------------------------------
# Job discovery & merging across state.json, local drops, NAS inbox, workspace
# ---------------------------------------------------------------------------

def _normalize_status(
    raw_status: Optional[str],
    *,
    has_thread: bool,
    has_handoff: bool,
    review_passed: bool,
    has_shopify_sync: bool,
    open_q_count: int,
    has_error: bool,
) -> str:
    rs = (raw_status or "").strip().lower()
    if rs == "failed" or has_error:
        return "failed"
    if rs in ("handoff", "done"):
        return "handoff"
    if rs == "need_help":
        return "need_help"
    if rs == "claimed":
        return "claimed"
    if rs == "started":
        if has_handoff and (review_passed or has_shopify_sync):
            return "handoff"
        return "started"
    if rs in ("queued", "dry_run", "staged"):
        return "queued"
    if has_shopify_sync or (has_handoff and review_passed):
        return "handoff"
    if has_thread:
        return "need_help" if open_q_count > 0 else "started"
    if has_handoff:
        return "handoff"
    return "queued"


def _find_preview_relpath(part_dir: Optional[Path], run_dirs: List[Path], drop_dir: Optional[Path]) -> Optional[str]:
    """Find best visual preview image relpath for a job card thumbnail."""
    if part_dir and part_dir.is_dir():
        for out_name in ("out", "out_left", "out_right"):
            od = part_dir / out_name
            if not od.is_dir():
                continue
            for pattern in ("* - preview.png", "*_hero.png", "*_views.png", "*.png"):
                hits = sorted(od.glob(pattern))
                if hits:
                    return f"part/{out_name}/{hits[0].name}"
        ps = part_dir / "work" / "photos_sheet.png"
        if ps.is_file():
            return "part/work/photos_sheet.png"
    for rdir in run_dirs:
        if not rdir.is_dir():
            continue
        for pattern in ("*_review.png", "*.png"):
            hits = sorted(rdir.glob(pattern))
            if hits:
                if len(run_dirs) > 0 and rdir == run_dirs[0]:
                    return f"run/{hits[0].name}"
                return f"subrun/{rdir.name}/{hits[0].name}"
    if drop_dir and drop_dir.is_dir():
        for sub in ("photos", "."):
            d = drop_dir / sub
            if d.is_dir():
                for p in sorted(d.iterdir()):
                    if p.is_file() and p.suffix.lower() in (".png", ".jpg", ".jpeg", ".webp"):
                        rel = p.relative_to(drop_dir).as_posix()
                        return f"drop/{rel}"
    return None


def _encode_artifact_url(slug: str, relpath: str) -> str:
    encoded = "/".join(quote(seg, safe="") for seg in relpath.split("/"))
    return f"/api/pipeline/jobs/{quote(slug, safe='')}/artifact/{encoded}"


def _build_stage_summary(
    status: str,
    ledger: Optional[Dict[str, Any]],
    shopify: List[Dict[str, Any]],
    open_q_count: int,
    dry_run: bool,
    kickoff_mode: Optional[str],
    queued_behind: Optional[str],
    is_workspace_only: bool = False,
) -> Dict[str, Any]:
    synced_count = sum(1 for s in shopify if s.get("synced"))
    err_count = sum(1 for s in shopify if s.get("sync_error"))
    iterations = int((ledger or {}).get("iteration_count") or 0)
    latest_ver = (ledger or {}).get("latest_version")
    qa_passed = (ledger or {}).get("latest_qa_passed")
    review = (ledger or {}).get("latest_review") or {}
    review_verdict = review.get("verdict")

    if status == "failed":
        stage, label = "failed", "Failed — check pipeline.json"
    elif synced_count > 0:
        stage = "shopify_synced"
        label = f"Live on Shopify ({synced_count} listing{'s' if synced_count != 1 else ''})"
    elif err_count > 0:
        stage, label = "shopify_error", "Shopify sync error"
    elif status == "handoff":
        stage, label = "handoff", f"Handoff Ready ({latest_ver})" if latest_ver else "Handoff Ready"
    elif status == "need_help":
        stage = "need_help"
        label = f"Needs Answer ({open_q_count} open)" if open_q_count else "Needs User Reply"
    elif status == "started":
        if review_verdict == "pass":
            stage, label = "review_passed", f"Review Passed ({latest_ver or 'ready'})"
        elif qa_passed:
            stage, label = "qa_passed", f"QA Passed ({latest_ver or f'iter {iterations}'})"
        elif iterations > 0:
            stage, label = "building", f"Iterating ({latest_ver or f'v{iterations}'})"
        else:
            stage, label = "started", "Agent Working"
    elif status == "claimed":
        stage, label = "claimed", "Claimed by Pipeline"
    elif dry_run:
        stage, label = "dry_run", "Dry Run Staged"
    elif queued_behind:
        stage, label = "queued_busy", f"Queued (waiting on {queued_behind})"
    elif kickoff_mode == "nas_drop":
        stage, label = "nas_drop", "Dropped to NAS Inbox"
    elif is_workspace_only and iterations > 0:
        if review_verdict == "pass":
            stage, label = "review_passed", f"Workspace Run · Review Pass ({latest_ver or f'v{iterations}'})"
        elif qa_passed:
            stage, label = "qa_passed", f"Workspace Run · QA Pass ({latest_ver or f'v{iterations}'})"
        else:
            stage, label = "workspace_run", f"Workspace Run ({iterations} iter{'s' if iterations != 1 else ''})"
    elif is_workspace_only:
        stage, label = "workspace_run", "Workspace Run"
    else:
        stage, label = "queued", "Queued Locally"

    return {
        "stage": stage,
        "label": label,
        "iteration_count": iterations,
        "latest_version": latest_ver,
        "qa_passed": qa_passed,
        "review_verdict": review_verdict,
        "open_questions_count": open_q_count,
        "shopify_synced_count": synced_count,
        "shopify_status": shopify[0].get("status") if shopify else None,
    }


def _discover_jobs_internal() -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """Scan all sources and return (public_job_list, internal_job_map_by_slug)."""
    ws = settings.workspace_dir
    runs_root = ws / "runs"
    drops_root = settings.local_drops_dir
    state = _read_json_safe(settings.state_path) or {"snapshots": {}, "threads": {}}
    shopify_index = _scan_shopify_index()

    raw_jobs: Dict[str, Dict[str, Any]] = {}

    def ensure_job(slug: str) -> Dict[str, Any]:
        if slug not in raw_jobs:
            raw_jobs[slug] = {
                "slug": slug,
                "part_name": None,
                "sources": set(),
                "part_dir": None,
                "run_dir": None,
                "sub_run_dirs": [],
                "drop_dir": None,
                "nas_dir": None,
                "inbox_json": None,
                "pipeline_json": None,
                "drop_meta": None,
                "state_entry": None,
                "thread_id": None,
                "thread_link": None,
                "model": None,
                "provider": None,
                "received_at": None,
                "updated_at": None,
                "source_session_id": None,
                "kickoff_mode": None,
                "dry_run": False,
                "queued_behind": None,
            }
        return raw_jobs[slug]

    # 1. State.json threads
    for tid, meta in (state.get("threads") or {}).items():
        if not isinstance(meta, dict):
            continue
        slug = str(meta.get("slug") or "").strip()
        if not slug or not SAFE_ID_RE.match(slug):
            continue
        j = ensure_job(slug)
        j["sources"].add("state")
        j["state_entry"] = meta
        j["thread_id"] = tid
        j["received_at"] = j["received_at"] or meta.get("started_at")
        folder_str = meta.get("folder")
        if folder_str:
            fp = Path(folder_str)
            if fp.is_dir():
                if str(fp).startswith(str(drops_root)):
                    j["drop_dir"] = fp
                else:
                    j["nas_dir"] = fp
                pj = _read_json_safe(fp / "pipeline.json")
                if pj:
                    j["pipeline_json"] = pj

    # 2. Local staged drops under scans/_pipeline_drops/
    if drops_root.is_dir():
        for child in sorted(drops_root.iterdir()):
            if not child.is_dir() or child.name.startswith("."):
                continue
            dmeta = _read_drop_meta(child) or None
            pjson = _read_json_safe(child / "pipeline.json")
            slug = (
                (pjson or {}).get("slug")
                or (dmeta or {}).get("slug")
                or _slugify(child.name)
            )
            if not SAFE_ID_RE.match(slug):
                slug = _slugify(slug)
            j = ensure_job(slug)
            j["sources"].add("local_drop")
            j["drop_dir"] = child
            if dmeta:
                j["drop_meta"] = dmeta
                j["part_name"] = j["part_name"] or dmeta.get("part_name")
                j["source_session_id"] = dmeta.get("source_session_id")
                j["kickoff_mode"] = dmeta.get("kickoff_mode")
                j["dry_run"] = bool(dmeta.get("dry_run", False))
                j["queued_behind"] = dmeta.get("queued_behind_thread")
                j["model"] = j["model"] or dmeta.get("model")
                j["provider"] = j["provider"] or dmeta.get("provider")
                j["received_at"] = j["received_at"] or dmeta.get("created_at")
            if pjson:
                j["pipeline_json"] = pjson

    # 3. NAS inbox folders (only when mounted)
    if _is_nas_mounted():
        try:
            for child in sorted(settings.nas_inbox_dir.iterdir()):
                if not child.is_dir() or child.name.startswith((".", "_")):
                    continue
                pjson = _read_json_safe(child / "pipeline.json")
                has_notes = (child / "notes.txt").is_file()
                if not pjson and not has_notes:
                    continue
                slug = (pjson or {}).get("slug") or _slugify(child.name)
                if not SAFE_ID_RE.match(slug):
                    slug = _slugify(slug)
                j = ensure_job(slug)
                j["sources"].add("nas_inbox")
                j["nas_dir"] = child
                if pjson:
                    j["pipeline_json"] = pjson
                if not j["part_name"]:
                    j["part_name"] = child.name.replace("_", " ")
        except OSError:
            pass

    # 4. Workspace top-level part folders (<workspace>/<slug>/inbox.json or spec.json)
    if ws.is_dir():
        skip_dirs = {"runs", "tools", "bin", "docs", "work", "work_v5", "work_v6", "work_v7", "__pycache__"}
        for child in sorted(ws.iterdir()):
            if not child.is_dir() or child.name.startswith(".") or child.name in skip_dirs:
                continue
            inbox_j = _read_json_safe(child / "inbox.json")
            spec_j = _read_json_safe(child / "spec.json")
            if not inbox_j and not spec_j:
                continue
            slug = (inbox_j or {}).get("slug") or child.name
            if not SAFE_ID_RE.match(slug):
                continue
            j = ensure_job(slug)
            j["sources"].add("workspace")
            j["part_dir"] = child
            if inbox_j:
                j["inbox_json"] = inbox_j
            if spec_j and not j["part_name"]:
                j["part_name"] = spec_j.get("part_name")

    # 5. Workspace runs/<run_slug>/
    sub_run_alias_map: Dict[str, str] = {}
    if runs_root.is_dir():
        for rdir in sorted(runs_root.iterdir()):
            if not rdir.is_dir() or rdir.name.startswith("."):
                continue
            rslug = rdir.name
            if not SAFE_ID_RE.match(rslug):
                continue
            rmeta = _read_json_safe(rdir / "run_meta.json")
            has_ledger = (rdir / "ledger.jsonl").is_file()
            if not rmeta and not has_ledger:
                continue

            # Check if this run is a variant sub-run (e.g., enclosure_covers_left -> enclosure_covers)
            parent_slug: Optional[str] = None
            spec_path_str = (rmeta or {}).get("spec_path")
            if spec_path_str:
                try:
                    sp = Path(spec_path_str)
                    if sp.parent.name in raw_jobs and sp.parent.name != rslug:
                        parent_slug = sp.parent.name
                except OSError:
                    pass
            if parent_slug is None:
                for cand_slug in raw_jobs:
                    if rslug != cand_slug and rslug.startswith(cand_slug + "_"):
                        parent_slug = cand_slug
                        break

            if parent_slug is not None:
                raw_jobs[parent_slug]["sub_run_dirs"].append(rdir)
                sub_run_alias_map[rslug] = parent_slug
            else:
                j = ensure_job(rslug)
                j["sources"].add("workspace")
                j["run_dir"] = rdir
                if rmeta and not j["part_name"]:
                    j["part_name"] = rmeta.get("part_name")
                cand_part = ws / rslug
                if cand_part.is_dir() and j["part_dir"] is None:
                    j["part_dir"] = cand_part

    # Resolve run_dir & part_dir linkages and assemble final records
    public_list: List[Dict[str, Any]] = []
    internal_map: Dict[str, Dict[str, Any]] = {}

    for slug, j in raw_jobs.items():
        if j["part_dir"] is None and (ws / slug).is_dir():
            j["part_dir"] = ws / slug
        if j["run_dir"] is None and (runs_root / slug).is_dir():
            j["run_dir"] = runs_root / slug

        part_dir: Optional[Path] = j["part_dir"]
        run_dir: Optional[Path] = j["run_dir"]
        drop_dir: Optional[Path] = j["drop_dir"]
        nas_dir: Optional[Path] = j["nas_dir"]

        if j["inbox_json"] is None and part_dir:
            j["inbox_json"] = _read_json_safe(part_dir / "inbox.json")
        if j["pipeline_json"] is None and nas_dir:
            j["pipeline_json"] = _read_json_safe(nas_dir / "pipeline.json")
        if j["pipeline_json"] is None and drop_dir:
            j["pipeline_json"] = _read_json_safe(drop_dir / "pipeline.json")

        pjson = j["pipeline_json"] or {}
        ijson = j["inbox_json"] or {}
        dmeta = j["drop_meta"] or {}

        thread_id = pjson.get("thread_id") or ijson.get("thread_id") or j["thread_id"]
        thread_link = pjson.get("thread_link") or ijson.get("thread_link") or j["thread_link"]
        model = pjson.get("model") or ijson.get("model") or j["model"]
        provider = ijson.get("provider") or j["provider"]
        received_at = pjson.get("received_at") or ijson.get("received_at") or j["received_at"]
        updated_at = pjson.get("updated_at") or received_at
        error_msg = pjson.get("error") or dmeta.get("error")

        # Parse spec.json (check spec.json, spec_left.json, spec_right.json)
        spec_data = None
        open_q: List[str] = []
        if part_dir and part_dir.is_dir():
            spec_data = _read_json_safe(part_dir / "spec.json")
            if spec_data:
                open_q = extract_open_questions(spec_data)
            else:
                for sp in sorted(part_dir.glob("spec_*.json")):
                    sd = _read_json_safe(sp)
                    if sd:
                        spec_data = spec_data or sd
                        for q in extract_open_questions(sd):
                            if q not in open_q:
                                open_q.append(q)

        # Ledger fast summary across primary run_dir and sub_run_dirs
        all_run_dirs: List[Path] = []
        if run_dir and run_dir.is_dir():
            all_run_dirs.append(run_dir)
        all_run_dirs.extend(j["sub_run_dirs"])

        best_ledger = None
        for rdir in reversed(all_run_dirs):
            ls = _read_ledger_summary_fast(rdir)
            if ls and (best_ledger is None or (ls.get("iteration_count") or 0) > (best_ledger.get("iteration_count") or 0)):
                best_ledger = ls
        if best_ledger and best_ledger.get("updated_at"):
            updated_at = max(str(updated_at or ""), str(best_ledger["updated_at"])) or updated_at

        has_handoff = any((r / "handoff.md").is_file() for r in all_run_dirs)
        if not has_handoff and part_dir:
            has_handoff = any((part_dir / od / "handoff.md").is_file() for od in ("out", "out_left", "out_right"))

        review_passed = False
        if best_ledger and (best_ledger.get("latest_review") or {}).get("verdict") == "pass":
            review_passed = True
        elif isinstance(pjson.get("review"), dict):
            vals = list(pjson["review"].values())
            if vals and all(isinstance(v, dict) and v.get("verdict") == "pass" for v in vals):
                review_passed = True

        part_name = (
            j["part_name"]
            or (spec_data or {}).get("part_name")
            or (best_ledger or {}).get("part_name")
            or slug.replace("_", " ").title()
        )

        shopify_matches = _match_shopify_entries(
            slug=slug,
            part_name=part_name,
            part_dir=part_dir,
            run_dirs=all_run_dirs,
            staged_shop_folders=pjson.get("staged_shop_folders"),
            shopify_index=shopify_index,
        )
        has_shopify_sync = any(s.get("synced") for s in shopify_matches)

        raw_status = pjson.get("status") or ijson.get("status") or dmeta.get("status")
        status = _normalize_status(
            raw_status,
            has_thread=bool(thread_id),
            has_handoff=has_handoff,
            review_passed=review_passed,
            has_shopify_sync=has_shopify_sync,
            open_q_count=len(open_q) if raw_status not in ("handoff", "done") else 0,
            has_error=bool(error_msg),
        )
        # If pipeline already reached handoff, historical draft spec.json questions are resolved
        effective_open_q = [] if status == "handoff" else open_q

        is_workspace_only = j["sources"] == {"workspace"} and not thread_id and drop_dir is None and nas_dir is None
        stage_summary = _build_stage_summary(
            status=status,
            ledger=best_ledger,
            shopify=shopify_matches,
            open_q_count=len(effective_open_q),
            dry_run=bool(j["dry_run"]),
            kickoff_mode=j["kickoff_mode"],
            queued_behind=j["queued_behind"],
            is_workspace_only=is_workspace_only,
        )

        preview_rel = _find_preview_relpath(part_dir, all_run_dirs, drop_dir)
        preview_url = _encode_artifact_url(slug, preview_rel) if preview_rel else None

        test_prints = _load_test_prints_for_dirs([drop_dir, run_dir, *j["sub_run_dirs"], part_dir])
        print_verified = bool(test_prints and test_prints[-1].get("outcome") == "pass")

        primary_shopify = shopify_matches[0] if shopify_matches else None
        record = {
            "slug": slug,
            "part_name": part_name,
            "status": status,
            "model": model,
            "provider": provider,
            "thread_id": thread_id,
            "thread_link": thread_link,
            "sources": sorted(j["sources"]),
            "source_session_id": j["source_session_id"],
            "kickoff_mode": j["kickoff_mode"],
            "dry_run": bool(j["dry_run"]),
            "queued_behind_thread": j["queued_behind"],
            "received_at": received_at,
            "updated_at": updated_at,
            "stage_summary": stage_summary,
            "open_questions_count": len(effective_open_q),
            "shopify": shopify_matches,
            "shopify_sync": primary_shopify,
            "preview_url": preview_url,
            "sub_runs": [r.name for r in j["sub_run_dirs"]],
            "test_prints": test_prints,
            "print_verified": print_verified,
            "error": error_msg,
        }
        public_list.append(record)
        internal_map[slug] = {
            "record": record,
            "part_dir": part_dir,
            "run_dir": run_dir,
            "sub_run_dirs": j["sub_run_dirs"],
            "drop_dir": drop_dir,
            "nas_dir": nas_dir,
            "pipeline_json": pjson or None,
            "inbox_json": ijson or None,
            "drop_meta": dmeta or None,
            "spec_data": spec_data,
            "open_questions": effective_open_q,
            "all_run_dirs": all_run_dirs,
        }

    # Also allow direct lookup of sub-run slugs in detail/artifact routes
    for sub_slug, parent_slug in sub_run_alias_map.items():
        if sub_slug not in internal_map and parent_slug in internal_map:
            internal_map[sub_slug] = internal_map[parent_slug]

    # Sort active/recent jobs first, then handoff/Shopify-live jobs, then archived workspace runs
    def _sort_rank(item: Dict[str, Any]) -> int:
        st = item["status"]
        if st == "need_help":
            return 0
        if st == "started":
            return 1
        if st == "claimed":
            return 2
        if st == "queued" and item.get("sources") != ["workspace"]:
            return 3
        if st == "handoff":
            return 4
        if st == "failed":
            return 5
        return 6

    public_list.sort(key=lambda item: str(item.get("updated_at") or item.get("received_at") or ""), reverse=True)
    public_list.sort(key=_sort_rank)

    return public_list, internal_map


# ---------------------------------------------------------------------------
# Deliverables enumeration & strict artifact path resolution
# ---------------------------------------------------------------------------

def _classify_artifact(path: Path) -> str:
    ext = path.suffix.lower()
    if ext in (".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg"):
        return "image"
    if ext in (".stl", ".obj", ".ply", ".glb", ".usdz"):
        return "model_3d"
    if ext == ".3mf":
        return "print_plate" if "plate" in path.name.lower() else "model_3d"
    if ext in (".step", ".stp", ".sc"):
        return "cad"
    if ext in (".md", ".txt", ".pdf"):
        return "document"
    return "data"


def _collect_deliverables(slug: str, job_ctx: Dict[str, Any]) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    seen: set[str] = set()

    def _add(file_path: Path, relpath: str, root: Path) -> None:
        if relpath in seen or not file_path.is_file():
            return
        if file_path.name.startswith(".") or file_path.suffix.lower() not in ALLOWED_ARTIFACT_EXTENSIONS:
            return
        if file_path.name.endswith((".stale", ".bak")):
            return
        try:
            file_path.resolve().relative_to(root.resolve())
        except (ValueError, OSError):
            return
        seen.add(relpath)
        try:
            size = file_path.stat().st_size
        except OSError:
            size = 0
        cat = _classify_artifact(file_path)
        item: Dict[str, Any] = {
            "name": file_path.name,
            "relpath": relpath,
            "category": cat,
            "ext": file_path.suffix.lower(),
            "size_bytes": size,
            "url": _encode_artifact_url(slug, relpath),
        }
        if cat == "image":
            item["has_camera_sidecar"] = Path(f"{file_path}.camera.json").is_file()
            item["is_review_sheet"] = file_path.name.endswith("_review.png")
        items.append(item)

    part_dir: Optional[Path] = job_ctx.get("part_dir")
    run_dir: Optional[Path] = job_ctx.get("run_dir")
    sub_run_dirs: List[Path] = job_ctx.get("sub_run_dirs") or []
    drop_dir: Optional[Path] = job_ctx.get("drop_dir")

    if part_dir and part_dir.is_dir():
        for out_name in ("out", "out_left", "out_right"):
            od = part_dir / out_name
            if od.is_dir():
                for f in sorted(od.iterdir()):
                    _add(f, f"part/{out_name}/{f.name}", part_dir)
        work_dir = part_dir / "work"
        if work_dir.is_dir():
            work_sheet = work_dir / "photos_sheet.png"
            if work_sheet.is_file():
                _add(work_sheet, "part/work/photos_sheet.png", part_dir)
            for mf in sorted(work_dir.glob("ui_markup_*.png")):
                _add(mf, f"part/work/{mf.name}", part_dir)
        for top_f in ("spec.json", "inbox.json"):
            fp = part_dir / top_f
            if fp.is_file():
                _add(fp, f"part/{top_f}", part_dir)

    if run_dir and run_dir.is_dir():
        for f in sorted(run_dir.iterdir()):
            if f.is_file() and (
                f.name in ("handoff.md", "review.md", "review.json", "gcode_audit.json", "test_prints.json")
                or f.name.endswith(("_review.png", "_defects.png", ".3mf"))
            ):
                _add(f, f"run/{f.name}", run_dir)
        rwork = run_dir / "work"
        if rwork.is_dir():
            for mf in sorted(rwork.glob("ui_markup_*.png")):
                _add(mf, f"run/work/{mf.name}", run_dir)

    for sdir in sub_run_dirs:
        if sdir.is_dir():
            for f in sorted(sdir.iterdir()):
                if f.is_file() and (
                    f.name in ("handoff.md", "review.md", "review.json", "gcode_audit.json", "test_prints.json")
                    or f.name.endswith(("_review.png", "_defects.png", ".3mf"))
                ):
                    _add(f, f"subrun/{sdir.name}/{f.name}", sdir)

    if drop_dir and drop_dir.is_dir():
        for top_f in ("notes.txt", "pipeline.json", "drop_meta.json", "test_prints.json"):
            fp = drop_dir / top_f
            if fp.is_file():
                _add(fp, f"drop/{top_f}", drop_dir)
        for sub in ("scans", "photos", "work"):
            sd = drop_dir / sub
            if sd.is_dir():
                for f in sorted(sd.iterdir()):
                    _add(f, f"drop/{sub}/{f.name}", drop_dir)

    return items


def _resolve_safe_artifact(job_ctx: Dict[str, Any], relpath: str) -> Path:
    """Strictly resolve an artifact path inside a job's allowed roots, rejecting any traversal."""
    if not relpath or "\x00" in relpath:
        raise HTTPException(status_code=400, detail="Invalid artifact path")

    decoded = relpath
    for _ in range(3):
        nxt = unquote(decoded)
        if nxt == decoded:
            break
        decoded = nxt
    if (
        "\\" in relpath
        or "\\" in decoded
        or relpath.startswith("/")
        or decoded.startswith("/")
        or "\x00" in decoded
    ):
        raise HTTPException(status_code=400, detail="Path traversal rejected")

    parts = [p for p in decoded.split("/") if p != ""]
    if not parts or any(p in (".", "..") or p.startswith(".") for p in parts):
        raise HTTPException(status_code=400, detail="Path traversal rejected")

    part_dir: Optional[Path] = job_ctx.get("part_dir")
    run_dir: Optional[Path] = job_ctx.get("run_dir")
    drop_dir: Optional[Path] = job_ctx.get("drop_dir")
    sub_run_map: Dict[str, Path] = {r.name: r for r in (job_ctx.get("sub_run_dirs") or [])}

    search_pairs: List[Tuple[Path, List[str]]] = []
    head = parts[0]
    if head == "part" and part_dir:
        search_pairs.append((part_dir, parts[1:]))
    elif head == "run" and run_dir:
        search_pairs.append((run_dir, parts[1:]))
    elif head == "drop" and drop_dir:
        search_pairs.append((drop_dir, parts[1:]))
    elif head == "subrun" and len(parts) >= 3 and parts[1] in sub_run_map:
        search_pairs.append((sub_run_map[parts[1]], parts[2:]))
    else:
        for root in (part_dir, run_dir, drop_dir):
            if root is not None:
                search_pairs.append((root, parts))

    for root, subparts in search_pairs:
        if not subparts or not root.is_dir():
            continue
        root_resolved = root.resolve()
        candidate = (root_resolved.joinpath(*subparts)).resolve()
        try:
            candidate.relative_to(root_resolved)
        except ValueError as exc:
            raise HTTPException(status_code=403, detail="Path outside job workspace rejected") from exc
        if candidate.is_file():
            if candidate.suffix.lower() not in ALLOWED_ARTIFACT_EXTENSIONS:
                raise HTTPException(status_code=403, detail="Artifact file type not allowed")
            return candidate

    raise HTTPException(status_code=404, detail="Artifact not found")


def _guess_media_type(path: Path) -> str:
    ext = path.suffix.lower()
    overrides = {
        ".stl": "model/stl",
        ".3mf": "model/3mf",
        ".obj": "text/plain; charset=utf-8",
        ".mtl": "text/plain; charset=utf-8",
        ".glb": "model/gltf-binary",
        ".usdz": "model/vnd.usdz+zip",
        ".step": "application/step",
        ".stp": "application/step",
        ".md": "text/markdown; charset=utf-8",
        ".json": "application/json",
        ".txt": "text/plain; charset=utf-8",
    }
    if ext in overrides:
        return overrides[ext]
    mt, _ = mimetypes.guess_type(str(path))
    return mt or "application/octet-stream"


# ---------------------------------------------------------------------------
# API Endpoints
# ---------------------------------------------------------------------------

@router.get("/config")
async def get_pipeline_config() -> Dict[str, Any]:
    """Host availability, supported models/materials, and concurrency status."""
    ws_exists = settings.workspace_dir.is_dir()
    t3_exists = settings.t3_bin.is_file()
    meshkit_exists = settings.meshkit_bin.is_file()
    nas_mounted = await asyncio.to_thread(_is_nas_mounted)
    shopify_exists = settings.shopify_dir.is_dir()
    concurrency = await _check_concurrency_status(use_cache=True)

    availability = {
        "workspace_exists": ws_exists,
        "t3_cli_exists": t3_exists,
        "meshkit_exists": meshkit_exists,
        "nas_inbox_mounted": nas_mounted,
        "shopify_dir_exists": shopify_exists,
    }
    return {
        **availability,
        "availability": availability,
        "paths": {
            "workspace": str(settings.workspace_dir),
            "nas_inbox": str(settings.nas_inbox_dir),
            "local_drops": str(settings.local_drops_dir),
            "shopify_products": str(settings.shopify_dir),
            "t3_cli": str(settings.t3_bin),
            "meshkit": str(settings.meshkit_bin),
        },
        "workflow_thread_id": settings.workflow_thread_id,
        "models": MODEL_CATALOG,
        "supported_models": list(SUPPORTED_MODELS),
        "default_model": "opus",
        "materials": DEFAULT_MATERIALS,
        "default_material": "PETG",
        "kickoff_modes": list(VALID_KICKOFF_MODES),
        "markup_colors": MARKUP_COLORS,
        "concurrency": concurrency,
    }


@router.get("/session-preview/{session_id}")
async def preview_session_bundle(session_id: str) -> Dict[str, Any]:
    """Preview which calibrated mesh, sharpest photos (up to 8), and mm bbox will be bundled for a OrbitScan session."""
    sid = _validate_session_id(session_id)
    bundle = await asyncio.to_thread(select_session_bundle, settings.scans_dir / sid, 8)
    return {
        "session_id": bundle["session_id"],
        "session_name": bundle["session_name"],
        "primary_mesh": bundle["primary_mesh"].name if bundle["primary_mesh"] else None,
        "mesh_files": [p.name for p in bundle["mesh_paths"]],
        "photo_count": len(bundle["photo_paths"]),
        "photos": bundle["photo_records"],
        "dimensions_mm": bundle["dimensions_mm"],
        "calibrated": bundle["calibrated"],
        "rms_error_mm": bundle["rms_error_mm"],
        "auto_measurement_mm": bundle["auto_measurement_mm"],
        "ready": bool(bundle["mesh_paths"] or bundle["photo_paths"]),
    }


@router.get("/jobs")
async def list_pipeline_jobs() -> Dict[str, Any]:
    """List all merged pipeline jobs across state.json, local drops, NAS inbox, and workspace runs."""
    jobs, _ = await asyncio.to_thread(_discover_jobs_internal)
    concurrency = await _check_concurrency_status(use_cache=True)
    return {
        "count": len(jobs),
        "concurrency": concurrency,
        "jobs": jobs,
    }


async def _parse_start_request(request: Request) -> Tuple[Dict[str, Any], List[UploadFile], List[UploadFile]]:
    """Accept either application/json or multipart/form-data seamlessly."""
    ctype = (request.headers.get("content-type") or "").lower()
    if "application/json" in ctype:
        try:
            body = await request.json()
        except ValueError as exc:
            raise HTTPException(status_code=400, detail="Invalid JSON request body") from exc
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="JSON body must be an object")
        return body, [], []

    form = await request.form()
    fields: Dict[str, Any] = {}
    scan_uploads: List[UploadFile] = []
    photo_uploads: List[UploadFile] = []

    for key, value in form.multi_items():
        if isinstance(value, UploadFile) or hasattr(value, "read"):
            upload: UploadFile = value  # type: ignore[assignment]
            if not upload.filename:
                continue
            ext = Path(upload.filename).suffix.lower()
            klow = key.lower()
            if klow in ("scan_files", "scans", "mesh_files", "meshes", "scan"):
                scan_uploads.append(upload)
            elif klow in ("photo_files", "photos", "reference_photos", "images", "photo"):
                photo_uploads.append(upload)
            else:
                if ext in SCAN_EXTENSIONS:
                    scan_uploads.append(upload)
                elif ext in PHOTO_EXTENSIONS:
                    photo_uploads.append(upload)
                else:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Unsupported uploaded file type '{ext or upload.filename}'",
                    )
        else:
            if key in ("payload", "metadata") and isinstance(value, str) and value.strip().startswith("{"):
                try:
                    nested = json.loads(value)
                    if isinstance(nested, dict):
                        fields.update(nested)
                        continue
                except ValueError:
                    pass
            fields[key] = value

    return fields, scan_uploads, photo_uploads


def _unique_drop_dir(base_dir: Path, desired_name: str) -> Path:
    base_dir.mkdir(parents=True, exist_ok=True)
    cand = base_dir / desired_name
    idx = 2
    while cand.exists():
        cand = base_dir / f"{desired_name}_{idx}"
        idx += 1
    return cand


@router.post("/start")
async def start_pipeline_job(request: Request) -> Dict[str, Any]:
    """Stage scan/photo files (from a OrbitScan session or direct upload), write atomic notes.txt, and launch/drop/dry-run."""
    fields, scan_uploads, photo_uploads = await _parse_start_request(request)
    return await start_pipeline_from_fields(fields, scan_uploads, photo_uploads)


async def start_pipeline_from_fields(
    fields: Dict[str, Any],
    scan_uploads: Sequence[UploadFile] = (),
    photo_uploads: Sequence[UploadFile] = (),
) -> Dict[str, Any]:
    """Programmatic entry point shared by POST /api/pipeline/start and Zero-Touch Scan Autopilot."""

    kickoff_mode = str(fields.get("kickoff_mode") or "instant").strip().lower()
    if kickoff_mode not in VALID_KICKOFF_MODES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid kickoff_mode '{kickoff_mode}'. Must be one of: {', '.join(VALID_KICKOFF_MODES)}",
        )

    source_session_id = str(fields.get("source_session_id") or "").strip() or None
    session_bundle: Optional[Dict[str, Any]] = None
    if source_session_id:
        sid = _validate_session_id(source_session_id)
        session_bundle = await asyncio.to_thread(select_session_bundle, settings.scans_dir / sid, 8)

    # Validate extensions of direct uploads
    for u in scan_uploads:
        ext = Path(u.filename or "").suffix.lower()
        if ext not in SCAN_EXTENSIONS:
            raise HTTPException(status_code=400, detail=f"Unsupported scan file extension '{ext}' for {u.filename}")
    for u in photo_uploads:
        ext = Path(u.filename or "").suffix.lower()
        if ext not in PHOTO_EXTENSIONS:
            raise HTTPException(status_code=400, detail=f"Unsupported photo file extension '{ext}' for {u.filename}")

    total_inputs = (
        len(scan_uploads)
        + len(photo_uploads)
        + (len(session_bundle["mesh_paths"]) + len(session_bundle["photo_paths"]) if session_bundle else 0)
    )
    if total_inputs == 0:
        raise HTTPException(
            status_code=400,
            detail="Provide either a source_session_id (with reconstructed mesh or photos) or at least one scan/photo file.",
        )

    # Derive part name
    part_name = str(
        fields.get("part")
        or fields.get("part_name")
        or fields.get("name")
        or (session_bundle["session_name"] if session_bundle else "")
        or (Path(scan_uploads[0].filename).stem if scan_uploads and scan_uploads[0].filename else "")
        or (Path(photo_uploads[0].filename).stem if photo_uploads and photo_uploads[0].filename else "")
        or "OrbitScan Part"
    ).strip()

    fields_for_notes = dict(fields)
    fields_for_notes["part"] = part_name
    auto_measurement = session_bundle["auto_measurement_mm"] if session_bundle else None
    notes_content = build_notes_text(fields_for_notes, auto_measurement=auto_measurement)

    short_model, provider, full_model, model_note = _normalize_model(
        str(fields.get("model") or fields.get("ai_model") or "opus")
    )

    # Decide destination drop folder
    nas_mounted = await asyncio.to_thread(_is_nas_mounted)
    used_nas_drop = False
    if kickoff_mode == "nas_drop" and nas_mounted:
        drop_dir = _unique_drop_dir(settings.nas_inbox_dir, _safe_folder_name(part_name))
        used_nas_drop = True
    else:
        drop_dir = _unique_drop_dir(settings.local_drops_dir, _slugify(part_name))

    scans_out = drop_dir / "scans"
    photos_out = drop_dir / "photos"
    scans_out.mkdir(parents=True, exist_ok=True)
    photos_out.mkdir(parents=True, exist_ok=True)

    staged_files: List[str] = []

    # Copy session meshes and photos
    if session_bundle:
        for mp in session_bundle["mesh_paths"]:
            dst = scans_out / mp.name
            await asyncio.to_thread(shutil.copy2, mp, dst)
            staged_files.append(f"scans/{dst.name}")
        for pp in session_bundle["photo_paths"]:
            dst = photos_out / pp.name
            await asyncio.to_thread(shutil.copy2, pp, dst)
            staged_files.append(f"photos/{dst.name}")

    # Save direct uploaded scans & photos (enforcing upload byte limits + path containment)
    for idx, up in enumerate(scan_uploads):
        fname = _safe_upload_filename(up.filename, f"scan_{idx + 1}.stl")
        dst = ensure_within_dir(scans_out, scans_out / fname)
        if dst.exists():
            dst = ensure_within_dir(scans_out, scans_out / f"{dst.stem}_{idx + 1}{dst.suffix}")
        raw = await read_upload_limited(up)
        await asyncio.to_thread(dst.write_bytes, raw)
        del raw
        staged_files.append(f"scans/{dst.name}")

    for idx, up in enumerate(photo_uploads):
        fname = _safe_upload_filename(up.filename, f"photo_{idx + 1}.jpg")
        dst = ensure_within_dir(photos_out, photos_out / fname)
        if dst.exists():
            dst = ensure_within_dir(photos_out, photos_out / f"{dst.stem}_{idx + 1}{dst.suffix}")
        raw = await read_upload_limited(up)
        await asyncio.to_thread(dst.write_bytes, raw)
        del raw
        staged_files.append(f"photos/{dst.name}")

    # Write notes.txt atomically LAST so NAS watcher never sees partial uploads
    notes_path = await asyncio.to_thread(write_notes_atomic, drop_dir, notes_content)
    staged_files.append(notes_path.name)

    created_at = _now_iso()
    slug = _slugify(drop_dir.name)
    status = "queued"
    thread_id: Optional[str] = None
    thread_link: Optional[str] = None
    busy_tid: Optional[str] = None
    part_folder: Optional[str] = None
    message = ""
    error_msg: Optional[str] = None

    if kickoff_mode == "dry_run":
        status = "queued"
        message = f"Dry run staged at {drop_dir.name} ({len(staged_files)} files). No live T3 thread started."
    elif kickoff_mode == "nas_drop":
        status = "queued"
        if used_nas_drop:
            message = f"Dropped atomically into NAS inbox ({drop_dir.name}). The watcher will launch it automatically."
        else:
            message = f"NAS inbox is not mounted; staged locally at {drop_dir.name}."
    elif kickoff_mode == "instant":
        async with _pipeline_lock:
            iw = _load_inbox_watch()
            if iw is None:
                status = "queued"
                message = "Pipeline workspace inbox_watch.py unavailable; staged locally."
            else:
                state = await asyncio.to_thread(iw.load_state)
                busy_tid = await asyncio.to_thread(iw.busy_thread, state)
                if busy_tid:
                    status = "queued"
                    message = f"Another build ({busy_tid}) is currently running on this Mac; job staged and queued cleanly."
                    await asyncio.to_thread(iw.save_state, state)
                else:
                    await asyncio.to_thread(iw.start, drop_dir, state, False)
                    await asyncio.to_thread(iw.save_state, state)
                    pjson = _read_json_safe(drop_dir / "pipeline.json") or {}
                    status = pjson.get("status") or "started"
                    if status not in CANONICAL_STATUSES:
                        status = "started"
                    slug = pjson.get("slug") or slug
                    thread_id = pjson.get("thread_id")
                    thread_link = pjson.get("thread_link")
                    part_folder = pjson.get("part_folder")
                    error_msg = pjson.get("error")
                    if status == "failed":
                        message = f"Failed to launch pipeline thread: {error_msg or 'see pipeline.json'}"
                    else:
                        message = f"Started pipeline thread ({full_model}) for {part_name}."

    drop_meta = {
        "slug": slug,
        "part_name": part_name,
        "status": status,
        "kickoff_mode": kickoff_mode,
        "dry_run": kickoff_mode == "dry_run",
        "used_nas_drop": used_nas_drop,
        "nas_mounted": nas_mounted,
        "drop_dir": str(drop_dir),
        "part_folder": part_folder,
        "source_session_id": source_session_id,
        "auto_measurement_mm": auto_measurement,
        "model": full_model,
        "model_short": short_model,
        "provider": provider,
        "model_note": model_note,
        "thread_id": thread_id,
        "thread_link": thread_link,
        "queued_behind_thread": busy_tid,
        "staged_files": staged_files,
        "created_at": created_at,
        "error": error_msg,
    }
    # Only write drop_meta.json inside local drops (keep NAS drop folder clean for inbox_watch)
    if not used_nas_drop:
        await asyncio.to_thread(_write_json_atomic, drop_dir / "drop_meta.json", drop_meta)
        if status == "queued" and kickoff_mode != "dry_run":
            await asyncio.to_thread(_register_queued_slug, slug)

    _cache.invalidate("concurrency:")

    return {
        "ok": status != "failed",
        "slug": slug,
        "part_name": part_name,
        "status": status,
        "kickoff_mode": kickoff_mode,
        "dry_run": kickoff_mode == "dry_run",
        "used_nas_drop": used_nas_drop,
        "nas_mounted": nas_mounted,
        "drop_dir": str(drop_dir),
        "part_folder": part_folder,
        "source_session_id": source_session_id,
        "auto_measurement_mm": auto_measurement,
        "model": full_model,
        "model_short": short_model,
        "provider": provider,
        "model_note": model_note,
        "thread_id": thread_id,
        "thread_link": thread_link,
        "queued_behind_thread": busy_tid,
        "staged_files": staged_files,
        "notes_txt": notes_content,
        "message": message,
        "error": error_msg,
    }


@router.get("/jobs/{slug}")
async def get_pipeline_job_detail(
    slug: str,
    refresh: bool = Query(False),
    messages: int = Query(10, ge=1, le=50),
) -> Dict[str, Any]:
    """Rich detail view for one job: metadata, spec/open questions, live T3 messages, meshkit checks, handoff, Shopify, deliverables."""
    safe_slug = _validate_slug(slug)
    _, internal_map = await asyncio.to_thread(_discover_jobs_internal)
    job_ctx = internal_map.get(safe_slug)
    if job_ctx is None:
        raise HTTPException(status_code=404, detail=f"Pipeline job '{safe_slug}' not found")

    record = dict(job_ctx["record"])
    part_dir: Optional[Path] = job_ctx.get("part_dir")
    run_dir: Optional[Path] = job_ctx.get("run_dir")
    drop_dir: Optional[Path] = job_ctx.get("drop_dir")
    all_run_dirs: List[Path] = job_ctx.get("all_run_dirs") or []

    # Run live T3 thread show + meshkit ledger_status + verify_bundle concurrently with short timeouts!
    thread_id = record.get("thread_id")
    t3_coro = _fetch_t3_thread(thread_id, messages=messages, refresh=refresh) if thread_id else asyncio.sleep(0, result=None)

    primary_run_for_ledger = run_dir
    if all_run_dirs:
        best_score = (-1, "")
        for rdir in all_run_dirs:
            ls = _read_ledger_summary_fast(rdir) or {}
            score = (int(ls.get("iteration_count") or 0), str(ls.get("updated_at") or ""))
            if score > best_score:
                best_score = score
                primary_run_for_ledger = rdir

    ledger_coro = (
        _fetch_meshkit_ledger_status(primary_run_for_ledger, refresh=refresh)
        if primary_run_for_ledger
        else asyncio.sleep(0, result=None)
    )

    verify_targets: List[Tuple[str, Path, Path]] = []
    if part_dir and part_dir.is_dir():
        if (part_dir / "out").is_dir():
            verify_targets.append(("default", part_dir / "out", run_dir or (settings.workspace_dir / "runs" / safe_slug)))
        for side in ("left", "right"):
            od = part_dir / f"out_{side}"
            if od.is_dir():
                rd = settings.workspace_dir / "runs" / f"{record['slug']}_{side}"
                verify_targets.append((side, od, rd if rd.is_dir() else (run_dir or rd)))

    verify_coros = [_fetch_meshkit_verify_bundle(od, rd, refresh=refresh) for _, od, rd in verify_targets]

    gathered = await asyncio.gather(t3_coro, ledger_coro, *verify_coros)
    t3_info = gathered[0]
    ledger_status = gathered[1]
    verify_results = gathered[2:]

    bundle_verification = None
    variant_verifications: Dict[str, Any] = {}
    for (vname, _, _), vres in zip(verify_targets, verify_results, strict=True):
        if vres is not None:
            variant_verifications[vname] = vres
            if bundle_verification is None or (vname != "default" and vres.get("ok")):
                bundle_verification = vres

    # Read handoff.md, cost.json, product info.txt, notes.txt
    handoff_md = None
    for cand in (
        [r / "handoff.md" for r in reversed(all_run_dirs)]
        + ([part_dir / od / "handoff.md" for od in ("out", "out_left", "out_right")] if part_dir else [])
    ):
        txt = _read_text_safe(cand)
        if txt:
            handoff_md = txt
            break

    cost_json = None
    product_info_txt = None
    if part_dir and part_dir.is_dir():
        for od_name in ("out", "out_left", "out_right"):
            od = part_dir / od_name
            if not od.is_dir():
                continue
            if cost_json is None:
                for p in sorted(od.glob("*cost.json")):
                    cost_json = _read_json_safe(p)
                    if cost_json:
                        break
            if product_info_txt is None:
                for p in sorted(od.glob("*product info.txt")):
                    product_info_txt = _read_text_safe(p)
                    if product_info_txt:
                        break

    notes_txt = None
    for np in (
        ([part_dir / "source" / "notes.txt"] if part_dir else [])
        + ([drop_dir / "notes.txt"] if drop_dir else [])
        + ([job_ctx["nas_dir"] / "notes.txt"] if job_ctx.get("nas_dir") else [])
    ):
        txt = _read_text_safe(np)
        if txt:
            notes_txt = txt
            break

    deliverables = await asyncio.to_thread(_collect_deliverables, record["slug"], job_ctx)

    return {
        **record,
        "pipeline_json": job_ctx.get("pipeline_json"),
        "inbox_json": job_ctx.get("inbox_json"),
        "drop_meta": job_ctx.get("drop_meta"),
        "spec": job_ctx.get("spec_data"),
        "open_questions": job_ctx.get("open_questions") or [],
        "thread": t3_info,
        "ledger_status": ledger_status,
        "bundle_verification": bundle_verification,
        "variant_verifications": variant_verifications,
        "handoff_md": handoff_md,
        "cost": cost_json,
        "product_info": product_info_txt,
        "notes_txt": notes_txt,
        "deliverables": deliverables,
    }


@router.post("/jobs/{slug}/reply")
async def reply_to_pipeline_job(slug: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Send user's answers directly to the job's waiting T3 thread via `t3 thread send`."""
    safe_slug = _validate_slug(slug)
    msg = str(payload.get("message") or payload.get("text") or payload.get("reply") or "").strip()
    if not msg:
        raise HTTPException(status_code=400, detail="Reply message cannot be empty")
    if len(msg) > 16_000:
        raise HTTPException(status_code=400, detail="Reply message exceeds 16,000 character limit")

    _, internal_map = await asyncio.to_thread(_discover_jobs_internal)
    job_ctx = internal_map.get(safe_slug)
    if job_ctx is None:
        raise HTTPException(status_code=404, detail=f"Pipeline job '{safe_slug}' not found")

    thread_id = job_ctx["record"].get("thread_id")
    if not thread_id:
        raise HTTPException(
            status_code=400,
            detail=f"Job '{safe_slug}' does not have an active T3 thread yet (status: {job_ctx['record'].get('status')}).",
        )

    if not settings.t3_bin.is_file():
        raise HTTPException(status_code=503, detail=f"t3 CLI binary not found at {settings.t3_bin}")

    rc, stdout, stderr = await _run_subprocess_async(
        [str(settings.t3_bin), "thread", "send", str(thread_id), "-", "--json"],
        timeout_s=30.0,
        input_text=msg,
    )
    if rc != 0:
        raise HTTPException(
            status_code=502,
            detail=f"t3 thread send failed (exit {rc}): {(stderr or stdout).strip()[-400:]}",
        )

    try:
        t3_resp: Any = json.loads(stdout) if stdout.strip() else {"ok": True}
    except ValueError:
        t3_resp = {"raw": stdout.strip()}

    _cache.invalidate(f"t3_show:{thread_id}:")
    _cache.invalidate("concurrency:")

    return {
        "ok": True,
        "slug": safe_slug,
        "thread_id": thread_id,
        "message_sent": msg,
        "sent_at": _now_iso(),
        "t3_response": t3_resp,
    }


@router.get("/jobs/{slug}/artifact/{relpath:path}")
async def serve_pipeline_artifact(slug: str, relpath: str) -> FileResponse:
    """Securely serve visual previews, 3D models, CAD files, and handoff reports for a job."""
    safe_slug = _validate_slug(slug)
    _, internal_map = await asyncio.to_thread(_discover_jobs_internal)
    job_ctx = internal_map.get(safe_slug)
    if job_ctx is None:
        raise HTTPException(status_code=404, detail=f"Pipeline job '{safe_slug}' not found")

    resolved = _resolve_safe_artifact(job_ctx, relpath)
    return FileResponse(
        resolved,
        media_type=_guess_media_type(resolved),
        filename=resolved.name,
    )


# ---------------------------------------------------------------------------
# Phase 2: Test-Print Persistence, Automatic Batch Queue Drainer & Visual Markup
# ---------------------------------------------------------------------------

def _load_test_prints_for_dirs(dirs: Sequence[Optional[Path]]) -> List[Dict[str, Any]]:
    """Read and merge persisted test_prints.json entries across a job's directories."""
    merged: List[Dict[str, Any]] = []
    seen_ids: set[str] = set()
    for d in dirs:
        if not d or not d.is_dir():
            continue
        data = _read_json_safe(d / "test_prints.json")
        if not data:
            continue
        entries = data.get("entries")
        if not isinstance(entries, list):
            continue
        for item in entries:
            if not isinstance(item, dict):
                continue
            eid = str(item.get("id") or f"{item.get('recorded_at')}:{item.get('outcome')}")
            if eid in seen_ids:
                continue
            seen_ids.add(eid)
            merged.append(item)
    merged.sort(key=lambda e: str(e.get("recorded_at") or ""))
    return merged


def _select_test_prints_dir(job_ctx: Dict[str, Any]) -> Path:
    drop_dir: Optional[Path] = job_ctx.get("drop_dir")
    run_dir: Optional[Path] = job_ctx.get("run_dir")
    part_dir: Optional[Path] = job_ctx.get("part_dir")
    if drop_dir and drop_dir.is_dir():
        return drop_dir
    if run_dir and run_dir.is_dir():
        return run_dir
    if part_dir and part_dir.is_dir():
        return part_dir
    fallback = settings.local_drops_dir / job_ctx["record"]["slug"]
    fallback.mkdir(parents=True, exist_ok=True)
    return fallback


def _load_queue_config() -> Dict[str, Any]:
    raw = _read_json_safe(settings.queue_config_path) or {}
    enabled = bool(raw.get("auto_drain_enabled", True))
    try:
        poll_s = int(raw.get("poll_interval_s", 30))
    except (TypeError, ValueError):
        poll_s = 30
    poll_s = max(5, min(600, poll_s))
    order = [str(s) for s in (raw.get("order") or []) if isinstance(s, str) and SAFE_ID_RE.match(s)]
    return {
        "auto_drain_enabled": enabled,
        "poll_interval_s": poll_s,
        "order": order,
        "last_checked_at": raw.get("last_checked_at"),
        "last_action": raw.get("last_action") or "idle",
    }


def _save_queue_config(cfg: Dict[str, Any]) -> None:
    _write_json_atomic(settings.queue_config_path, cfg)


def _register_queued_slug(slug: str) -> None:
    cfg = _load_queue_config()
    if slug not in cfg["order"]:
        cfg["order"].append(slug)
        _save_queue_config(cfg)


def _read_drop_meta(drop_dir: Path) -> Dict[str, Any]:
    return _read_json_safe(drop_dir / "drop_meta.json") or _read_json_safe(drop_dir / "_drop_meta.json") or {}


def _discover_queued_drops(order: Sequence[str]) -> List[Dict[str, Any]]:
    """Return all eligible non-dry-run queued local drops under scans/_pipeline_drops/ in queue order."""
    drops_root = settings.local_drops_dir
    if not drops_root.is_dir():
        return []

    found: Dict[str, Dict[str, Any]] = {}
    for child in sorted(drops_root.iterdir()):
        if not child.is_dir() or child.name.startswith("."):
            continue
        dmeta = _read_drop_meta(child)
        pjson = _read_json_safe(child / "pipeline.json") or {}
        if dmeta.get("dry_run") or dmeta.get("kickoff_mode") == "dry_run":
            continue
        if dmeta.get("used_nas_drop"):
            continue
        if pjson.get("thread_id") or dmeta.get("thread_id"):
            continue
        pstatus = str(pjson.get("status") or dmeta.get("status") or "queued").strip().lower()
        if pstatus not in ("queued", ""):
            continue
        if not (child / "notes.txt").is_file():
            continue

        slug = str(pjson.get("slug") or dmeta.get("slug") or _slugify(child.name))
        if not SAFE_ID_RE.match(slug):
            slug = _slugify(slug)
        try:
            fallback_ts = dt.datetime.fromtimestamp(child.stat().st_mtime).isoformat(timespec="seconds")
        except OSError:
            fallback_ts = _now_iso()
        queued_at = str(dmeta.get("created_at") or fallback_ts)
        found[slug] = {
            "slug": slug,
            "part_name": str(dmeta.get("part_name") or slug.replace("_", " ").title()),
            "queued_at": queued_at,
            "model": dmeta.get("model") or "claude-opus-5-5",
            "drop_dir": str(child),
        }

    # Sort by explicit order list first, then oldest queued_at (FIFO)
    ordered_slugs: List[str] = []
    for s in order:
        if s in found and s not in ordered_slugs:
            ordered_slugs.append(s)
    remaining = sorted(
        (s for s in found if s not in ordered_slugs),
        key=lambda s: (found[s]["queued_at"], s),
    )
    ordered_slugs.extend(remaining)

    result: List[Dict[str, Any]] = []
    for pos, s in enumerate(ordered_slugs, start=1):
        entry = dict(found[s])
        entry["position"] = pos
        result.append(entry)
    return result


async def _invoke_notify_cb(
    cb: Optional[Callable[..., Any]],
    *,
    event_type: str,
    slug: str,
    title: str,
    body: str,
    url: Optional[str] = None,
    dedupe_key: Optional[str] = None,
) -> None:
    if cb is None:
        return
    try:
        res = cb(
            event_type,
            slug,
            title,
            body,
            url=url,
            dedupe_key=dedupe_key,
        )
        if inspect.isawaitable(res):
            await res
    except Exception:
        pass


async def drain_queue_once(
    notify_cb: Optional[Callable[..., Any]] = None,
    *,
    force: bool = False,
    target_slug: Optional[str] = None,
) -> Dict[str, Any]:
    """Run one queue drain check. If idle and enabled (or forced), starts the next queued local drop."""
    effective_cb = notify_cb if notify_cb is not None else _drainer_notify_cb

    async with _pipeline_lock:
        cfg = await asyncio.to_thread(_load_queue_config)
        cfg["last_checked_at"] = _now_iso()

        if not force and not cfg["auto_drain_enabled"]:
            cfg["last_action"] = "paused"
            await asyncio.to_thread(_save_queue_config, cfg)
            return {
                "drained": False,
                "reason": "auto_drain_disabled",
                "started_slug": None,
                "thread_id": None,
                "last_checked_at": cfg["last_checked_at"],
            }

        queued = await asyncio.to_thread(_discover_queued_drops, cfg["order"])
        if not queued:
            cfg["order"] = []
            cfg["last_action"] = "queue_empty"
            await asyncio.to_thread(_save_queue_config, cfg)
            return {
                "drained": False,
                "reason": "queue_empty",
                "started_slug": None,
                "thread_id": None,
                "last_checked_at": cfg["last_checked_at"],
            }

        # Pick target_slug if explicitly promoted, else head of queue
        chosen = queued[0]
        if target_slug:
            match = next((q for q in queued if q["slug"] == target_slug), None)
            if match is None:
                return {
                    "drained": False,
                    "reason": "slug_not_queued",
                    "started_slug": None,
                    "thread_id": None,
                    "last_checked_at": cfg["last_checked_at"],
                }
            chosen = match

        iw = _load_inbox_watch()
        if iw is None:
            cfg["last_action"] = "inbox_watch_unavailable"
            await asyncio.to_thread(_save_queue_config, cfg)
            return {
                "drained": False,
                "reason": "inbox_watch_unavailable",
                "started_slug": None,
                "thread_id": None,
                "last_checked_at": cfg["last_checked_at"],
            }

        state = await asyncio.to_thread(iw.load_state)
        busy_tid = await asyncio.to_thread(iw.busy_thread, state)
        if busy_tid:
            cfg["last_action"] = f"busy:{busy_tid}"
            await asyncio.to_thread(_save_queue_config, cfg)
            return {
                "drained": False,
                "reason": "busy",
                "busy_thread_id": busy_tid,
                "started_slug": None,
                "thread_id": None,
                "last_checked_at": cfg["last_checked_at"],
            }

        drop_dir = Path(chosen["drop_dir"])
        # Remove any stale queued pipeline.json marker before inbox_watch.start claims it exclusively
        marker_path = drop_dir / "pipeline.json"
        if marker_path.is_file():
            existing_marker = _read_json_safe(marker_path) or {}
            if str(existing_marker.get("status") or "").lower() == "queued":
                marker_path.unlink(missing_ok=True)

        await asyncio.to_thread(iw.start, drop_dir, state, False)
        await asyncio.to_thread(iw.save_state, state)

        pjson = _read_json_safe(marker_path) or {}
        new_status = str(pjson.get("status") or "started")
        if new_status not in CANONICAL_STATUSES:
            new_status = "started"
        started_slug = str(pjson.get("slug") or chosen["slug"])
        thread_id = pjson.get("thread_id")
        thread_link = pjson.get("thread_link")
        part_folder = pjson.get("part_folder")
        err = pjson.get("error")

        dmeta = _read_drop_meta(drop_dir)
        dmeta.update({
            "slug": started_slug,
            "part_name": chosen["part_name"],
            "status": new_status,
            "thread_id": thread_id,
            "thread_link": thread_link,
            "part_folder": part_folder,
            "queued_behind_thread": None,
            "promoted_at": _now_iso(),
            "error": err,
        })
        await asyncio.to_thread(_write_json_atomic, drop_dir / "drop_meta.json", dmeta)

        cfg["order"] = [s for s in cfg["order"] if s not in (chosen["slug"], started_slug)]
        cfg["last_action"] = f"started:{started_slug}" if new_status != "failed" else f"failed:{started_slug}"
        await asyncio.to_thread(_save_queue_config, cfg)
        _cache.invalidate("concurrency:")

    if new_status != "failed":
        await _invoke_notify_cb(
            effective_cb,
            event_type="queue_started",
            slug=started_slug,
            title=f"Queue Started: {chosen['part_name']}",
            body=f"Auto-promoted '{chosen['part_name']}' ({started_slug}) into active build thread.",
            url=thread_link,
            dedupe_key=f"queue_started:{started_slug}:{thread_id or 'started'}",
        )

    return {
        "drained": new_status != "failed",
        "reason": "started" if new_status != "failed" else "start_failed",
        "started_slug": started_slug,
        "part_name": chosen["part_name"],
        "status": new_status,
        "thread_id": thread_id,
        "thread_link": thread_link,
        "error": err,
        "last_checked_at": cfg["last_checked_at"],
    }


async def _queue_drainer_loop() -> None:
    assert _drainer_stop_event is not None
    while not _drainer_stop_event.is_set():
        cfg = await asyncio.to_thread(_load_queue_config)
        poll_s = float(cfg.get("poll_interval_s", 30))
        try:
            await asyncio.wait_for(_drainer_stop_event.wait(), timeout=poll_s)
            break
        except asyncio.TimeoutError:
            pass
        try:
            await drain_queue_once(notify_cb=_drainer_notify_cb)
        except Exception:
            pass


def start_queue_drainer(notify_cb: Optional[Callable[..., Any]] = None) -> asyncio.Task:
    """Start background batch queue drainer task (idempotent; wire into FastAPI lifespan)."""
    global _drainer_task, _drainer_stop_event, _drainer_notify_cb
    if notify_cb is not None:
        _drainer_notify_cb = notify_cb
    if _drainer_task is not None and not _drainer_task.done():
        return _drainer_task
    _drainer_stop_event = asyncio.Event()
    _drainer_task = asyncio.create_task(_queue_drainer_loop(), name="pipeline_queue_drainer")
    return _drainer_task


async def stop_queue_drainer() -> None:
    """Stop background batch queue drainer cleanly on shutdown."""
    global _drainer_task, _drainer_stop_event
    if _drainer_stop_event is not None:
        _drainer_stop_event.set()
    task = _drainer_task
    _drainer_task = None
    if task is not None and not task.done():
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
    _drainer_stop_event = None


async def _build_queue_response() -> Dict[str, Any]:
    cfg = await asyncio.to_thread(_load_queue_config)
    queued_jobs = await asyncio.to_thread(_discover_queued_drops, cfg["order"])
    concurrency = await _check_concurrency_status(use_cache=True)
    return {
        "auto_drain_enabled": cfg["auto_drain_enabled"],
        "poll_interval_s": cfg["poll_interval_s"],
        "last_checked_at": cfg["last_checked_at"],
        "last_action": cfg["last_action"],
        "drainer_running": bool(_drainer_task is not None and not _drainer_task.done()),
        "concurrency": concurrency,
        "queued_count": len(queued_jobs),
        "queued_jobs": queued_jobs,
    }


@router.get("/queue")
async def get_pipeline_queue() -> Dict[str, Any]:
    """Return batch queue settings, live concurrency status, and ordered queued local drops."""
    return await _build_queue_response()


@router.post("/queue")
async def update_pipeline_queue(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Manage batch queue: toggle auto-drain, promote_next, promote <slug>, remove <slug>, or reorder."""
    action = str(payload.get("action") or "").strip().lower()
    if action not in ("toggle", "promote_next", "promote", "remove", "reorder"):
        raise HTTPException(
            status_code=400,
            detail="Invalid queue action. Expected one of: toggle, promote_next, promote, remove, reorder",
        )

    drain_result: Optional[Dict[str, Any]] = None

    if action == "toggle":
        if "enabled" not in payload:
            raise HTTPException(status_code=400, detail="'enabled' boolean is required for toggle action")
        cfg = await asyncio.to_thread(_load_queue_config)
        cfg["auto_drain_enabled"] = bool(payload["enabled"])
        if "poll_interval_s" in payload and payload["poll_interval_s"] is not None:
            try:
                cfg["poll_interval_s"] = max(5, min(600, int(payload["poll_interval_s"])))
            except (TypeError, ValueError) as exc:
                raise HTTPException(status_code=400, detail="poll_interval_s must be an integer") from exc
        cfg["last_action"] = "enabled" if cfg["auto_drain_enabled"] else "disabled"
        await asyncio.to_thread(_save_queue_config, cfg)

    elif action == "reorder":
        raw_order = payload.get("order")
        if not isinstance(raw_order, list):
            raise HTTPException(status_code=400, detail="'order' must be a list of slugs")
        cleaned = []
        for s in raw_order:
            sv = _validate_slug(str(s))
            if sv not in cleaned:
                cleaned.append(sv)
        cfg = await asyncio.to_thread(_load_queue_config)
        cfg["order"] = cleaned
        cfg["last_action"] = "reordered"
        await asyncio.to_thread(_save_queue_config, cfg)

    elif action == "promote_next":
        drain_result = await drain_queue_once(force=True)

    elif action == "promote":
        slug = _validate_slug(str(payload.get("slug") or ""))
        cfg = await asyncio.to_thread(_load_queue_config)
        queued = await asyncio.to_thread(_discover_queued_drops, cfg["order"])
        if not any(q["slug"] == slug for q in queued):
            raise HTTPException(status_code=404, detail=f"Queued drop '{slug}' not found in queue")
        cfg["order"] = [slug] + [s for s in cfg["order"] if s != slug]
        cfg["last_action"] = f"promoted:{slug}"
        await asyncio.to_thread(_save_queue_config, cfg)
        drain_result = await drain_queue_once(force=True, target_slug=slug)

    elif action == "remove":
        slug = _validate_slug(str(payload.get("slug") or ""))
        async with _pipeline_lock:
            cfg = await asyncio.to_thread(_load_queue_config)
            queued = await asyncio.to_thread(_discover_queued_drops, cfg["order"])
            match = next((q for q in queued if q["slug"] == slug), None)
            if match is None:
                raise HTTPException(status_code=404, detail=f"Queued drop '{slug}' not found in queue")
            drop_path = Path(match["drop_dir"]).resolve()
            drops_root = settings.local_drops_dir.resolve()
            try:
                drop_path.relative_to(drops_root)
            except ValueError as exc:
                raise HTTPException(status_code=403, detail="Refusing to remove path outside local drops directory") from exc
            if drop_path == drops_root:
                raise HTTPException(status_code=403, detail="Refusing to remove drops root directory")
            await asyncio.to_thread(shutil.rmtree, drop_path)
            cfg["order"] = [s for s in cfg["order"] if s != slug]
            cfg["last_action"] = f"removed:{slug}"
            await asyncio.to_thread(_save_queue_config, cfg)

    qstate = await _build_queue_response()
    return {
        "ok": True,
        "action": action,
        "drain_result": drain_result,
        **qstate,
    }


def _decode_base64_png(raw_b64: str) -> bytes:
    text = (raw_b64 or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="marked_png_base64 is required")
    if text.startswith("data:"):
        if ";base64," not in text:
            raise HTTPException(status_code=400, detail="Invalid data URL format for marked_png_base64")
        text = text.split(";base64,", 1)[1]
    text = re.sub(r"\s+", "", text)
    if len(text) > int(MAX_MARKUP_PNG_BYTES * 1.4):
        raise HTTPException(status_code=400, detail="Annotated PNG payload exceeds 25 MB limit")
    try:
        raw = base64.b64decode(text, validate=True)
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid base64 encoding in marked_png_base64") from exc
    if not raw or len(raw) > MAX_MARKUP_PNG_BYTES:
        raise HTTPException(status_code=400, detail="Decoded image is empty or exceeds size limit")

    # Verify image integrity via Pillow and normalize to clean PNG bytes
    try:
        with Image.open(io.BytesIO(raw)) as im:
            im.load()
            buf = io.BytesIO()
            im.convert("RGB").save(buf, format="PNG")
            return buf.getvalue()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="marked_png_base64 is not a valid PNG/image") from exc


def _extract_coordinates_3d(photo_markups_res: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    if not isinstance(photo_markups_res, dict):
        return []
    coords: List[Dict[str, Any]] = []
    for c in photo_markups_res.get("callouts") or []:
        if not isinstance(c, dict):
            continue
        loc = c.get("location") if isinstance(c.get("location"), dict) else {}
        coords.append({
            "callout_id": c.get("callout_id"),
            "color": c.get("color"),
            "panel": loc.get("panel"),
            "mesh": loc.get("mesh"),
            "point": loc.get("point"),
            "normal": loc.get("normal"),
            "at": loc.get("at"),
            "circled_region": loc.get("circled_region"),
            "center_px": c.get("center_px"),
            "bbox_xyxy": c.get("bbox_xyxy"),
            "why": loc.get("why"),
        })
    return coords


def _format_markup_thread_message(
    *,
    markup_path: Path,
    sheet_name: str,
    coords: List[Dict[str, Any]],
    note: str,
) -> str:
    lines = [
        f"Visual 3D QA Markup submitted on `{sheet_name}` (saved to `{markup_path}`):",
    ]
    if coords:
        for c in coords:
            cid = c.get("callout_id", "?")
            color = str(c.get("color") or "mark").upper()
            panel = c.get("panel") or "unmapped_panel"
            pt = c.get("point")
            norm = c.get("normal")
            reg = c.get("circled_region")
            if isinstance(pt, list) and len(pt) == 3:
                desc = f"- #{cid} [{color}] panel={panel} | 3D point=({pt[0]}, {pt[1]}, {pt[2]}) mm"
                if isinstance(norm, list) and len(norm) == 3:
                    desc += f" | normal=({norm[0]}, {norm[1]}, {norm[2]})"
                if isinstance(reg, list) and len(reg) == 6:
                    desc += f" | region=[{reg[0]}..{reg[3]}, {reg[1]}..{reg[4]}, {reg[2]}..{reg[5]}] mm"
                lines.append(desc)
            else:
                why = c.get("why") or "2D callout only (no camera sidecar)"
                lines.append(f"- #{cid} [{color}] panel={panel} | px={c.get('center_px')} ({why})")
    else:
        lines.append("- No bright red/yellow/cyan markup strokes detected automatically; inspect the saved markup PNG directly.")

    if note:
        lines.append(f"User revision note: {note}")
    lines.append("Please apply the requested geometry revisions at these 3D coordinates, re-run QA + review, and update deliverables.")
    return "\n".join(lines)


@router.post("/jobs/{slug}/markup")
async def submit_job_visual_markup(slug: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Accept an annotated review-sheet PNG, map red/yellow/cyan strokes to 3D (x,y,z) via meshkit photo_markups, and optionally send to the T3 thread."""
    safe_slug = _validate_slug(slug)
    sheet_relpath = str(payload.get("sheet_relpath") or "").strip()
    marked_b64 = str(payload.get("marked_png_base64") or "")
    note = str(payload.get("note") or "").strip()[:4000]
    send_to_thread = bool(payload.get("send_to_thread", True))

    _, internal_map = await asyncio.to_thread(_discover_jobs_internal)
    job_ctx = internal_map.get(safe_slug)
    if job_ctx is None:
        raise HTTPException(status_code=404, detail=f"Pipeline job '{safe_slug}' not found")

    sheet_path = _resolve_safe_artifact(job_ctx, sheet_relpath)
    if sheet_path.suffix.lower() not in (".png", ".jpg", ".jpeg", ".webp"):
        raise HTTPException(status_code=400, detail="sheet_relpath must point to a review/image file")

    png_bytes = await asyncio.to_thread(_decode_base64_png, marked_b64)

    # Choose safe writable work directory for this job
    part_dir: Optional[Path] = job_ctx.get("part_dir")
    drop_dir: Optional[Path] = job_ctx.get("drop_dir")
    run_dir: Optional[Path] = job_ctx.get("run_dir")
    if part_dir and part_dir.is_dir():
        save_root_prefix, save_dir = "part", part_dir / "work"
    elif drop_dir and drop_dir.is_dir():
        save_root_prefix, save_dir = "drop", drop_dir / "work"
    elif run_dir and run_dir.is_dir():
        save_root_prefix, save_dir = "run", run_dir / "work"
    else:
        save_root_prefix = "drop"
        save_dir = settings.local_drops_dir / job_ctx["record"]["slug"] / "work"

    save_dir.mkdir(parents=True, exist_ok=True)
    ts = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    markup_path = save_dir / f"ui_markup_{ts}.png"
    if markup_path.exists():
        markup_path = save_dir / f"ui_markup_{ts}_{uuid.uuid4().hex[:4]}.png"
    await asyncio.to_thread(markup_path.write_bytes, png_bytes)

    markup_relpath = f"{save_root_prefix}/work/{markup_path.name}"
    markup_url = _encode_artifact_url(job_ctx["record"]["slug"], markup_relpath)

    photo_markups_result: Optional[Dict[str, Any]] = None
    if settings.meshkit_bin.is_file():
        cmd = [str(settings.meshkit_bin), "photo_markups", str(markup_path), "--sheet-png", str(sheet_path)]
        rc, stdout, stderr = await _run_subprocess_async(cmd, timeout_s=25.0, cwd=settings.workspace_dir)
        if rc != 0 and "no camera file" in (stderr + stdout).lower():
            # Graceful fallback to 2D callout detection if sheet lacks a .camera.json sidecar
            rc, stdout, stderr = await _run_subprocess_async(
                [str(settings.meshkit_bin), "photo_markups", str(markup_path)],
                timeout_s=20.0,
                cwd=settings.workspace_dir,
            )
        if stdout.strip():
            try:
                parsed = json.loads(stdout)
                if isinstance(parsed, dict):
                    photo_markups_result = parsed
            except ValueError:
                photo_markups_result = {"ok": False, "raw": stdout.strip()[-500:], "error": stderr.strip()[-300:]}
        elif rc != 0:
            photo_markups_result = {"ok": False, "callouts": [], "error": (stderr or f"exit {rc}").strip()[-400:]}
    else:
        photo_markups_result = {"ok": False, "callouts": [], "error": "bin/meshkit not available"}

    coordinates_3d = _extract_coordinates_3d(photo_markups_result)

    thread_id = job_ctx["record"].get("thread_id")
    sent_to_thread = False
    message_sent: Optional[str] = None
    if send_to_thread and thread_id:
        if not settings.t3_bin.is_file():
            raise HTTPException(status_code=503, detail=f"t3 CLI binary not found at {settings.t3_bin}")
        msg = _format_markup_thread_message(
            markup_path=markup_path,
            sheet_name=sheet_path.name,
            coords=coordinates_3d,
            note=note,
        )
        rc_send, out_send, err_send = await _run_subprocess_async(
            [str(settings.t3_bin), "thread", "send", str(thread_id), "-", "--json"],
            timeout_s=30.0,
            input_text=msg,
        )
        if rc_send != 0:
            raise HTTPException(
                status_code=502,
                detail=f"t3 thread send failed (exit {rc_send}): {(err_send or out_send).strip()[-400:]}",
            )
        sent_to_thread = True
        message_sent = msg
        _cache.invalidate(f"t3_show:{thread_id}:")
        _cache.invalidate("concurrency:")

    return {
        "ok": True,
        "slug": job_ctx["record"]["slug"],
        "markup_path": str(markup_path),
        "markup_relpath": markup_relpath,
        "markup_url": markup_url,
        "sheet_relpath": sheet_relpath,
        "photo_markups_result": photo_markups_result,
        "coordinates_3d": coordinates_3d,
        "sent_to_thread": sent_to_thread,
        "thread_id": thread_id,
        "message_sent": message_sent,
    }


def _format_test_print_revision_message(part_name: str, entry: Dict[str, Any]) -> str:
    outcome = entry["outcome"].upper()
    lines = [
        f"Physical Test-Print Feedback for `{part_name}` — Outcome: **{outcome}**",
        f"- Material used: {entry.get('material_used') or '(unspecified)'}",
        f"- Support quality: {entry.get('support_quality') or 'good'}",
    ]
    if entry.get("tolerance_delta_mm") is not None:
        delta = float(entry["tolerance_delta_mm"])
        sign = "+" if delta > 0 else ""
        lines.append(f"- Requested tolerance delta: {sign}{delta:.2f} mm")
    if entry.get("fit_notes"):
        lines.append(f"- Fit & print notes: {entry['fit_notes']}")
    if entry["outcome"] == "pass":
        lines.append("Physical fit verified! Mark part as print-verified.")
    else:
        lines.append("Please update the parametric CAD tolerances/supports based on this physical test print, re-run QA + slicing, and hand off the revised bundle.")
    return "\n".join(lines)


@router.post("/jobs/{slug}/test-print")
async def record_job_test_print(slug: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Record a physical test-print outcome (pass/tweak/fail), update print_verified, and optionally trigger a CAD revision."""
    safe_slug = _validate_slug(slug)
    outcome = str(payload.get("outcome") or "").strip().lower()
    if outcome not in VALID_TEST_PRINT_OUTCOMES:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid outcome '{outcome}'. Must be one of: {', '.join(VALID_TEST_PRINT_OUTCOMES)}",
        )

    fit_notes = str(payload.get("fit_notes") or "").strip()[:4000]
    support_quality = str(payload.get("support_quality") or "good").strip()[:80] or "good"
    material_used = str(payload.get("material_used") or "").strip()[:80]
    send_revision = bool(payload.get("send_revision_to_thread", False))
    append_print_log = bool(payload.get("append_print_log", False))

    raw_delta = payload.get("tolerance_delta_mm")
    tolerance_delta_mm: Optional[float] = None
    if raw_delta is not None and str(raw_delta).strip() != "":
        try:
            tolerance_delta_mm = float(raw_delta)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="tolerance_delta_mm must be a number or null") from exc
        if not math.isfinite(tolerance_delta_mm) or abs(tolerance_delta_mm) > 50.0:
            raise HTTPException(status_code=400, detail="tolerance_delta_mm must be between -50 and +50 mm")
        tolerance_delta_mm = round(tolerance_delta_mm, 3)

    _, internal_map = await asyncio.to_thread(_discover_jobs_internal)
    job_ctx = internal_map.get(safe_slug)
    if job_ctx is None:
        raise HTTPException(status_code=404, detail=f"Pipeline job '{safe_slug}' not found")

    record = job_ctx["record"]
    canonical_slug = record["slug"]
    part_name = record["part_name"]
    thread_id = record.get("thread_id")

    entry: Dict[str, Any] = {
        "id": f"tp_{dt.datetime.now().strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:4]}",
        "recorded_at": _now_iso(),
        "outcome": outcome,
        "fit_notes": fit_notes,
        "tolerance_delta_mm": tolerance_delta_mm,
        "support_quality": support_quality,
        "material_used": material_used,
        "sent_to_thread": False,
        "print_log_recorded": False,
    }

    # Optional opt-in append to workspace meshkit print_log_add (never on dry-run jobs!)
    print_log_result: Optional[Dict[str, Any]] = None
    if append_print_log and not record.get("dry_run") and settings.meshkit_bin.is_file():
        what_happened = fit_notes or f"Test print recorded from OrbitScan Studio ({outcome}; supports: {support_quality})."
        if tolerance_delta_mm is not None:
            what_happened += f" Tolerance delta: {tolerance_delta_mm:+.2f} mm."
        cmd = [
            str(settings.meshkit_bin),
            "print_log_add",
            "--part", part_name,
            "--result", TEST_PRINT_TO_MESHKIT_RESULT[outcome],
            "--what-happened", what_happened,
            "--reported-by", "orbitscan_studio_ui",
        ]
        if material_used:
            cmd.extend(["--material", material_used])
        rc_pl, out_pl, err_pl = await _run_subprocess_async(cmd, timeout_s=8.0, cwd=settings.workspace_dir)
        if rc_pl == 0:
            entry["print_log_recorded"] = True
            try:
                print_log_result = json.loads(out_pl) if out_pl.strip() else {"ok": True}
            except ValueError:
                print_log_result = {"ok": True, "raw": out_pl.strip()}
        else:
            print_log_result = {"ok": False, "error": (err_pl or out_pl).strip()[-300:]}

    sent_to_thread = False
    message_sent: Optional[str] = None
    if send_revision and thread_id:
        if not settings.t3_bin.is_file():
            raise HTTPException(status_code=503, detail=f"t3 CLI binary not found at {settings.t3_bin}")
        msg = _format_test_print_revision_message(part_name, entry)
        rc_send, out_send, err_send = await _run_subprocess_async(
            [str(settings.t3_bin), "thread", "send", str(thread_id), "-", "--json"],
            timeout_s=30.0,
            input_text=msg,
        )
        if rc_send != 0:
            raise HTTPException(
                status_code=502,
                detail=f"t3 thread send failed (exit {rc_send}): {(err_send or out_send).strip()[-400:]}",
            )
        sent_to_thread = True
        entry["sent_to_thread"] = True
        message_sent = msg
        _cache.invalidate(f"t3_show:{thread_id}:")
        _cache.invalidate("concurrency:")

    # Persist entry atomically to <drop_or_run>/test_prints.json
    store_dir = _select_test_prints_dir(job_ctx)
    store_path = store_dir / "test_prints.json"
    existing_entries = _load_test_prints_for_dirs([store_dir])
    existing_entries.append(entry)
    await asyncio.to_thread(
        _write_json_atomic,
        store_path,
        {"slug": canonical_slug, "updated_at": _now_iso(), "entries": existing_entries},
    )

    print_verified = existing_entries[-1]["outcome"] == "pass"

    return {
        "ok": True,
        "slug": canonical_slug,
        "entry": entry,
        "test_prints": existing_entries,
        "print_verified": print_verified,
        "sent_to_thread": sent_to_thread,
        "thread_id": thread_id,
        "message_sent": message_sent,
        "print_log_result": print_log_result,
    }

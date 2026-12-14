# SPDX-License-Identifier: AGPL-3.0-or-later
"""OrbitScan Shopify Print-to-Store Extension & Standalone Server (port 8500).

Serves BOTH:
1. Standalone Web UI (`/`) + full `/api/pipeline/*` endpoints for direct STL -> Print -> Shopify workflows.
2. Standard OrbitScan Extension Contract:
   - `GET /manifest.json`
   - `POST /run`
   - `GET /jobs`
   - `GET /jobs/{job_id}`
   - `POST /jobs/{job_id}/reply`
   - `GET /jobs/{job_id}/artifacts/{name}`
"""

from __future__ import annotations

import asyncio
import base64
from contextlib import asynccontextmanager
import os
from pathlib import Path
from typing import Any, Dict, List
import urllib.parse

from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import FileResponse, HTMLResponse

import pipeline_bridge
import security

ROOT_DIR = Path(__file__).resolve().parent
FRONTEND_DIR = ROOT_DIR / "frontend"
DEFAULT_PORT = int(os.environ.get("PORT", "8500"))


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    if os.environ.get("PIPELINE_DISABLE_BG_LOOPS") != "1" and "PYTEST_CURRENT_TEST" not in os.environ:
        pipeline_bridge.start_queue_drainer()
    try:
        yield
    finally:
        await pipeline_bridge.stop_queue_drainer()


app = FastAPI(
    title="OrbitScan Shopify Print-to-Store Extension",
    version="1.0.0",
    lifespan=_lifespan,
)
app.include_router(pipeline_bridge.router)


@app.get("/", response_class=HTMLResponse)
async def standalone_ui() -> HTMLResponse:
    html_path = FRONTEND_DIR / "index.html"
    if not html_path.exists():
        return HTMLResponse("<h1>OrbitScan Shopify Extension UI missing</h1>", status_code=500)
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


@app.get("/manifest.json")
async def extension_manifest() -> Dict[str, Any]:
    port = int(os.environ.get("PORT", str(DEFAULT_PORT)))
    return {
        "id": "shopify-pipeline",
        "name": "Shopify Print-to-Store Pipeline",
        "version": "1.0.0",
        "description": "Automated STL -> CAD Replication -> 3MF Slicing -> Shopify Store listing workflow.",
        "icon": "🛍️",
        "standalone_url": f"http://127.0.0.1:{port}",
        "supports_reply": True,
        "fields": [
            {
                "name": "part",
                "label": "Part Name",
                "type": "text",
                "required": True,
                "placeholder": "e.g., Fender Mounting Bracket",
            },
            {
                "name": "what_it_fits",
                "label": "What It Fits",
                "type": "text",
                "required": False,
                "placeholder": "Model / assembly compatibility",
            },
            {
                "name": "material",
                "label": "Filament Material",
                "type": "select",
                "options": list(pipeline_bridge.DEFAULT_MATERIALS),
                "default": "PETG",
            },
            {
                "name": "shop_listing",
                "label": "Shop Listing",
                "type": "select",
                "options": ["yes", "draft", "no"],
                "default": "yes",
            },
            {
                "name": "price",
                "label": "Pricing Rule",
                "type": "text",
                "default": "you decide",
                "placeholder": "e.g., 4x rounded to $5 or $24.99",
            },
            {
                "name": "model",
                "label": "AI Model",
                "type": "select",
                "options": list(pipeline_bridge.SUPPORTED_MODELS),
                "default": "opus",
            },
            {
                "name": "kickoff_mode",
                "label": "Kickoff Mode",
                "type": "select",
                "options": ["dry_run", "instant", "nas_drop"],
                "default": "dry_run",
            },
            {
                "name": "anything_else",
                "label": "Extra Notes",
                "type": "textarea",
                "required": False,
                "placeholder": "Holes, tolerances, damage to repair...",
            },
        ],
    }


def _to_extension_job_summary(job: Dict[str, Any]) -> Dict[str, Any]:
    stage_info = job.get("stage_summary") or {}
    shopify = job.get("shopify_sync") or {}
    return {
        "job_id": job["slug"],
        "title": job.get("part_name") or job["slug"],
        "status": job.get("status") or "queued",
        "stage": stage_info.get("label") or stage_info.get("stage") or job.get("status"),
        "created_at": job.get("received_at"),
        "updated_at": job.get("updated_at"),
        "needs_reply": job.get("status") == "need_help",
        "open_questions_count": int(job.get("open_questions_count") or 0),
        "external_url": shopify.get("storefront_url") or shopify.get("admin_url") or job.get("thread_link"),
        "message": job.get("error") or "",
    }


@app.post("/run")
async def extension_run(payload: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    """Accept an OrbitScan Studio extension run request (STL base64 + dimensions + fields)."""
    fields = payload.get("fields") if isinstance(payload.get("fields"), dict) else {}
    part_name = str(fields.get("part") or payload.get("session_name") or "Scanned Part").strip()
    kickoff_mode = str(fields.get("kickoff_mode") or "dry_run").strip().lower()
    if kickoff_mode not in ("dry_run", "instant", "nas_drop"):
        kickoff_mode = "dry_run"

    dims = payload.get("dimensions_mm") if isinstance(payload.get("dimensions_mm"), dict) else None
    auto_meas = ""
    if dims and all(k in dims for k in ("x", "y", "z")):
        auto_meas = f"Overall bounding box {dims['x']} x {dims['y']} x {dims['z']} mm (calibrated scan)"

    notes_fields = dict(fields)
    notes_fields.setdefault("part", part_name)
    notes_fields.setdefault("material", "PETG")
    notes_fields.setdefault("shop_listing", "yes")
    notes_fields.setdefault("price", "you decide")
    notes_fields.setdefault("model", "opus")
    if auto_meas and not notes_fields.get("one_real_measurement_mm"):
        notes_fields["one_real_measurement_mm"] = auto_meas

    stl_b64 = payload.get("stl_base64")
    stl_name = Path(str(payload.get("stl_filename") or "part_mm.stl")).name
    if not stl_name.lower().endswith((".stl", ".obj", ".3mf", ".ply", ".glb")):
        stl_name = "part_mm.stl"

    drop_root = pipeline_bridge.settings.local_drops_dir
    drop_root.mkdir(parents=True, exist_ok=True)
    slug = pipeline_bridge._slugify(part_name)
    drop_dir = drop_root / slug
    idx = 2
    while drop_dir.exists():
        drop_dir = drop_root / f"{slug}_{idx}"
        idx += 1

    scans_out = drop_dir / "scans"
    photos_out = drop_dir / "photos"
    scans_out.mkdir(parents=True, exist_ok=True)
    photos_out.mkdir(parents=True, exist_ok=True)
    staged_files: List[str] = []

    max_bytes = security.get_max_upload_bytes()
    if stl_b64:
        try:
            raw_stl = base64.b64decode(stl_b64)
        except Exception as exc:
            raise HTTPException(status_code=400, detail="Invalid base64 STL payload") from exc
        if len(raw_stl) > max_bytes:
            raise HTTPException(status_code=413, detail="STL payload exceeds maximum allowed upload size")
        dst = security.ensure_within_dir(scans_out, scans_out / stl_name)
        await asyncio.to_thread(dst.write_bytes, raw_stl)
        staged_files.append(f"scans/{stl_name}")

    for p_idx, photo in enumerate(payload.get("reference_photos") or []):
        if not isinstance(photo, dict) or not photo.get("base64"):
            continue
        pname = Path(str(photo.get("filename") or f"ref_{p_idx + 1}.jpg")).name
        if not pname or pname in (".", ".."):
            continue
        try:
            raw_img = base64.b64decode(photo["base64"])
        except Exception:
            continue
        if len(raw_img) > max_bytes:
            raise HTTPException(status_code=413, detail="Reference photo exceeds maximum allowed upload size")
        img_dst = security.ensure_within_dir(photos_out, photos_out / pname)
        await asyncio.to_thread(img_dst.write_bytes, raw_img)
        staged_files.append(f"photos/{pname}")

    notes_txt = pipeline_bridge.build_notes_text(notes_fields)
    await asyncio.to_thread(pipeline_bridge.write_notes_atomic, drop_dir, notes_txt)
    staged_files.append("notes.txt")

    job_slug = pipeline_bridge._slugify(drop_dir.name)
    meta = {
        "slug": job_slug,
        "part_name": part_name,
        "status": "queued",
        "kickoff_mode": kickoff_mode,
        "dry_run": kickoff_mode == "dry_run",
        "source_session_id": payload.get("session_id"),
        "model": notes_fields.get("model", "opus"),
        "received_at": pipeline_bridge._now_iso(),
        "updated_at": pipeline_bridge._now_iso(),
        "staged_files": staged_files,
    }
    await asyncio.to_thread(pipeline_bridge._write_json_atomic, drop_dir / "_drop_meta.json", meta)
    if kickoff_mode != "dry_run":
        pipeline_bridge._register_queued_slug(job_slug)

    return {
        "ok": True,
        "job_id": job_slug,
        "status": "queued",
        "message": f"Staged {len(staged_files)} file(s) for '{part_name}' ({kickoff_mode}).",
        "job": _to_extension_job_summary(meta),
    }


@app.get("/jobs")
async def extension_list_jobs() -> Dict[str, Any]:
    res = await pipeline_bridge.list_pipeline_jobs()
    jobs = [_to_extension_job_summary(j) for j in res.get("jobs", [])]
    return {"jobs": jobs, "count": len(jobs)}


@app.get("/jobs/{job_id}")
async def extension_job_detail(job_id: str) -> Dict[str, Any]:
    detail = await pipeline_bridge.get_pipeline_job_detail(job_id, refresh=False, messages=10)
    summary = _to_extension_job_summary(detail)
    artifacts = []
    for art in detail.get("deliverables") or []:
        rel = str(art.get("relpath") or "")
        if not rel:
            continue
        artifacts.append({
            "name": art.get("name") or Path(rel).name,
            "relpath": rel,
            "kind": art.get("category") or "file",
            "size_bytes": art.get("size_bytes"),
            "url": f"/jobs/{urllib.parse.quote(job_id)}/artifacts/{urllib.parse.quote(rel, safe='/')}",
        })
    thread = detail.get("thread") or {}
    return {
        **summary,
        "open_questions": detail.get("open_questions") or [],
        "messages": thread.get("messages") or [],
        "notes_txt": detail.get("notes_txt"),
        "artifacts": artifacts,
    }


@app.post("/jobs/{job_id}/reply")
async def extension_job_reply(job_id: str, payload: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    res = await pipeline_bridge.reply_to_pipeline_job(job_id, payload)
    return {
        "ok": True,
        "job_id": job_id,
        "message_sent": res.get("message_sent"),
        "result": res,
    }


@app.get("/jobs/{job_id}/artifacts/{name:path}")
async def extension_job_artifact(job_id: str, name: str) -> FileResponse:
    resp = await pipeline_bridge.serve_pipeline_artifact(job_id, name)
    resp.headers["X-Content-Type-Options"] = "nosniff"
    resp.headers["Content-Security-Policy"] = "sandbox"
    if "Content-Disposition" not in resp.headers:
        safe_fn = Path(name).name.replace('"', "")
        resp.headers["Content-Disposition"] = f'attachment; filename="{safe_fn}"'
    return resp


def main() -> None:
    import uvicorn

    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", str(DEFAULT_PORT)))
    uvicorn.run(app, host=host, port=port, log_level="info")


if __name__ == "__main__":
    main()

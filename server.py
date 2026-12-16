# SPDX-License-Identifier: AGPL-3.0-or-later
"""OrbitScan Shopify Print-to-Store Extension & Standalone Server (default port 8560).

Serves BOTH:
1. Standalone Web UI (`/`) + direct Shopify Admin API publishing (`/api/shopify/*`)
   and pipeline endpoints (`/api/pipeline/*`).
2. Standard OrbitScan Studio Extension Contract (discoverable & chainable in pipelines):
   - `GET  /manifest.json`
   - `POST /run`
   - `GET  /jobs`
   - `GET  /jobs/{job_id}`
   - `POST /jobs/{job_id}/reply`
   - `GET  /jobs/{job_id}/artifacts/{name}`
"""

from __future__ import annotations

import asyncio
import base64
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
from typing import Any, Dict, List, Optional
import urllib.parse

from fastapi import Body, FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, HTMLResponse

import pipeline_bridge
import security
import shopify_client

ROOT_DIR = Path(__file__).resolve().parent
FRONTEND_DIR = ROOT_DIR / "frontend"
DEFAULT_PORT = int(os.environ.get("PORT", "8560"))

_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost", "testclient"})


def _load_dotenv_if_present() -> None:
    env_path = ROOT_DIR / ".env"
    if not env_path.is_file():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            v = v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v
    except Exception:
        pass


_load_dotenv_if_present()


def _require_loopback(request: Request) -> None:
    host = (request.client.host if request.client else "") or ""
    if host not in _LOOPBACK_HOSTS:
        raise HTTPException(
            status_code=403,
            detail="Shopify credential configuration is restricted to loopback (127.0.0.1 / localhost).",
        )


def _find_job_drop_dir(job_id: str) -> Path:
    slug = pipeline_bridge._slugify(job_id)
    if not slug:
        raise HTTPException(status_code=400, detail="Invalid job_id")
    drop_root = pipeline_bridge.settings.local_drops_dir
    cand = security.ensure_within_dir(drop_root, drop_root / slug)
    if cand.is_dir():
        return cand
    # Also check exact name if it differs from slugified form
    raw_clean = "".join(ch for ch in str(job_id) if ch.isalnum() or ch in ("-", "_"))
    if raw_clean:
        cand2 = security.ensure_within_dir(drop_root, drop_root / raw_clean)
        if cand2.is_dir():
            return cand2
    raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")


def _collect_job_images(drop_dir: Path) -> List[Path]:
    imgs: List[Path] = []
    seen: set[str] = set()
    for folder in (drop_dir / "photos", drop_dir / "artifacts", drop_dir):
        if not folder.is_dir():
            continue
        for p in sorted(folder.iterdir()):
            if not p.is_file():
                continue
            if p.suffix.lower() in shopify_client.ALLOWED_IMAGE_EXTS:
                key = str(p.resolve())
                if key not in seen:
                    seen.add(key)
                    imgs.append(p)
    return imgs


def _write_shopify_receipt_files(
    drop_dir: Path,
    listing: Dict[str, Any],
    sync_result: Optional[Dict[str, Any]] = None,
) -> List[str]:
    written: List[str] = []
    listing_path = drop_dir / "shopify_listing.json"
    pipeline_bridge._write_json_atomic(listing_path, listing)
    written.append("shopify_listing.json")

    lines = [
        "OrbitScan Shopify Storefront Listing Receipt",
        "=" * 46,
        f"Title           : {listing.get('title')}",
        f"SKU             : {listing.get('sku')}",
        f"Price (USD)     : ${listing.get('price')}",
        f"Status          : {listing.get('status')}",
        f"Material        : {listing.get('material') or '—'}",
        f"Inventory       : {listing.get('inventory_qty')} ({listing.get('inventory_action')})",
        f"Vendor          : {listing.get('vendor')}",
        f"Tags            : {', '.join(listing.get('tags') or [])}",
    ]
    if sync_result and sync_result.get("synced"):
        pipeline_bridge._write_json_atomic(drop_dir / ".shopify-sync.json", sync_result)
        lines.extend([
            "-" * 46,
            f"Shopify Synced  : YES ({sync_result.get('action')})",
            f"Product ID      : {sync_result.get('product_id')}",
            f"Variant ID      : {sync_result.get('variant_id')}",
            f"Inventory Sync  : {sync_result.get('inventory_note')}",
            f"Images Uploaded : {sync_result.get('images_uploaded')}",
            f"Admin URL       : {sync_result.get('admin_url')}",
            f"Storefront URL  : {sync_result.get('storefront_url')}",
        ])
    elif sync_result and sync_result.get("sync_error"):
        pipeline_bridge._write_json_atomic(drop_dir / ".shopify-sync.json", sync_result)
        lines.extend([
            "-" * 46,
            f"Shopify Synced  : ERROR — {sync_result.get('sync_error')}",
        ])
    else:
        lines.extend([
            "-" * 46,
            "Shopify Synced  : PREVIEW / READY TO PUBLISH",
            "Connect your Shopify store at http://127.0.0.1:8560 (or set SHOPIFY_STORE_DOMAIN + SHOPIFY_ADMIN_TOKEN), then click Publish.",
        ])

    receipt_path = drop_dir / "SHOPIFY_RECEIPT.txt"
    receipt_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    written.append("SHOPIFY_RECEIPT.txt")
    return written


def _build_listing_from_fields(
    *,
    part_name: str,
    fields: Dict[str, Any],
    dimensions_mm: Optional[Dict[str, Any]] = None,
    upstream: Optional[Dict[str, Any]] = None,
    cfg: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    c = cfg if cfg is not None else shopify_client.load_shopify_config()
    material = str(fields.get("material") or "PETG").strip()
    what_it_fits = str(fields.get("what_it_fits") or "").strip()
    notes = str(fields.get("anything_else") or fields.get("notes") or "").strip()
    price = shopify_client.parse_price_usd(fields.get("price"), upstream=upstream)
    raw_sku = str(fields.get("sku") or "").strip()
    sku = raw_sku or shopify_client.generate_sku(part_name, material)

    raw_status = str(fields.get("shop_listing") or "draft").strip().lower()
    if raw_status in ("active", "live", "yes", "publish"):
        shopify_status = "active"
    elif raw_status in ("preview", "preview_only", "no"):
        shopify_status = "preview_only"
    else:
        shopify_status = "draft"

    raw_qty = fields.get("inventory_qty")
    if raw_qty is None or str(raw_qty).strip() == "":
        up_out = (upstream or {}).get("outputs") if isinstance(upstream, dict) else {}
        raw_qty = (up_out or {}).get("batch_qty") or (up_out or {}).get("parts_per_plate") or 1
    try:
        inventory_qty = max(0, int(float(raw_qty)))
    except (TypeError, ValueError):
        inventory_qty = 1

    inv_action = str(fields.get("inventory_action") or "set").strip().lower()
    if inv_action not in ("set", "adjust", "none"):
        inv_action = "set"

    raw_tags = str(fields.get("tags") or "").strip()
    tags = [t.strip() for t in raw_tags.split(",") if t.strip()]
    if not tags:
        tags = ["3d-printed", "orbitscan"]
        if material:
            tags.append(material.lower())

    weight_grams: Optional[float] = None
    if isinstance(upstream, dict):
        up_out = upstream.get("outputs") if isinstance(upstream.get("outputs"), dict) else {}
        if isinstance(up_out.get("mass_grams"), (int, float)) and up_out["mass_grams"] > 0:
            weight_grams = float(up_out["mass_grams"])

    body_html = shopify_client.build_product_html(
        part_name=part_name,
        material=material,
        what_it_fits=what_it_fits,
        dimensions_mm=dimensions_mm,
        notes=notes,
        upstream=upstream,
    )
    return {
        "title": part_name,
        "body_html": body_html,
        "price": price,
        "sku": sku,
        "status": "draft" if shopify_status == "preview_only" else shopify_status,
        "publish_intent": shopify_status,
        "material": material,
        "what_it_fits": what_it_fits,
        "vendor": str(fields.get("vendor") or c.get("default_vendor") or "OrbitScan 3D").strip(),
        "product_type": str(fields.get("product_type") or "3D Printed Part").strip(),
        "tags": tags,
        "inventory_qty": inventory_qty,
        "inventory_action": inv_action,
        "weight_grams": weight_grams,
        "dimensions_mm": dimensions_mm,
        "notes": notes,
    }


async def _publish_drop_dir_to_shopify(
    drop_dir: Path,
    *,
    overrides: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    cfg = shopify_client.load_shopify_config()
    if not cfg.get("configured"):
        raise HTTPException(
            status_code=400,
            detail="Shopify store is not connected yet. Configure store_domain and admin_token in Settings first.",
        )

    listing_path = drop_dir / "shopify_listing.json"
    meta_path = drop_dir / "_drop_meta.json"
    sync_path = drop_dir / ".shopify-sync.json"

    listing = json.loads(listing_path.read_text(encoding="utf-8")) if listing_path.is_file() else {}
    meta = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.is_file() else {}
    prev_sync = json.loads(sync_path.read_text(encoding="utf-8")) if sync_path.is_file() else {}

    if not listing:
        listing = _build_listing_from_fields(
            part_name=str(meta.get("part_name") or drop_dir.name),
            fields=meta.get("fields") if isinstance(meta.get("fields"), dict) else {},
            dimensions_mm=meta.get("dimensions_mm"),
            cfg=cfg,
        )

    ov = overrides or {}
    if ov.get("title"):
        listing["title"] = str(ov["title"]).strip()
    if ov.get("price") is not None and str(ov.get("price")).strip() != "":
        listing["price"] = shopify_client.parse_price_usd(ov["price"])
    if ov.get("sku"):
        listing["sku"] = str(ov["sku"]).strip()
    if ov.get("status"):
        st = str(ov["status"]).strip().lower()
        listing["status"] = "active" if st in ("active", "yes", "live") else "draft"
    if ov.get("inventory_qty") is not None and str(ov.get("inventory_qty")).strip() != "":
        listing["inventory_qty"] = max(0, int(float(ov["inventory_qty"])))
    if ov.get("inventory_action"):
        act = str(ov["inventory_action"]).strip().lower()
        if act in ("set", "adjust", "none"):
            listing["inventory_action"] = act
    if ov.get("tags") is not None:
        if isinstance(ov["tags"], list):
            listing["tags"] = [str(t).strip() for t in ov["tags"] if str(t).strip()]
        else:
            listing["tags"] = [t.strip() for t in str(ov["tags"]).split(",") if t.strip()]
    if ov.get("body_html"):
        listing["body_html"] = str(ov["body_html"])

    images = _collect_job_images(drop_dir)
    existing_pid = prev_sync.get("product_id")
    try:
        result = await shopify_client.publish_part_to_shopify(
            cfg,
            title=str(listing["title"]),
            body_html=str(listing.get("body_html") or ""),
            price=str(listing.get("price") or "0.00"),
            sku=str(listing.get("sku") or ""),
            status=str(listing.get("status") or "draft"),
            vendor=str(listing.get("vendor") or cfg.get("default_vendor") or "OrbitScan 3D"),
            product_type=str(listing.get("product_type") or "3D Printed Part"),
            tags=list(listing.get("tags") or []),
            inventory_qty=int(listing.get("inventory_qty") or 0),
            inventory_action=str(listing.get("inventory_action") or "set"),
            weight_grams=listing.get("weight_grams"),
            image_paths=images,
            existing_product_id=int(existing_pid) if existing_pid else None,
        )
    except ValueError as exc:
        err_rec = {"synced": False, "sync_error": str(exc), "updated_at": pipeline_bridge._now_iso()}
        _write_shopify_receipt_files(drop_dir, listing, err_rec)
        meta["status"] = "failed"
        meta["error"] = str(exc)
        meta["shopify_sync"] = err_rec
        meta["updated_at"] = pipeline_bridge._now_iso()
        pipeline_bridge._write_json_atomic(meta_path, meta)
        pipeline_bridge._cache.invalidate()
        raise HTTPException(status_code=502, detail=str(exc)) from exc

    _write_shopify_receipt_files(drop_dir, listing, result)
    meta["status"] = "completed"
    meta["error"] = None
    meta["shopify_sync"] = result
    meta["listing"] = listing
    meta["updated_at"] = pipeline_bridge._now_iso()
    pipeline_bridge._write_json_atomic(meta_path, meta)
    pipeline_bridge._cache.invalidate()
    return result


@asynccontextmanager
async def _lifespan(_app: FastAPI):
    if os.environ.get("PIPELINE_DISABLE_BG_LOOPS") != "1" and "PYTEST_CURRENT_TEST" not in os.environ:
        pipeline_bridge.start_queue_drainer()
    try:
        yield
    finally:
        await pipeline_bridge.stop_queue_drainer()


app = FastAPI(
    title="OrbitScan Shopify Storefront Publisher Extension",
    version="1.1.0",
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
        "name": "Shopify Storefront Publisher",
        "version": "1.1.0",
        "category": "commerce",
        "description": "Intake scanned or CAD parts, attach studio renders/photos, pull upstream cost quotes, and create or update Shopify store products & inventory in 1 click.",
        "icon": "🛍️",
        "url": f"http://127.0.0.1:{port}",
        "standalone_url": f"http://127.0.0.1:{port}",
        "supports_reply": True,
        "inputs": [
            {
                "name": "stl_base64",
                "type": "mesh",
                "required": False,
                "description": "Calibrated .stl/.3mf/.obj mesh from OrbitScan Studio or upstream pipeline step",
            },
            {
                "name": "reference_photos",
                "type": "images",
                "required": False,
                "description": "Product photos or studio renders uploaded as Shopify product images",
            },
            {
                "name": "artifacts_in",
                "type": "artifacts",
                "required": False,
                "description": "Upstream artifacts (PNG/JPG renders become product images; STLs/3MFs archived)",
            },
            {
                "name": "upstream",
                "type": "json",
                "required": False,
                "description": "Upstream DFM, Cost Estimator (suggested_price_usd, mass_grams), or Batch outputs",
            },
        ],
        "outputs": [
            {"name": "product_id", "type": "string", "description": "Created or updated Shopify Product ID"},
            {"name": "sku", "type": "string", "description": "Product SKU"},
            {"name": "price", "type": "string", "description": "Retail price (USD)"},
            {"name": "status", "type": "string", "description": "Shopify listing status (draft or active)"},
            {"name": "inventory_qty", "type": "number", "description": "Synced inventory quantity"},
            {"name": "admin_url", "type": "string", "description": "Direct Shopify Admin product editor URL"},
            {"name": "storefront_url", "type": "string", "description": "Public Shopify storefront product URL"},
            {"name": "listing_summary", "type": "string", "description": "One-line listing summary for downstream webhooks"},
        ],
        "events": [
            "job.completed",
            "shopify.product_created",
            "shopify.inventory_updated",
            "shopify.preview_ready",
        ],
        "fields": [
            {
                "name": "part",
                "label": "Product Title / Part Name",
                "type": "text",
                "required": True,
                "placeholder": "e.g., Custom Fender Mounting Bracket",
            },
            {
                "name": "price",
                "label": "Retail Price (USD or 'auto' from Cost Quote)",
                "type": "text",
                "default": "auto",
                "placeholder": "e.g., 24.99 or auto",
            },
            {
                "name": "sku",
                "label": "SKU (optional, auto-generated if blank)",
                "type": "text",
                "required": False,
                "placeholder": "e.g., OS-FENDER-BRACKET-PETG",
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
                "label": "Shopify Publish Mode",
                "type": "select",
                "options": ["draft", "active", "preview_only"],
                "default": "draft",
            },
            {
                "name": "inventory_qty",
                "label": "Inventory Quantity",
                "type": "number",
                "default": 1,
            },
            {
                "name": "inventory_action",
                "label": "Inventory Update Mode",
                "type": "select",
                "options": ["set", "adjust", "none"],
                "default": "set",
            },
            {
                "name": "what_it_fits",
                "label": "Compatibility / What It Fits",
                "type": "text",
                "required": False,
                "placeholder": "Model / assembly fitment",
            },
            {
                "name": "tags",
                "label": "Shopify Tags (comma-separated)",
                "type": "text",
                "default": "3d-printed, orbitscan",
                "placeholder": "3d-printed, custom-part, petg",
            },
            {
                "name": "anything_else",
                "label": "Product Description / Notes",
                "type": "textarea",
                "required": False,
                "placeholder": "Highlight strength, fitment, mounting hardware, or finish...",
            },
        ],
    }


def _to_extension_job_summary(job: Dict[str, Any]) -> Dict[str, Any]:
    stage_info = job.get("stage_summary") or {}
    shopify = job.get("shopify_sync") or {}
    listing = job.get("listing") or {}
    if not shopify:
        # Check disk receipt in local_drops if not hydrated by pipeline_bridge
        try:
            d = pipeline_bridge.settings.local_drops_dir / job["slug"]
            sp = d / ".shopify-sync.json"
            if sp.is_file():
                shopify = json.loads(sp.read_text(encoding="utf-8"))
            lp = d / "shopify_listing.json"
            if lp.is_file() and not listing:
                listing = json.loads(lp.read_text(encoding="utf-8"))
        except Exception:
            pass

    status = job.get("status") or "queued"
    stage = stage_info.get("label") or stage_info.get("stage") or status
    if shopify.get("synced"):
        status = "completed"
        st_lbl = "Active" if shopify.get("status") == "active" else "Draft"
        stage = f"Shopify {st_lbl} · ${shopify.get('price', '0.00')} (Qty {shopify.get('inventory_qty', 0)})"
    elif listing and status in ("queued", "ready_to_publish"):
        stage = f"Ready to Publish · ${listing.get('price', '0.00')} · SKU {listing.get('sku', '')}"

    outputs: Dict[str, Any] = {}
    if shopify.get("synced"):
        outputs = {
            "product_id": str(shopify.get("product_id") or ""),
            "sku": shopify.get("sku") or "",
            "price": str(shopify.get("price") or "0.00"),
            "status": shopify.get("status") or "draft",
            "inventory_qty": shopify.get("inventory_qty"),
            "admin_url": shopify.get("admin_url") or "",
            "storefront_url": shopify.get("storefront_url") or "",
            "listing_summary": (
                f"{shopify.get('title')} ({shopify.get('sku')}) — ${shopify.get('price')} "
                f"[{shopify.get('status')}] {shopify.get('admin_url')}"
            ),
        }
    elif listing:
        outputs = {
            "sku": listing.get("sku") or "",
            "price": str(listing.get("price") or "0.00"),
            "status": listing.get("status") or "draft",
            "inventory_qty": listing.get("inventory_qty"),
            "listing_summary": f"Preview ready: {listing.get('title')} ({listing.get('sku')}) — ${listing.get('price')}",
        }

    return {
        "job_id": job["slug"],
        "title": job.get("part_name") or listing.get("title") or job["slug"],
        "status": status,
        "stage": stage,
        "created_at": job.get("received_at"),
        "updated_at": job.get("updated_at"),
        "needs_reply": status == "need_help",
        "open_questions_count": int(job.get("open_questions_count") or 0),
        "external_url": shopify.get("admin_url") or shopify.get("storefront_url") or job.get("thread_link"),
        "storefront_url": shopify.get("storefront_url"),
        "admin_url": shopify.get("admin_url"),
        "shopify_synced": bool(shopify.get("synced")),
        "listing": listing or None,
        "shopify_sync": shopify or None,
        "outputs": outputs,
        "message": job.get("error") or outputs.get("listing_summary") or "",
    }


@app.get("/api/shopify/config")
async def api_get_shopify_config() -> Dict[str, Any]:
    return shopify_client.public_shopify_config()


@app.post("/api/shopify/config")
async def api_save_shopify_config(request: Request, payload: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    _require_loopback(request)
    try:
        saved = shopify_client.save_shopify_config(payload)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"ok": True, "config": saved}


@app.post("/api/shopify/test")
async def api_test_shopify_connection(
    request: Request,
    payload: Optional[Dict[str, Any]] = Body(default=None),
) -> Dict[str, Any]:
    _require_loopback(request)
    cfg = shopify_client.load_shopify_config()
    if isinstance(payload, dict) and (payload.get("store_domain") or payload.get("admin_token")):
        try:
            domain = (
                shopify_client.normalize_shop_domain(str(payload.get("store_domain")))
                if payload.get("store_domain")
                else cfg["store_domain"]
            )
            api_ver = shopify_client.normalize_api_version(
                str(payload.get("api_version") or cfg["api_version"])
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        token = str(payload.get("admin_token") or "").strip() or cfg["admin_token"]
        cfg = {
            **cfg,
            "store_domain": domain,
            "admin_token": token,
            "api_version": api_ver,
            "configured": bool(domain and token),
        }
    try:
        return await shopify_client.test_shopify_connection(cfg)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/api/shopify/publish/{job_id}")
async def api_publish_job_to_shopify(
    job_id: str,
    payload: Optional[Dict[str, Any]] = Body(default=None),
) -> Dict[str, Any]:
    drop_dir = _find_job_drop_dir(job_id)
    result = await _publish_drop_dir_to_shopify(drop_dir, overrides=payload)
    return {
        "ok": True,
        "job_id": drop_dir.name,
        "shopify_sync": result,
        "message": f"Shopify product {result['action']} (#{result['product_id']} · {result['status']}).",
    }


@app.post("/api/shopify/intake")
async def api_shopify_direct_intake(
    part: str = Form(...),
    price: str = Form("0.00"),
    sku: str = Form(""),
    material: str = Form("PETG"),
    shop_listing: str = Form("draft"),
    inventory_qty: int = Form(1),
    inventory_action: str = Form("set"),
    what_it_fits: str = Form(""),
    tags: str = Form("3d-printed, orbitscan"),
    notes: str = Form(""),
    publish_now: bool = Form(True),
    mesh_file: Optional[UploadFile] = File(default=None),
    photos: List[UploadFile] = File(default=[]),
) -> Dict[str, Any]:
    """Standalone part intake (mesh + product photos + pricing) with optional immediate Shopify publish."""
    part_name = part.strip()
    if not part_name:
        raise HTTPException(status_code=400, detail="Product title / part name is required.")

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

    if mesh_file and mesh_file.filename:
        raw_mesh = await security.read_upload_limited(mesh_file)
        mname = Path(mesh_file.filename).name
        if not mname.lower().endswith((".stl", ".obj", ".3mf", ".ply", ".glb", ".step", ".stp")):
            raise HTTPException(status_code=400, detail="Unsupported 3D model format.")
        dst = security.ensure_within_dir(scans_out, scans_out / mname)
        await asyncio.to_thread(dst.write_bytes, raw_mesh)
        staged_files.append(f"scans/{mname}")

    for p_idx, up in enumerate(photos):
        if not up or not up.filename:
            continue
        pname = Path(up.filename).name
        if Path(pname).suffix.lower() not in shopify_client.ALLOWED_IMAGE_EXTS:
            raise HTTPException(status_code=400, detail=f"Unsupported product image format: {pname}")
        raw_img = await security.read_upload_limited(up, max_bytes=shopify_client.MAX_SINGLE_IMAGE_BYTES)
        dst = security.ensure_within_dir(photos_out, photos_out / f"{p_idx + 1:02d}_{pname}")
        await asyncio.to_thread(dst.write_bytes, raw_img)
        staged_files.append(f"photos/{dst.name}")

    fields = {
        "part": part_name,
        "price": price,
        "sku": sku,
        "material": material,
        "shop_listing": shop_listing,
        "inventory_qty": inventory_qty,
        "inventory_action": inventory_action,
        "what_it_fits": what_it_fits,
        "tags": tags,
        "anything_else": notes,
    }
    listing = _build_listing_from_fields(part_name=part_name, fields=fields)
    notes_txt = pipeline_bridge.build_notes_text(fields)
    await asyncio.to_thread(pipeline_bridge.write_notes_atomic, drop_dir, notes_txt)
    staged_files.append("notes.txt")
    staged_files.extend(_write_shopify_receipt_files(drop_dir, listing, None))

    job_slug = drop_dir.name
    meta: Dict[str, Any] = {
        "slug": job_slug,
        "part_name": part_name,
        "status": "ready_to_publish",
        "kickoff_mode": "shopify_direct",
        "dry_run": False,
        "fields": fields,
        "listing": listing,
        "received_at": pipeline_bridge._now_iso(),
        "updated_at": pipeline_bridge._now_iso(),
        "staged_files": staged_files,
    }
    await asyncio.to_thread(pipeline_bridge._write_json_atomic, drop_dir / "_drop_meta.json", meta)
    pipeline_bridge._cache.invalidate()

    sync_result: Optional[Dict[str, Any]] = None
    cfg = shopify_client.load_shopify_config()
    should_publish = publish_now and listing.get("publish_intent") != "preview_only" and cfg.get("configured")
    if should_publish:
        sync_result = await _publish_drop_dir_to_shopify(drop_dir)
        meta["status"] = "completed"
        meta["shopify_sync"] = sync_result
        msg = f"Published '{part_name}' to Shopify ({sync_result['status']} · #{sync_result['product_id']})."
    elif publish_now and listing.get("publish_intent") != "preview_only" and not cfg.get("configured"):
        msg = f"Staged '{part_name}' (SKU {listing['sku']}). Connect your Shopify store above, then click Publish."
    else:
        msg = f"Staged preview for '{part_name}' (SKU {listing['sku']} · ${listing['price']})."

    return {
        "ok": True,
        "job_id": job_slug,
        "status": meta["status"],
        "message": msg,
        "shopify_sync": sync_result,
        "job": _to_extension_job_summary(meta),
    }


@app.post("/run")
async def extension_run(payload: Dict[str, Any] = Body(...)) -> Dict[str, Any]:
    """Accept an OrbitScan Studio extension or multi-step pipeline run request."""
    fields = payload.get("fields") if isinstance(payload.get("fields"), dict) else {}
    upstream = payload.get("upstream") if isinstance(payload.get("upstream"), dict) else None
    part_name = str(fields.get("part") or payload.get("session_name") or "Scanned Part").strip()
    kickoff_mode = str(fields.get("kickoff_mode") or "shopify_direct").strip().lower()
    if kickoff_mode not in ("dry_run", "instant", "nas_drop", "shopify_direct"):
        kickoff_mode = "shopify_direct"

    dims = payload.get("dimensions_mm") if isinstance(payload.get("dimensions_mm"), dict) else None
    auto_meas = ""
    if dims and all(k in dims for k in ("x", "y", "z")):
        auto_meas = f"Overall bounding box {dims['x']} x {dims['y']} x {dims['z']} mm (calibrated scan)"

    notes_fields = dict(fields)
    notes_fields.setdefault("part", part_name)
    notes_fields.setdefault("material", "PETG")
    notes_fields.setdefault("shop_listing", "draft")
    notes_fields.setdefault("price", "auto")
    notes_fields.setdefault("model", "opus")
    if auto_meas and not notes_fields.get("one_real_measurement_mm"):
        notes_fields["one_real_measurement_mm"] = auto_meas

    stl_b64 = payload.get("stl_base64")
    stl_name = Path(str(payload.get("stl_filename") or "part_mm.stl")).name
    if not stl_name.lower().endswith((".stl", ".obj", ".3mf", ".ply", ".glb", ".step", ".stp")):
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
    artifacts_out = drop_dir / "artifacts"
    scans_out.mkdir(parents=True, exist_ok=True)
    photos_out.mkdir(parents=True, exist_ok=True)
    artifacts_out.mkdir(parents=True, exist_ok=True)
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

    # Ingest forwarded upstream pipeline artifacts (images go to photos/ for Shopify upload!)
    for a_idx, art in enumerate(payload.get("artifacts_in") or []):
        if not isinstance(art, dict) or not art.get("base64"):
            continue
        aname = Path(str(art.get("name") or art.get("filename") or f"artifact_{a_idx + 1}.bin")).name
        if not aname or aname in (".", ".."):
            continue
        try:
            raw_art = base64.b64decode(art["base64"])
        except Exception:
            continue
        if len(raw_art) > max_bytes:
            continue
        target_dir = photos_out if Path(aname).suffix.lower() in shopify_client.ALLOWED_IMAGE_EXTS else artifacts_out
        art_dst = security.ensure_within_dir(target_dir, target_dir / aname)
        await asyncio.to_thread(art_dst.write_bytes, raw_art)
        staged_files.append(f"{target_dir.name}/{aname}")

    notes_txt = pipeline_bridge.build_notes_text(notes_fields)
    await asyncio.to_thread(pipeline_bridge.write_notes_atomic, drop_dir, notes_txt)
    staged_files.append("notes.txt")

    listing = _build_listing_from_fields(
        part_name=part_name,
        fields=notes_fields,
        dimensions_mm=dims,
        upstream=upstream,
    )
    staged_files.extend(_write_shopify_receipt_files(drop_dir, listing, None))

    job_slug = pipeline_bridge._slugify(drop_dir.name)
    meta: Dict[str, Any] = {
        "slug": job_slug,
        "part_name": part_name,
        "status": "queued",
        "kickoff_mode": kickoff_mode,
        "dry_run": kickoff_mode == "dry_run",
        "source_session_id": payload.get("session_id"),
        "model": notes_fields.get("model", "opus"),
        "dimensions_mm": dims,
        "fields": notes_fields,
        "listing": listing,
        "received_at": pipeline_bridge._now_iso(),
        "updated_at": pipeline_bridge._now_iso(),
        "staged_files": staged_files,
    }
    await asyncio.to_thread(pipeline_bridge._write_json_atomic, drop_dir / "_drop_meta.json", meta)
    pipeline_bridge._cache.invalidate()

    cfg = shopify_client.load_shopify_config()
    events_emitted: List[str] = ["shopify.preview_ready"]
    sync_result: Optional[Dict[str, Any]] = None

    if kickoff_mode in ("instant", "nas_drop"):
        pipeline_bridge._register_queued_slug(job_slug)
        msg = f"Staged {len(staged_files)} file(s) for '{part_name}' ({kickoff_mode})."
    elif kickoff_mode != "dry_run" and listing.get("publish_intent") != "preview_only" and cfg.get("configured"):
        sync_result = await _publish_drop_dir_to_shopify(drop_dir)
        meta["status"] = "completed"
        meta["shopify_sync"] = sync_result
        events_emitted = ["job.completed", "shopify.product_created"]
        if sync_result.get("inventory_synced"):
            events_emitted.append("shopify.inventory_updated")
        msg = (
            f"Published '{part_name}' to Shopify ({sync_result['action']} · {sync_result['status']} · "
            f"${sync_result['price']} · SKU {sync_result['sku']})."
        )
    else:
        if kickoff_mode != "dry_run" and listing.get("publish_intent") != "preview_only" and not cfg.get("configured"):
            meta["status"] = "ready_to_publish"
            await asyncio.to_thread(pipeline_bridge._write_json_atomic, drop_dir / "_drop_meta.json", meta)
            msg = (
                f"Staged '{part_name}' (SKU {listing['sku']} · ${listing['price']}). "
                f"Connect Shopify at http://127.0.0.1:{DEFAULT_PORT} to publish live."
            )
        else:
            msg = f"Staged {len(staged_files)} file(s) for '{part_name}' ({kickoff_mode})."

    summary = _to_extension_job_summary(meta)
    return {
        "ok": True,
        "job_id": job_slug,
        "status": summary["status"],
        "message": msg,
        "outputs": summary["outputs"],
        "events_emitted": events_emitted,
        "shopify_sync": sync_result,
        "job": summary,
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
    seen_rel: set[str] = set()
    for art in detail.get("deliverables") or []:
        rel = str(art.get("relpath") or "")
        if not rel or rel in seen_rel:
            continue
        seen_rel.add(rel)
        artifacts.append({
            "name": art.get("name") or Path(rel).name,
            "relpath": rel,
            "kind": art.get("category") or "file",
            "size_bytes": art.get("size_bytes"),
            "url": f"/jobs/{urllib.parse.quote(job_id)}/artifacts/{urllib.parse.quote(rel, safe='/')}",
        })

    # Include local Shopify receipt & listing JSON artifacts cleanly
    try:
        drop_dir = _find_job_drop_dir(job_id)
        for fname, kind in (("SHOPIFY_RECEIPT.txt", "report"), ("shopify_listing.json", "json")):
            fp = drop_dir / fname
            if fp.is_file() and fname not in seen_rel:
                seen_rel.add(fname)
                artifacts.append({
                    "name": fname,
                    "relpath": fname,
                    "kind": kind,
                    "size_bytes": fp.stat().st_size,
                    "url": f"/jobs/{urllib.parse.quote(job_id)}/artifacts/{urllib.parse.quote(fname, safe='/')}",
                })
    except HTTPException:
        pass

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
    msg = str(payload.get("message") or "").strip()
    decision = str(payload.get("decision") or "").strip().lower()
    if decision == "approve" or msg.lower() in ("publish", "publish now", "sync", "push to shopify"):
        drop_dir = _find_job_drop_dir(job_id)
        res = await _publish_drop_dir_to_shopify(drop_dir)
        return {
            "ok": True,
            "job_id": job_id,
            "message_sent": msg or decision,
            "result": res,
        }
    res = await pipeline_bridge.reply_to_pipeline_job(job_id, payload)
    return {
        "ok": True,
        "job_id": job_id,
        "message_sent": res.get("message_sent"),
        "result": res,
    }


@app.get("/jobs/{job_id}/artifacts/{name:path}")
async def extension_job_artifact(job_id: str, name: str) -> FileResponse:
    try:
        resp = await pipeline_bridge.serve_pipeline_artifact(job_id, name)
    except HTTPException:
        # Fallback for local_drops Shopify receipt files
        drop_dir = _find_job_drop_dir(job_id)
        clean_name = name.lstrip("/")
        if ".." in clean_name or "\\" in clean_name or "\x00" in clean_name:
            raise HTTPException(status_code=400, detail="Invalid artifact path") from None
        fp = security.ensure_within_dir(drop_dir, drop_dir / clean_name)
        if not fp.is_file():
            raise HTTPException(status_code=404, detail="Artifact not found") from None
        resp = FileResponse(fp)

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
    uvicorn.run(app, host=host, port=port, log_level="info", timeout_graceful_shutdown=2)


if __name__ == "__main__":
    main()

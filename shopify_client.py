# SPDX-License-Identifier: AGPL-3.0-or-later
"""Secure Shopify Admin API client and listing builder for orbitscan-shopify-extension.

Handles:
- Strict ``*.myshopify.com`` store domain validation (anti-SSRF).
- Masked local credential storage (``0600``) + environment variable configuration.
- Live connection & location discovery (``GET /admin/api/{ver}/shop.json``).
- Product creation, idempotent SKU updates, base64 image uploads, and inventory
  ``set`` / ``adjust`` synchronization.
"""

from __future__ import annotations

import base64
from datetime import datetime, timezone
import html
import json
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Sequence
import urllib.parse

import httpx

ROOT_DIR = Path(__file__).resolve().parent
CONFIG_PATH = ROOT_DIR / ".shopify_config.json"

DEFAULT_API_VERSION = "2025-01"
ALLOWED_IMAGE_EXTS = frozenset({".png", ".jpg", ".jpeg", ".webp"})
MAX_UPLOAD_IMAGES = 8
MAX_SINGLE_IMAGE_BYTES = 10 * 1024 * 1024

_DOMAIN_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.myshopify\.com$")
_API_VER_RE = re.compile(r"^\d{4}-\d{2}$")
_PRICE_RE = re.compile(r"\$?\s*(\d+(?:\.\d{1,2})?)")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def normalize_shop_domain(raw: str) -> str:
    """Validate and normalize a Shopify store domain strictly to ``<shop>.myshopify.com``."""
    val = str(raw or "").strip().lower()
    if not val:
        return ""
    if "://" in val:
        parsed = urllib.parse.urlparse(val)
        if parsed.scheme not in ("https", "http") or parsed.username or parsed.password:
            raise ValueError("Store domain must be a valid *.myshopify.com hostname (no credentials).")
        val = (parsed.hostname or "").strip().lower()
    else:
        val = val.split("/", 1)[0].strip().lower()
    if not val.endswith(".myshopify.com"):
        if "." not in val and re.match(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$", val):
            val = f"{val}.myshopify.com"
        else:
            raise ValueError("Store domain must end with '.myshopify.com' (e.g., my-shop.myshopify.com).")
    if not _DOMAIN_RE.match(val):
        raise ValueError("Invalid Shopify store domain. Use '<your-store>.myshopify.com'.")
    return val


def normalize_api_version(raw: str) -> str:
    val = str(raw or "").strip() or DEFAULT_API_VERSION
    if not _API_VER_RE.match(val):
        raise ValueError("Shopify API version must look like YYYY-MM (e.g., 2025-01).")
    return val


def mask_token(token: str) -> str:
    t = str(token or "").strip()
    if not t:
        return ""
    if len(t) <= 8:
        return "****"
    return f"{t[:6]}****{t[-4:]}"


def _read_config_file() -> Dict[str, Any]:
    if not CONFIG_PATH.is_file():
        return {}
    try:
        data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def load_shopify_config() -> Dict[str, Any]:
    """Load effective Shopify config (local 0600 file merged with env var fallbacks)."""
    file_cfg = _read_config_file()
    raw_domain = str(file_cfg.get("store_domain") or os.environ.get("SHOPIFY_STORE_DOMAIN") or "").strip()
    domain = ""
    if raw_domain:
        try:
            domain = normalize_shop_domain(raw_domain)
        except ValueError:
            domain = ""
    token = str(file_cfg.get("admin_token") or os.environ.get("SHOPIFY_ADMIN_TOKEN") or "").strip()
    raw_ver = str(file_cfg.get("api_version") or os.environ.get("SHOPIFY_API_VERSION") or DEFAULT_API_VERSION).strip()
    try:
        api_version = normalize_api_version(raw_ver)
    except ValueError:
        api_version = DEFAULT_API_VERSION
    vendor = str(
        file_cfg.get("default_vendor") or os.environ.get("SHOPIFY_DEFAULT_VENDOR") or "OrbitScan 3D"
    ).strip() or "OrbitScan 3D"
    location_id = str(
        file_cfg.get("default_location_id") or os.environ.get("SHOPIFY_DEFAULT_LOCATION_ID") or ""
    ).strip()
    return {
        "store_domain": domain,
        "admin_token": token,
        "api_version": api_version,
        "default_vendor": vendor,
        "default_location_id": location_id,
        "configured": bool(domain and token),
    }


def public_shopify_config(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Return UI-safe config payload with masked token (never exposes raw secret)."""
    c = cfg if cfg is not None else load_shopify_config()
    return {
        "store_domain": c.get("store_domain") or "",
        "api_version": c.get("api_version") or DEFAULT_API_VERSION,
        "default_vendor": c.get("default_vendor") or "OrbitScan 3D",
        "default_location_id": c.get("default_location_id") or "",
        "token_configured": bool(c.get("admin_token")),
        "token_masked": mask_token(str(c.get("admin_token") or "")),
        "configured": bool(c.get("configured")),
    }


def save_shopify_config(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Validate and atomically persist Shopify credentials to ``.shopify_config.json`` (0600)."""
    existing = _read_config_file()
    raw_domain = payload.get("store_domain")
    if raw_domain is not None:
        domain = normalize_shop_domain(str(raw_domain))
    else:
        domain = str(existing.get("store_domain") or "").strip()

    api_version = normalize_api_version(
        str(payload.get("api_version") or existing.get("api_version") or DEFAULT_API_VERSION)
    )
    vendor = str(
        payload.get("default_vendor")
        if payload.get("default_vendor") is not None
        else (existing.get("default_vendor") or "OrbitScan 3D")
    ).strip() or "OrbitScan 3D"
    location_id = str(
        payload.get("default_location_id")
        if payload.get("default_location_id") is not None
        else (existing.get("default_location_id") or "")
    ).strip()
    if location_id and not location_id.isdigit():
        raise ValueError("default_location_id must be numeric (or blank to auto-detect).")

    new_token = payload.get("admin_token")
    if payload.get("clear_token"):
        token = ""
    elif new_token is not None and str(new_token).strip():
        token = str(new_token).strip()
    else:
        token = str(existing.get("admin_token") or "").strip()

    # Clear stored token if store domain changed and caller didn't supply a new token
    old_domain = str(existing.get("store_domain") or "").strip().lower()
    if old_domain and domain and old_domain != domain and not (new_token and str(new_token).strip()):
        token = ""

    data = {
        "store_domain": domain,
        "admin_token": token,
        "api_version": api_version,
        "default_vendor": vendor,
        "default_location_id": location_id,
        "updated_at": _now_iso(),
    }
    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = CONFIG_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    tmp.replace(CONFIG_PATH)
    return public_shopify_config(load_shopify_config())


def parse_price_usd(raw_price: Any, upstream: Optional[Dict[str, Any]] = None) -> str:
    """Resolve a Shopify decimal price string (e.g. ``'24.99'``) from user input or upstream quote."""
    raw = str(raw_price or "").strip()
    if raw and raw.lower() not in ("auto", "you decide", "tbd"):
        m = _PRICE_RE.search(raw)
        if m:
            val = max(0.0, float(m.group(1)))
            return f"{val:.2f}"

    # Check upstream pipeline outputs (e.g. OrbitScan Cost Estimator extension)
    if isinstance(upstream, dict):
        outputs = upstream.get("outputs") if isinstance(upstream.get("outputs"), dict) else upstream
        for key in ("suggested_price_usd", "suggested_retail_usd", "retail_price_usd", "unit_price_usd", "unit_cost_usd", "price"):
            cand = outputs.get(key)
            if isinstance(cand, (int, float)) and cand > 0:
                return f"{float(cand):.2f}"
            if isinstance(cand, str):
                m = _PRICE_RE.search(cand)
                if m and float(m.group(1)) > 0:
                    return f"{float(m.group(1)):.2f}"
    return "0.00"


def generate_sku(part_name: str, material: str = "") -> str:
    """Build a deterministic, readable SKU like ``OS-FENDER-BRACKET-PETG``."""
    slug = re.sub(r"[^A-Za-z0-9]+", "-", str(part_name or "PART").upper()).strip("-")[:26] or "PART"
    mat = re.sub(r"[^A-Za-z0-9]+", "", str(material or "").upper())[:8]
    return f"OS-{slug}-{mat}" if mat else f"OS-{slug}"


def build_product_html(
    *,
    part_name: str,
    material: str = "",
    what_it_fits: str = "",
    dimensions_mm: Optional[Dict[str, Any]] = None,
    notes: str = "",
    upstream: Optional[Dict[str, Any]] = None,
) -> str:
    """Render clean, XSS-safe Shopify product description HTML."""
    blocks: List[str] = []
    if notes.strip():
        safe_notes = html.escape(notes.strip()).replace("\n", "<br>")
        blocks.append(f"<p>{safe_notes}</p>")
    else:
        blocks.append(
            f"<p>Precision reverse-engineered 3D printed replacement part: <strong>{html.escape(part_name)}</strong>.</p>"
        )

    specs: List[str] = []
    if what_it_fits.strip():
        specs.append(f"<li><strong>Compatibility / Fitment:</strong> {html.escape(what_it_fits.strip())}</li>")
    if material.strip():
        specs.append(f"<li><strong>Material:</strong> {html.escape(material.strip())}</li>")
    if isinstance(dimensions_mm, dict) and all(k in dimensions_mm for k in ("x", "y", "z")):
        try:
            dx = float(dimensions_mm["x"])
            dy = float(dimensions_mm["y"])
            dz = float(dimensions_mm["z"])
            specs.append(f"<li><strong>Dimensions:</strong> {dx:.1f} &times; {dy:.1f} &times; {dz:.1f} mm</li>")
        except (TypeError, ValueError):
            pass
    if isinstance(upstream, dict):
        outputs = upstream.get("outputs") if isinstance(upstream.get("outputs"), dict) else {}
        if outputs.get("dfm_grade"):
            specs.append(f"<li><strong>DFM Verification:</strong> {html.escape(str(outputs['dfm_grade']))}</li>")
        if outputs.get("batch_summary"):
            specs.append(f"<li><strong>Production Notes:</strong> {html.escape(str(outputs['batch_summary']))}</li>")

    if specs:
        blocks.append("<ul>" + "".join(specs) + "</ul>")
    return "\n".join(blocks)


def _headers(token: str) -> Dict[str, str]:
    return {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }


def _api_base(cfg: Dict[str, Any]) -> str:
    domain = normalize_shop_domain(str(cfg.get("store_domain") or ""))
    ver = normalize_api_version(str(cfg.get("api_version") or DEFAULT_API_VERSION))
    if not domain:
        raise ValueError("Shopify store domain is not configured.")
    return f"https://{domain}/admin/api/{ver}"


async def test_shopify_connection(cfg: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Verify Shopify Admin API credentials and return shop details + inventory locations."""
    c = cfg if cfg is not None else load_shopify_config()
    if not c.get("configured"):
        raise ValueError("Configure your Shopify store domain (*.myshopify.com) and Admin API access token first.")
    base = _api_base(c)
    hdrs = _headers(str(c["admin_token"]))
    async with httpx.AsyncClient(timeout=15.0) as client:
        shop_resp = await client.get(f"{base}/shop.json", headers=hdrs)
        if shop_resp.status_code == 401:
            raise ValueError("Shopify rejected the Admin API token (HTTP 401). Check your shpat_ token and app scopes.")
        if shop_resp.status_code == 404:
            raise ValueError("Shopify store or API version not found (HTTP 404). Verify your *.myshopify.com domain.")
        if shop_resp.status_code >= 400:
            raise ValueError(f"Shopify API error HTTP {shop_resp.status_code}: {shop_resp.text[:200]}")
        shop = (shop_resp.json() or {}).get("shop") or {}

        locations: List[Dict[str, Any]] = []
        try:
            loc_resp = await client.get(f"{base}/locations.json", headers=hdrs)
            if loc_resp.status_code == 200:
                for loc in (loc_resp.json() or {}).get("locations") or []:
                    if loc.get("active", True):
                        locations.append({
                            "id": str(loc.get("id")),
                            "name": str(loc.get("name") or "Primary Location"),
                        })
        except Exception:
            pass

    return {
        "ok": True,
        "shop_name": shop.get("name") or c["store_domain"],
        "myshopify_domain": shop.get("myshopify_domain") or c["store_domain"],
        "primary_domain": shop.get("domain") or c["store_domain"],
        "currency": shop.get("currency") or "USD",
        "plan_name": shop.get("plan_display_name") or shop.get("plan_name") or "",
        "locations": locations,
    }


async def _find_product_by_sku(
    client: httpx.AsyncClient,
    base: str,
    hdrs: Dict[str, str],
    sku: str,
) -> Optional[Dict[str, Any]]:
    """Look up an existing Shopify product/variant by exact SKU via Admin GraphQL."""
    if not sku:
        return None
    escaped_sku = sku.replace("\\", "\\\\").replace('"', '\\"')
    query = """
    query($q: String!) {
      productVariants(first: 1, query: $q) {
        edges {
          node {
            legacyResourceId
            sku
            inventoryItem { legacyResourceId }
            product { legacyResourceId handle title status }
          }
        }
      }
    }
    """
    try:
        resp = await client.post(
            f"{base}/graphql.json",
            headers=hdrs,
            json={"query": query, "variables": {"q": f'sku:"{escaped_sku}"'}},
        )
        if resp.status_code != 200:
            return None
        edges = (((resp.json() or {}).get("data") or {}).get("productVariants") or {}).get("edges") or []
        if not edges:
            return None
        node = edges[0].get("node") or {}
        if str(node.get("sku") or "").strip().lower() != sku.strip().lower():
            return None
        prod = node.get("product") or {}
        inv = node.get("inventoryItem") or {}
        if not prod.get("legacyResourceId"):
            return None
        return {
            "product_id": int(prod["legacyResourceId"]),
            "variant_id": int(node["legacyResourceId"]) if node.get("legacyResourceId") else None,
            "inventory_item_id": int(inv["legacyResourceId"]) if inv.get("legacyResourceId") else None,
            "handle": prod.get("handle") or "",
        }
    except Exception:
        return None


async def _resolve_location_id(
    client: httpx.AsyncClient,
    base: str,
    hdrs: Dict[str, str],
    configured_location_id: str,
) -> Optional[int]:
    if configured_location_id and configured_location_id.isdigit():
        return int(configured_location_id)
    try:
        resp = await client.get(f"{base}/locations.json", headers=hdrs)
        if resp.status_code == 200:
            locs = (resp.json() or {}).get("locations") or []
            active = [loc for loc in locs if loc.get("active", True)]
            pick = active[0] if active else (locs[0] if locs else None)
            if pick and pick.get("id"):
                return int(pick["id"])
    except Exception:
        pass
    return None


def _encode_product_images(image_paths: Sequence[Path]) -> List[Dict[str, str]]:
    encoded: List[Dict[str, str]] = []
    for p in image_paths:
        if len(encoded) >= MAX_UPLOAD_IMAGES:
            break
        if not p.is_file() or p.suffix.lower() not in ALLOWED_IMAGE_EXTS:
            continue
        raw = p.read_bytes()
        if not raw or len(raw) > MAX_SINGLE_IMAGE_BYTES:
            continue
        encoded.append({
            "attachment": base64.b64encode(raw).decode("ascii"),
            "filename": p.name,
        })
    return encoded


async def publish_part_to_shopify(
    cfg: Dict[str, Any],
    *,
    title: str,
    body_html: str,
    price: str,
    sku: str,
    status: str = "draft",
    vendor: Optional[str] = None,
    product_type: str = "3D Printed Part",
    tags: Optional[List[str]] = None,
    inventory_qty: int = 1,
    inventory_action: str = "set",
    weight_grams: Optional[float] = None,
    image_paths: Sequence[Path] = (),
    existing_product_id: Optional[int] = None,
) -> Dict[str, Any]:
    """Create or update a Shopify product, upload images, and sync inventory."""
    if not cfg.get("configured"):
        raise ValueError("Shopify credentials are not configured.")

    base = _api_base(cfg)
    domain = normalize_shop_domain(str(cfg["store_domain"]))
    hdrs = _headers(str(cfg["admin_token"]))
    clean_status = "active" if str(status or "").strip().lower() in ("active", "yes", "live", "publish") else "draft"
    clean_inv_action = str(inventory_action or "set").strip().lower()
    if clean_inv_action not in ("set", "adjust", "none"):
        clean_inv_action = "set"
    qty = max(0, int(inventory_qty))
    eff_vendor = str(vendor or cfg.get("default_vendor") or "OrbitScan 3D").strip() or "OrbitScan 3D"
    tag_list = [str(t).strip() for t in (tags or []) if str(t).strip()]
    encoded_images = _encode_product_images(image_paths)

    variant_payload: Dict[str, Any] = {
        "price": str(price),
        "sku": sku,
        "inventory_management": "shopify" if clean_inv_action != "none" else None,
        "requires_shipping": True,
    }
    if weight_grams is not None and weight_grams > 0:
        variant_payload["grams"] = int(round(weight_grams))
    variant_payload = {k: v for k, v in variant_payload.items() if v is not None}

    async with httpx.AsyncClient(timeout=30.0) as client:
        found: Optional[Dict[str, Any]] = None
        if existing_product_id:
            found = {"product_id": int(existing_product_id)}
        elif sku:
            found = await _find_product_by_sku(client, base, hdrs, sku)

        action = "created"
        if found and found.get("product_id"):
            pid = int(found["product_id"])
            update_body: Dict[str, Any] = {
                "product": {
                    "id": pid,
                    "title": title,
                    "body_html": body_html,
                    "vendor": eff_vendor,
                    "product_type": product_type,
                    "status": clean_status,
                    "tags": ", ".join(tag_list),
                }
            }
            if found.get("variant_id"):
                update_body["product"]["variants"] = [{"id": found["variant_id"], **variant_payload}]
            resp = await client.put(f"{base}/products/{pid}.json", headers=hdrs, json=update_body)
            if resp.status_code == 404:
                found = None
            elif resp.status_code >= 400:
                raise ValueError(f"Shopify product update failed (HTTP {resp.status_code}): {resp.text[:240]}")
            else:
                product = (resp.json() or {}).get("product") or {}
                action = "updated"
                # Upload new images if product currently has none
                if encoded_images and not (product.get("images") or []):
                    for img in encoded_images:
                        await client.post(
                            f"{base}/products/{pid}/images.json",
                            headers=hdrs,
                            json={"image": img},
                        )

        if not found:
            create_body: Dict[str, Any] = {
                "product": {
                    "title": title,
                    "body_html": body_html,
                    "vendor": eff_vendor,
                    "product_type": product_type,
                    "status": clean_status,
                    "tags": ", ".join(tag_list),
                    "variants": [variant_payload],
                }
            }
            if encoded_images:
                create_body["product"]["images"] = encoded_images
            resp = await client.post(f"{base}/products.json", headers=hdrs, json=create_body)
            if resp.status_code >= 400:
                raise ValueError(f"Shopify product creation failed (HTTP {resp.status_code}): {resp.text[:240]}")
            product = (resp.json() or {}).get("product") or {}
            action = "created"

        product_id = int(product["id"])
        variants = product.get("variants") or []
        primary_variant = variants[0] if variants else {}
        variant_id = int(primary_variant["id"]) if primary_variant.get("id") else None
        inventory_item_id = (
            int(primary_variant["inventory_item_id"]) if primary_variant.get("inventory_item_id") else None
        )
        handle = str(product.get("handle") or "")

        inventory_synced = False
        inventory_note = "not_tracked"
        location_id: Optional[int] = None
        if clean_inv_action != "none" and inventory_item_id is not None:
            location_id = await _resolve_location_id(client, base, hdrs, str(cfg.get("default_location_id") or ""))
            if location_id is not None:
                if clean_inv_action == "adjust":
                    inv_resp = await client.post(
                        f"{base}/inventory_levels/adjust.json",
                        headers=hdrs,
                        json={
                            "location_id": location_id,
                            "inventory_item_id": inventory_item_id,
                            "available_adjustment": qty,
                        },
                    )
                    inventory_note = f"adjusted +{qty}"
                else:
                    inv_resp = await client.post(
                        f"{base}/inventory_levels/set.json",
                        headers=hdrs,
                        json={
                            "location_id": location_id,
                            "inventory_item_id": inventory_item_id,
                            "available": qty,
                        },
                    )
                    inventory_note = f"set to {qty}"
                if inv_resp.status_code < 400:
                    inventory_synced = True
                else:
                    inventory_note = f"inventory_error_http_{inv_resp.status_code}"
            else:
                inventory_note = "no_location_found"

    return {
        "synced": True,
        "action": action,
        "product_id": product_id,
        "variant_id": variant_id,
        "inventory_item_id": inventory_item_id,
        "location_id": location_id,
        "handle": handle,
        "title": product.get("title") or title,
        "sku": sku,
        "price": str(price),
        "status": product.get("status") or clean_status,
        "inventory_qty": qty,
        "inventory_action": clean_inv_action,
        "inventory_synced": inventory_synced,
        "inventory_note": inventory_note,
        "images_uploaded": len(encoded_images),
        "admin_url": f"https://{domain}/admin/products/{product_id}",
        "storefront_url": f"https://{domain}/products/{handle}" if handle else f"https://{domain}/admin/products/{product_id}",
        "synced_at": _now_iso(),
    }

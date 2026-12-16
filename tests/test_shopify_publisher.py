# SPDX-License-Identifier: AGPL-3.0-or-later
"""Unit, security, and end-to-end API tests for Shopify Storefront Publisher."""

from __future__ import annotations

import base64
from pathlib import Path
import sys
from typing import Any, Dict, List

from fastapi.testclient import TestClient
import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pipeline_bridge as pb
import server as ext_server
import shopify_client as sc


@pytest.fixture
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    scans_dir = tmp_path / "scans"
    scans_dir.mkdir(parents=True, exist_ok=True)
    new_settings = pb.PipelineSettings(
        scans_dir=scans_dir,
        workspace_dir=tmp_path / "ws",
        state_path=tmp_path / "state.json",
        nas_mount=tmp_path / "nas",
        nas_inbox_dir=tmp_path / "nas" / "inbox",
        shopify_dir=tmp_path / "shop",
        t3_bin=tmp_path / "t3",
    )
    monkeypatch.setattr(pb, "settings", new_settings)
    monkeypatch.setattr(sc, "CONFIG_PATH", tmp_path / ".shopify_config.json")
    for var in (
        "SHOPIFY_STORE_DOMAIN",
        "SHOPIFY_ADMIN_TOKEN",
        "SHOPIFY_API_VERSION",
        "SHOPIFY_DEFAULT_VENDOR",
        "SHOPIFY_DEFAULT_LOCATION_ID",
    ):
        monkeypatch.delenv(var, raising=False)
    pb._cache.invalidate()
    return tmp_path


def test_domain_validation_blocks_ssrf() -> None:
    assert sc.normalize_shop_domain("demo-shop") == "demo-shop.myshopify.com"
    assert sc.normalize_shop_domain("https://Demo-Shop.myshopify.com/admin") == "demo-shop.myshopify.com"
    for bad in (
        "169.254.169.254",
        "evil.example.com",
        "http://127.0.0.1:8000",
        "https://user:pass@demo-shop.myshopify.com",
        "myshopify.com",
    ):
        with pytest.raises(ValueError):
            sc.normalize_shop_domain(bad)


def test_html_builder_escapes_xss_and_parses_upstream_quote() -> None:
    price = sc.parse_price_usd("auto", upstream={"outputs": {"suggested_price_usd": 19.5}})
    assert price == "19.50"
    assert sc.parse_price_usd("$34.95") == "34.95"

    body_no_notes = sc.build_product_html(part_name='<script>alert("x")</script> Bracket')
    assert "<script>" not in body_no_notes
    assert "&lt;script&gt;" in body_no_notes

    body = sc.build_product_html(
        part_name="Bracket",
        material="PETG-CF",
        what_it_fits="<b>Frame</b>",
        dimensions_mm={"x": 45.2, "y": 22.0, "z": 12.5},
        notes="<img src=x onerror=alert(1)>\nLine 2",
        upstream={"outputs": {"dfm_grade": "PASS"}},
    )
    assert "<img " not in body
    assert "&lt;b&gt;Frame&lt;/b&gt;" in body
    assert "45.2 &times; 22.0 &times; 12.5 mm" in body
    assert "DFM Verification" in body


def test_config_storage_masks_token_and_clears_on_domain_change(isolated_env: Path) -> None:
    with TestClient(ext_server.app) as client:
        r0 = client.get("/api/shopify/config")
        assert r0.status_code == 200
        assert r0.json()["configured"] is False

        fake_token = "shpat_" + "demo_only_12345678"
        r1 = client.post(
            "/api/shopify/config",
            json={
                "store_domain": "orbit-demo.myshopify.com",
                "admin_token": fake_token,
                "default_vendor": "Orbit Parts Co",
            },
        )
        assert r1.status_code == 200
        cfg = r1.json()["config"]
        assert cfg["configured"] is True
        assert cfg["store_domain"] == "orbit-demo.myshopify.com"
        assert cfg["token_configured"] is True
        assert "demo_only" not in cfg["token_masked"]
        assert "admin_token" not in cfg

        # Changing store domain without supplying a new token clears the old token
        r2 = client.post(
            "/api/shopify/config",
            json={"store_domain": "other-shop.myshopify.com"},
        )
        assert r2.status_code == 200
        assert r2.json()["config"]["token_configured"] is False
        assert r2.json()["config"]["configured"] is False

        # Bad domain rejected with 400
        r_bad = client.post("/api/shopify/config", json={"store_domain": "169.254.169.254"})
        assert r_bad.status_code == 400


def _install_mock_shopify_transport(monkeypatch: pytest.MonkeyPatch, calls: List[Dict[str, Any]]) -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        body = request.content.decode("utf-8") if request.content else ""
        calls.append({"method": request.method, "url": str(request.url), "body": body})
        path = request.url.path
        if path.endswith("/shop.json"):
            return httpx.Response(
                200,
                json={
                    "shop": {
                        "name": "Orbit Test Shop",
                        "myshopify_domain": "orbit-demo.myshopify.com",
                        "domain": "orbit-demo.myshopify.com",
                        "currency": "USD",
                    }
                },
            )
        if path.endswith("/locations.json"):
            return httpx.Response(
                200,
                json={"locations": [{"id": 777001, "name": "Main Workshop", "active": True}]},
            )
        if path.endswith("/graphql.json"):
            return httpx.Response(200, json={"data": {"productVariants": {"edges": []}}})
        if path.endswith("/products.json") and request.method == "POST":
            return httpx.Response(
                201,
                json={
                    "product": {
                        "id": 99001122,
                        "title": "Fender Bracket",
                        "handle": "fender-bracket",
                        "status": "draft",
                        "variants": [{"id": 880011, "inventory_item_id": 660011, "sku": "OS-FENDER-BRACKET-PETG"}],
                        "images": [{"id": 550011}],
                    }
                },
            )
        if path.endswith("/products/99001122.json") and request.method == "PUT":
            return httpx.Response(
                200,
                json={
                    "product": {
                        "id": 99001122,
                        "title": "Fender Bracket",
                        "handle": "fender-bracket",
                        "status": "active",
                        "variants": [{"id": 880011, "inventory_item_id": 660011, "sku": "OS-FENDER-BRACKET-PETG"}],
                        "images": [{"id": 550011}],
                    }
                },
            )
        if path.endswith("/inventory_levels/set.json") or path.endswith("/inventory_levels/adjust.json"):
            return httpx.Response(200, json={"inventory_level": {"available": 10}})
        return httpx.Response(404, json={"error": f"Unhandled path {path}"})

    orig_async_client = httpx.AsyncClient

    def _patched_async_client(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(_handler)
        return orig_async_client(*args, **kwargs)

    monkeypatch.setattr(sc.httpx, "AsyncClient", _patched_async_client)


def test_end_to_end_pipeline_run_and_direct_intake_publish_to_shopify(
    isolated_env: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: List[Dict[str, Any]] = []
    _install_mock_shopify_transport(monkeypatch, calls)

    # 1x1 valid PNG bytes
    tiny_png = base64.b64decode(
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+X2dIAAAAASUVORK5CYII="
    )

    with TestClient(ext_server.app) as client:
        # Save credentials & test connection
        client.post(
            "/api/shopify/config",
            json={"store_domain": "orbit-demo.myshopify.com", "admin_token": "shpat_live_test_token"},
        )
        t_res = client.post("/api/shopify/test", json={})
        assert t_res.status_code == 200
        assert t_res.json()["shop_name"] == "Orbit Test Shop"
        assert t_res.json()["locations"][0]["id"] == "777001"

        # Simulate OrbitScan Studio multi-step pipeline run with Cost Estimator upstream quote + studio PNG artifact
        stl_b64 = base64.b64encode(b"solid part\nendsolid part\n").decode("ascii")
        png_b64 = base64.b64encode(tiny_png).decode("ascii")
        run_res = client.post(
            "/run",
            json={
                "session_id": "scan_123",
                "session_name": "Fender Bracket",
                "stl_filename": "rebuilt_cad_mm.stl",
                "stl_base64": stl_b64,
                "dimensions_mm": {"x": 64.0, "y": 32.0, "z": 18.0},
                "upstream": {
                    "outputs": {
                        "suggested_price_usd": 29.99,
                        "mass_grams": 42.5,
                        "batch_qty": 10,
                    }
                },
                "artifacts_in": [{"name": "studio_render.png", "base64": png_b64}],
                "fields": {
                    "part": "Fender Bracket",
                    "material": "PETG",
                    "price": "auto",
                    "shop_listing": "draft",
                    "inventory_action": "set",
                },
            },
        )
        assert run_res.status_code == 200, run_res.text
        rj = run_res.json()
        assert rj["ok"] is True
        assert rj["status"] == "completed"
        assert rj["shopify_sync"]["product_id"] == 99001122
        assert rj["shopify_sync"]["price"] == "29.99"
        assert rj["shopify_sync"]["inventory_qty"] == 10
        assert rj["shopify_sync"]["images_uploaded"] == 1
        assert rj["outputs"]["admin_url"] == "https://orbit-demo.myshopify.com/admin/products/99001122"
        assert "shopify.product_created" in rj["events_emitted"]

        # Verify receipt artifact is downloadable
        rec = client.get(f"/jobs/{rj['job_id']}/artifacts/SHOPIFY_RECEIPT.txt")
        assert rec.status_code == 200
        assert "99001122" in rec.text

        # Republish with inventory_action=adjust & active status -> hits PUT update + adjust.json!
        upd = client.post(
            f"/api/shopify/publish/{rj['job_id']}",
            json={"status": "active", "inventory_qty": 4, "inventory_action": "adjust"},
        )
        assert upd.status_code == 200
        assert upd.json()["shopify_sync"]["action"] == "updated"
        assert upd.json()["shopify_sync"]["inventory_note"] == "adjusted +4"
        assert any(c["url"].endswith("/inventory_levels/adjust.json") for c in calls)

        # Standalone multipart intake (mesh + photo)
        m_res = client.post(
            "/api/shopify/intake",
            data={
                "part": "Standalone Handlebar Clip",
                "price": "14.50",
                "material": "ASA",
                "shop_listing": "preview_only",
                "inventory_qty": "3",
                "publish_now": "false",
            },
            files=[
                ("mesh_file", ("clip.stl", b"solid c\nendsolid c\n", "model/stl")),
                ("photos", ("hero.png", tiny_png, "image/png")),
            ],
        )
        assert m_res.status_code == 200
        mj = m_res.json()
        assert mj["ok"] is True
        assert mj["shopify_sync"] is None
        assert mj["job"]["listing"]["price"] == "14.50"

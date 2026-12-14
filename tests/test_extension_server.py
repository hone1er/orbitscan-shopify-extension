# SPDX-License-Identifier: AGPL-3.0-or-later
"""Standalone extension contract tests for orbitscan-shopify-extension/server.py."""

from __future__ import annotations

import base64
from pathlib import Path
import sys

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pipeline_bridge as pb
import server as ext_server


def test_extension_manifest_run_jobs_and_standalone_ui(tmp_path: Path, monkeypatch):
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
    pb._cache.invalidate()

    with TestClient(ext_server.app) as client:
        ui = client.get("/")
        assert ui.status_code == 200 and "OrbitScan Shopify" in ui.text

        man = client.get("/manifest.json")
        assert man.status_code == 200
        m = man.json()
        assert m["id"] == "shopify-pipeline"
        assert m["supports_reply"] is True
        assert any(f["name"] == "part" for f in m["fields"])

        stl_b64 = base64.b64encode(b"solid box\nendsolid box\n").decode("ascii")
        run_res = client.post(
            "/run",
            json={
                "session_id": "scan_demo",
                "session_name": "Demo Bracket",
                "stl_filename": "print_ready_cad_mm.stl",
                "stl_base64": stl_b64,
                "dimensions_mm": {"x": 42.0, "y": 24.0, "z": 12.0},
                "fields": {"part": "Demo Bracket", "material": "PETG", "kickoff_mode": "dry_run"},
            },
        )
        assert run_res.status_code == 200
        rj = run_res.json()
        assert rj["ok"] is True
        job_id = rj["job_id"]

        jobs = client.get("/jobs").json()
        assert any(j["job_id"] == job_id for j in jobs["jobs"])

        det = client.get(f"/jobs/{job_id}")
        assert det.status_code == 200
        assert det.json()["job_id"] == job_id
        assert "42.0 x 24.0 x 12.0 mm" in (det.json().get("notes_txt") or "")

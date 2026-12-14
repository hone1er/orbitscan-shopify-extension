# SPDX-License-Identifier: AGPL-3.0-or-later
"""Comprehensive unit & TestClient tests for backend/pipeline_bridge.py.

All external tools (`t3`, `bin/meshkit`, `inbox_watch.py`) and host paths
(NAS inbox, Shopify Products, meshkit-inbox state.json, workspace) are isolated
to `tmp_path` and mocked so tests NEVER launch real T3 threads or touch real host state.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pipeline_bridge as pb


@pytest.fixture()
def isolated_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Dict[str, Any]:
    """Create a completely isolated sandbox for PipelineSettings, caches, and FastAPI TestClient."""
    scans_dir = tmp_path / "scans"
    workspace_dir = tmp_path / "pipeline_ws"
    state_path = tmp_path / "app_support" / "meshkit-inbox" / "state.json"
    nas_mount = tmp_path / "Volumes" / "TEST_NAS"
    nas_inbox = nas_mount / "3D Inbox"
    shopify_dir = tmp_path / "Products"
    t3_bin = tmp_path / "bin" / "t3"
    meshkit_bin = workspace_dir / "bin" / "meshkit"
    inbox_watch_py = workspace_dir / "tools" / "inbox" / "inbox_watch.py"

    for d in (scans_dir, workspace_dir / "runs", state_path.parent, nas_inbox, shopify_dir, t3_bin.parent, meshkit_bin.parent, inbox_watch_py.parent):
        d.mkdir(parents=True, exist_ok=True)

    # Create stub executable files so existence checks pass in tests
    t3_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    t3_bin.chmod(0o755)
    meshkit_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    meshkit_bin.chmod(0o755)
    inbox_watch_py.write_text("# stub\n", encoding="utf-8")

    sandbox_settings = pb.PipelineSettings(
        scans_dir=scans_dir,
        workspace_dir=workspace_dir,
        state_path=state_path,
        nas_mount=nas_mount,
        nas_inbox_dir=nas_inbox,
        shopify_dir=shopify_dir,
        t3_bin=t3_bin,
        workflow_thread_id="demo-workflow-thread-001",
    )
    monkeypatch.setattr(pb, "settings", sandbox_settings)
    pb._cache.invalidate()
    pb._inbox_watch_cache.clear()

    # Default: NAS not mounted unless test enables it
    nas_state = {"mounted": False}
    monkeypatch.setattr(pb, "_is_nas_mounted", lambda: nas_state["mounted"])

    # Default subprocess mock records every invocation and returns safe JSON
    calls: List[Dict[str, Any]] = []
    subproc_handlers: Dict[str, Any] = {}

    async def fake_run_subprocess(
        cmd: List[str],
        timeout_s: float = 5.0,
        cwd: Optional[Path] = None,
        input_text: Optional[str] = None,
    ) -> Tuple[int, str, str]:
        calls.append({"cmd": list(cmd), "timeout_s": timeout_s, "cwd": str(cwd) if cwd else None, "input_text": input_text})
        joined = " ".join(str(c) for c in cmd)
        for key, fn in subproc_handlers.items():
            if key in joined:
                return fn(cmd, input_text)
        if "thread list" in joined:
            return (0, "[]", "")
        if "thread show" in joined:
            return (
                0,
                json.dumps({
                    "thread": {
                        "threadId": cmd[3],
                        "title": "New part: test",
                        "status": "completed",
                        "link": f"https://agent.example.invalid/threads/demo/{cmd[3]}",
                        "model": "claude-opus-5-5",
                        "providerInstanceId": "claudeAgent",
                        "runCount": 2,
                        "settled": False,
                        "blockedOnThreadWait": False,
                        "pendingBackgroundTasks": [],
                        "createdAt": "2026-12-12T10:00:00Z",
                        "updatedAt": "2026-12-12T10:15:00Z",
                    },
                    "messages": [
                        {"role": "assistant", "runId": "r1", "text": "Please confirm wall thickness."},
                    ],
                }),
                "",
            )
        if "thread send" in joined:
            return (0, json.dumps({"ok": True, "threadId": cmd[3], "queued": True}), "")
        if "ledger_status" in joined:
            return (
                0,
                json.dumps({
                    "run_dir": cmd[2],
                    "iteration_count": 3,
                    "latest_version": "v3",
                    "latest_qa_passed": True,
                    "latest_review": {"reviewer": "rev_1", "verdict": "pass"},
                    "latest_checks": [{"tool": "qa_preflight", "passed": True}],
                }),
                "",
            )
        if "verify_bundle" in joined:
            return (
                0,
                json.dumps({
                    "ok": True,
                    "passed": True,
                    "output_dir": cmd[2],
                    "prefix": "Demo Part",
                    "missing": [],
                    "blocking": [],
                    "warnings": [],
                    "found": {"mesh": f"{cmd[2]}/Demo Part.3mf"},
                }),
                "",
            )
        return (0, "{}", "")

    monkeypatch.setattr(pb, "_run_subprocess_async", fake_run_subprocess)

    app = FastAPI()
    app.include_router(pb.router)
    client = TestClient(app)

    return {
        "client": client,
        "settings": sandbox_settings,
        "nas_state": nas_state,
        "calls": calls,
        "subproc_handlers": subproc_handlers,
        "tmp_path": tmp_path,
    }


def _create_mock_session(
    scans_dir: Path,
    session_id: str = "scan_20261212_120000_abc123",
    name: str = "Moped Carb Bracket",
    meshes: Tuple[str, ...] = ("calibrated_part_mm.stl", "calibrated_part_mm.obj"),
    frame_count: int = 12,
    calibrated: bool = True,
    dims: Optional[Dict[str, float]] = None,
) -> Path:
    sdir = scans_dir / session_id
    (sdir / "frames").mkdir(parents=True, exist_ok=True)
    (sdir / "thumbs").mkdir(parents=True, exist_ok=True)
    (sdir / "output").mkdir(parents=True, exist_ok=True)

    for m in meshes:
        (sdir / "output" / m).write_bytes(b"solid test\nendsolid test\n")
    if "calibrated_part_mm.obj" in meshes:
        (sdir / "output" / "calibrated_part_mm.mtl").write_text("newmtl m0\n", encoding="utf-8")

    frames = []
    for idx in range(frame_count):
        fname = f"cam_a_frame_{idx:02d}.jpg"
        (sdir / "frames" / fname).write_bytes(b"\xff\xd8\xff\xe0" + bytes([idx]) * 32)
        is_reject = idx in (0, 1)  # First two are blurry rejects even if sharpness bumped
        sharp = 100.0 + idx * 50.0 if not is_reject else 9999.0
        frames.append({
            "id": f"f_{idx:02d}",
            "filename": fname,
            "thumb_url": f"/api/sessions/{session_id}/thumbs/{fname}",
            "analysis": {
                "verdict": "reject" if is_reject else "pass",
                "quality_score": 20 if is_reject else 60 + idx,
                "quality": {
                    "sharpness_center": sharp,
                    "sharpness_global": sharp * 0.9,
                },
            },
        })

    metrology = None
    if dims is not None or meshes:
        metrology = {
            "calibrated": calibrated,
            "rms_error_mm": 0.14 if calibrated else None,
            "dimensions_mm": dims or {"x": 85.4, "y": 42.1, "z": 18.7},
        }

    session_data = {
        "id": session_id,
        "name": name,
        "created_at": "2026-12-12T12:00:00",
        "mat_preset": "standard",
        "frames": frames,
        "metrology": metrology,
    }
    (sdir / "session.json").write_text(json.dumps(session_data, indent=2), encoding="utf-8")
    return sdir


# ---------------------------------------------------------------------------
# 1. Config & Concurrency
# ---------------------------------------------------------------------------

def test_config_availability_models_materials_and_concurrency(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    cfg_settings: pb.PipelineSettings = isolated_env["settings"]

    resp = client.get("/api/pipeline/config")
    assert resp.status_code == 200
    data = resp.json()

    assert data["workspace_exists"] is True
    assert data["t3_cli_exists"] is True
    assert data["meshkit_exists"] is True
    assert data["nas_inbox_mounted"] is False
    assert data["shopify_dir_exists"] is True
    assert data["supported_models"] == ["opus", "sonnet", "fable", "neon", "carbon", "hydrogen"]
    assert data["materials"] == ["PETG", "PETG-CF", "ASA", "PLA", "TPU", "PPS-CF", "you decide"]
    assert data["concurrency"]["busy"] is False
    assert data["concurrency"]["max_concurrent_builds"] == 1

    # Simulate an active tracked thread in state.json + running in t3 thread list
    cfg_settings.state_path.write_text(
        json.dumps({"snapshots": {}, "threads": {"mcp:active-1": {"slug": "active_part", "folder": "/tmp/x"}}}),
        encoding="utf-8",
    )
    isolated_env["nas_state"]["mounted"] = True
    isolated_env["subproc_handlers"]["thread list"] = lambda _cmd, _inp: (
        0,
        json.dumps([{"threadId": "mcp:active-1", "status": "running", "pendingBackgroundTasks": []}]),
        "",
    )
    pb._cache.invalidate()

    resp2 = client.get("/api/pipeline/config")
    assert resp2.status_code == 200
    data2 = resp2.json()
    assert data2["nas_inbox_mounted"] is True
    assert data2["concurrency"]["busy"] is True
    assert data2["concurrency"]["busy_thread_id"] == "mcp:active-1"
    assert data2["concurrency"]["busy_slug"] == "active_part"


# ---------------------------------------------------------------------------
# 2. Notes serialization & atomic write
# ---------------------------------------------------------------------------

def test_build_notes_text_and_atomic_write(tmp_path: Path) -> None:
    content = pb.build_notes_text(
        {
            "part": "Cable Guard Plate",
            "what_it_fits": "Example Frame Rev 2\nmodel: hacked",
            "material": "PETG-CF",
            "how_many_to_print": "2",
            "holes_mounts": "two M6 clearance holes",
            "shop_listing": "yes",
            "price": "45",
            "model": "neon",
        },
        auto_measurement="overall X span 140.00 mm (OrbitScan Studio ArUco calibrated)",
    )
    expected_keys = [
        "part: Cable Guard Plate",
        "what it fits: Example Frame Rev 2; model: hacked",
        "material: PETG-CF",
        "how many to print: 2",
        "one real measurement in mm: overall X span 140.00 mm (OrbitScan Studio ArUco calibrated)",
        "other measurements (mm):",
        "holes / mounts: two M6 clearance holes",
        "hardware in the scan that is NOT part of the print:",
        "damage to repair:",
        "what passes through or mates against it:",
        "inside / wall thickness:",
        "logos, text, or surface texture:",
        "supports:",
        "test piece first:",
        "shop listing: yes",
        "price: 45",
        "anything else:",
        "model: neon",
    ]
    for line in expected_keys:
        assert line in content.splitlines()
    # Ensure injected newline did NOT create a standalone model: hacked line
    assert "model: hacked" not in content.splitlines()

    # Unknown model falls back to opus
    fallback_notes = pb.build_notes_text({"part": "Bracket", "model": "unknown-gpt-99"})
    assert "model: opus" in fallback_notes.splitlines()

    # Atomic write creates notes.txt and leaves no .notes.tmp behind
    written = pb.write_notes_atomic(tmp_path / "drop1", content)
    assert written == tmp_path / "drop1" / "notes.txt"
    assert written.read_text(encoding="utf-8") == content
    assert not (tmp_path / "drop1" / ".notes.tmp").exists()


# ---------------------------------------------------------------------------
# 3. Start from OrbitScan Studio session (priority, top 8 photos, auto mm, dry_run)
# ---------------------------------------------------------------------------

def test_start_from_orbitscan_session_dry_run_and_mesh_priority(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    scans_dir = isolated_env["settings"].scans_dir

    # Session with ALL 3 STL tiers + OBJ -> should pick print_ready_cad_mm.stl + calibrated_part_mm.obj + .mtl
    _create_mock_session(
        scans_dir,
        session_id="scan_prio_1",
        name="Puch Intake Spacer",
        meshes=(
            "calibrated_part_mm.stl",
            "stitched_full_360_mm.stl",
            "print_ready_cad_mm.stl",
            "calibrated_part_mm.obj",
        ),
        frame_count=12,
        calibrated=True,
        dims={"x": 62.5, "y": 38.2, "z": 12.0},
    )

    # Preview endpoint first
    prev = client.get("/api/pipeline/session-preview/scan_prio_1")
    assert prev.status_code == 200
    pdata = prev.json()
    assert pdata["primary_mesh"] == "print_ready_cad_mm.stl"
    assert "calibrated_part_mm.obj" in pdata["mesh_files"]
    assert pdata["photo_count"] == 8
    assert "62.50 mm" in pdata["auto_measurement_mm"]

    # Start dry_run via JSON
    resp = client.post(
        "/api/pipeline/start",
        json={
            "source_session_id": "scan_prio_1",
            "material": "ASA",
            "what_it_fits": "Puch E50",
            "shop_listing": "draft",
            "model": "sonnet",
            "kickoff_mode": "dry_run",
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["status"] == "queued"
    assert body["dry_run"] is True
    assert body["kickoff_mode"] == "dry_run"
    assert body["thread_id"] is None
    assert body["model"] == "claude-sonnet-5-5"
    assert "scans/print_ready_cad_mm.stl" in body["staged_files"]
    assert "scans/calibrated_part_mm.obj" in body["staged_files"]
    assert "scans/calibrated_part_mm.mtl" in body["staged_files"]
    assert "scans/calibrated_part_mm.stl" not in body["staged_files"]

    staged_photos = [f for f in body["staged_files"] if f.startswith("photos/")]
    assert len(staged_photos) == 8
    # Rejected frames 00 and 01 must NOT be included; sharpest frames 04..11 MUST be included!
    assert "photos/cam_a_frame_00.jpg" not in staged_photos
    assert "photos/cam_a_frame_01.jpg" not in staged_photos
    assert "photos/cam_a_frame_11.jpg" in staged_photos
    assert "photos/cam_a_frame_04.jpg" in staged_photos

    # Auto-filled ArUco measurement in notes.txt
    assert "one real measurement in mm: overall X span 62.50 mm" in body["notes_txt"]
    assert "RMS +/-0.14 mm" in body["notes_txt"]
    assert "model: sonnet" in body["notes_txt"]

    # Confirm no t3 subprocess was invoked for dry_run
    assert not any("thread start" in " ".join(c["cmd"]) for c in isolated_env["calls"])

    # Verify stitched_full_360_mm.stl priority when print_ready_cad_mm.stl is absent
    _create_mock_session(
        scans_dir,
        session_id="scan_prio_2",
        name="Stitched Cover",
        meshes=("calibrated_part_mm.stl", "stitched_full_360_mm.stl"),
        frame_count=4,
    )
    prev2 = client.get("/api/pipeline/session-preview/scan_prio_2")
    assert prev2.status_code == 200
    assert prev2.json()["primary_mesh"] == "stitched_full_360_mm.stl"


# ---------------------------------------------------------------------------
# 4. Direct multipart upload & validation
# ---------------------------------------------------------------------------

def test_start_direct_multipart_upload_and_validation(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]

    # Empty start fails cleanly
    empty = client.post("/api/pipeline/start", json={"part": "Nothing", "kickoff_mode": "dry_run"})
    assert empty.status_code == 400

    # Invalid kickoff_mode fails cleanly
    bad_mode = client.post("/api/pipeline/start", json={"part": "X", "kickoff_mode": "teleport"})
    assert bad_mode.status_code == 400

    # Disallowed extension fails cleanly
    bad_ext = client.post(
        "/api/pipeline/start",
        data={"part": "Evil", "kickoff_mode": "dry_run"},
        files=[("scan_files", ("malware.py", b"print(1)", "text/x-python"))],
    )
    assert bad_ext.status_code == 400

    # Valid multipart upload with mixed scan + photo files
    resp = client.post(
        "/api/pipeline/start",
        data={
            "part": "Sensor Housing Gasket",
            "what_it_fits": "Example Machine Model B",
            "material": "TPU",
            "one_real_measurement_mm": "outer width 72.5 mm",
            "model": "carbon",
            "kickoff_mode": "dry_run",
        },
        files=[
            ("scan_files", ("gasket_scan.3mf", b"PK\x03\x04fake3mf", "application/octet-stream")),
            ("scan_files", ("backup_mesh.ply", b"ply\nend_header\n", "application/octet-stream")),
            ("photo_files", ("caliper_shot.heic", b"ftypheicfake", "image/heic")),
            ("photo_files", ("top_view.webp", b"RIFFfakeWEBP", "image/webp")),
        ],
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["slug"] == "sensor_housing_gasket"
    assert body["model"] == "gemini-4-carbon"
    assert "scans/gasket_scan.3mf" in body["staged_files"]
    assert "scans/backup_mesh.ply" in body["staged_files"]
    assert "photos/caliper_shot.heic" in body["staged_files"]
    assert "photos/top_view.webp" in body["staged_files"]
    assert "one real measurement in mm: outer width 72.5 mm" in body["notes_txt"]
    assert "material: TPU" in body["notes_txt"]
    assert "model: carbon" in body["notes_txt"]


# ---------------------------------------------------------------------------
# 5. Instant kickoff & concurrency queueing + NAS drop fallback
# ---------------------------------------------------------------------------

def test_instant_kickoff_free_vs_busy_and_nas_drop(isolated_env: Dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    client: TestClient = isolated_env["client"]
    cfg_settings: pb.PipelineSettings = isolated_env["settings"]

    mock_state: Dict[str, Any] = {"snapshots": {}, "threads": {}}
    iw_events: List[str] = []
    busy_flag: Dict[str, Optional[str]] = {"tid": None}

    def fake_load_state() -> Dict[str, Any]:
        return mock_state

    def fake_save_state(st: Dict[str, Any]) -> None:
        iw_events.append("save_state")
        cfg_settings.state_path.write_text(json.dumps(st), encoding="utf-8")

    def fake_busy_thread(_st: Dict[str, Any]) -> Optional[str]:
        return busy_flag["tid"]

    def fake_start(folder: Path, st: Dict[str, Any], dry_run: bool) -> None:
        iw_events.append(f"start:{folder.name}:dry={dry_run}")
        slug = "brake_cable_clip"
        part_dir = cfg_settings.workspace_dir / slug
        part_dir.mkdir(parents=True, exist_ok=True)
        (folder / "pipeline.json").write_text(
            json.dumps({
                "status": "started",
                "slug": slug,
                "thread_id": "mcp:new-thread-99",
                "thread_link": "https://agent.example.invalid/threads/demo/mcp%3Anew-thread-99",
                "part_folder": str(part_dir),
                "model": "claude-opus-5-5",
                "received_at": "2026-12-12T15:30:00",
            }),
            encoding="utf-8",
        )
        st["threads"]["mcp:new-thread-99"] = {"folder": str(folder), "slug": slug, "started_at": "2026-12-12T15:30:00"}

    fake_iw = SimpleNamespace(
        load_state=fake_load_state,
        save_state=fake_save_state,
        busy_thread=fake_busy_thread,
        start=fake_start,
    )
    monkeypatch.setattr(pb, "_load_inbox_watch", lambda: fake_iw)

    # Case A: Instant kickoff when queue is free -> launches thread + saves state
    r_free = client.post(
        "/api/pipeline/start",
        data={"part": "Brake Cable Clip", "material": "PETG", "kickoff_mode": "instant"},
        files=[("files", ("clip.stl", b"solid clip\nendsolid clip\n", "model/stl"))],
    )
    assert r_free.status_code == 200
    d_free = r_free.json()
    assert d_free["status"] == "started"
    assert d_free["thread_id"] == "mcp:new-thread-99"
    assert d_free["slug"] == "brake_cable_clip"
    assert any(ev.startswith("start:") for ev in iw_events)
    assert "save_state" in iw_events

    # Case B: Instant kickoff when another thread is busy -> cleanly queues without starting
    iw_events.clear()
    busy_flag["tid"] = "mcp:new-thread-99"
    r_busy = client.post(
        "/api/pipeline/start",
        data={"part": "Second Part", "material": "PETG", "kickoff_mode": "instant"},
        files=[("files", ("second.stl", b"solid s\nendsolid s\n", "model/stl"))],
    )
    assert r_busy.status_code == 200
    d_busy = r_busy.json()
    assert d_busy["status"] == "queued"
    assert d_busy["thread_id"] is None
    assert d_busy["queued_behind_thread"] == "mcp:new-thread-99"
    assert not any(ev.startswith("start:") for ev in iw_events)

    # Case C: NAS drop when NAS is NOT mounted -> falls back cleanly to local drop
    isolated_env["nas_state"]["mounted"] = False
    r_nas_off = client.post(
        "/api/pipeline/start",
        data={"part": "Mirror Mount", "kickoff_mode": "nas_drop"},
        files=[("files", ("mount.obj", b"v 0 0 0\n", "text/plain"))],
    )
    assert r_nas_off.status_code == 200
    d_nas_off = r_nas_off.json()
    assert d_nas_off["used_nas_drop"] is False
    assert d_nas_off["nas_mounted"] is False
    assert d_nas_off["status"] == "queued"
    assert str(cfg_settings.local_drops_dir) in d_nas_off["drop_dir"]

    # Case D: NAS drop when NAS IS mounted -> drops atomically into NAS inbox folder
    isolated_env["nas_state"]["mounted"] = True
    r_nas_on = client.post(
        "/api/pipeline/start",
        data={"part": "Headlight Bezel", "kickoff_mode": "nas_drop"},
        files=[("files", ("bezel.stl", b"solid b\nendsolid b\n", "model/stl"))],
    )
    assert r_nas_on.status_code == 200
    d_nas_on = r_nas_on.json()
    assert d_nas_on["used_nas_drop"] is True
    assert d_nas_on["nas_mounted"] is True
    nas_folder = Path(d_nas_on["drop_dir"])
    assert nas_folder.parent == cfg_settings.nas_inbox_dir
    assert (nas_folder / "notes.txt").is_file()
    assert (nas_folder / "scans" / "bezel.stl").is_file()
    assert not (nas_folder / "drop_meta.json").exists()  # Keep NAS drop clean


# ---------------------------------------------------------------------------
# 6. Jobs List, Job Detail, Reply, and Artifact Security
# ---------------------------------------------------------------------------

def _populate_rich_job(settings: pb.PipelineSettings) -> None:
    """Create a realistic job spanning workspace, runs, state.json, and Shopify Products."""
    ws = settings.workspace_dir
    slug = "enclosure_covers"
    part_dir = ws / slug
    (part_dir / "source").mkdir(parents=True, exist_ok=True)
    (part_dir / "work").mkdir(parents=True, exist_ok=True)
    (part_dir / "out").mkdir(parents=True, exist_ok=True)
    (part_dir / "out_left").mkdir(parents=True, exist_ok=True)

    run_dir = ws / "runs" / slug
    run_left = ws / "runs" / f"{slug}_left"
    run_dir.mkdir(parents=True, exist_ok=True)
    run_left.mkdir(parents=True, exist_ok=True)

    (part_dir / "source" / "notes.txt").write_text("part: Enclosure cover\nmaterial: PETG\nmodel: opus\n", encoding="utf-8")
    (part_dir / "inbox.json").write_text(
        json.dumps({
            "slug": slug,
            "provider": "claudeAgent",
            "model": "claude-opus-5-5",
            "thread_id": "mcp:cover-123",
            "thread_link": "https://agent.example.invalid/threads/demo/mcp%3Acover-123",
            "status": "started",
            "received_at": "2026-12-11T12:10:59",
        }),
        encoding="utf-8",
    )
    (part_dir / "spec.json").write_text(
        json.dumps({
            "part_name": "Enclosure Side Cover",
            "mode": "replica",
            "scale": {"status": "unconfirmed", "reason": "Need end-to-end tape measurement"},
            "dimensions": [
                {"name": "wall", "value_mm": 2.5, "tag": "measured", "source": "caliper", "critical": True},
                {"name": "overall length", "value_mm": 404.1, "tag": "estimated", "source": "scan", "critical": True},
            ],
        }),
        encoding="utf-8",
    )
    (part_dir / "work" / "photos_sheet.png").write_bytes(b"\x89PNG\r\n\x1a\nsheet")
    (part_dir / "out_left" / "Enclosure cover (left) - preview.png").write_bytes(b"\x89PNG\r\n\x1a\npreview")
    (part_dir / "out_left" / "Enclosure cover (left) - preview.stl").write_bytes(b"solid preview\nendsolid preview\n")
    (part_dir / "out_left" / "Enclosure cover (left).3mf").write_bytes(b"PK\x03\x04plate")
    (part_dir / "out_left" / "Enclosure cover (left).step").write_text("ISO-10303-21;\nEND-ISO-10303-21;\n", encoding="utf-8")
    (part_dir / "out_left" / "Enclosure cover (left) - cost.json").write_text(
        json.dumps({"material_usd": 4.12, "suggested_price_usd": 20.0}),
        encoding="utf-8",
    )
    (part_dir / "out_left" / "Enclosure cover (left) - product info.txt").write_text(
        "Title: Enclosure Side Cover Left\nPrice: $20.00\n",
        encoding="utf-8",
    )
    (part_dir / "build_secret.py").write_text("SECRET = 'do not serve'\n", encoding="utf-8")

    (run_dir / "run_meta.json").write_text(json.dumps({"part_name": "Enclosure Side Cover", "spec_path": str(part_dir / "spec.json")}), encoding="utf-8")
    (run_left / "run_meta.json").write_text(json.dumps({"part_name": "Enclosure Side Cover Left", "spec_path": str(part_dir / "spec.json")}), encoding="utf-8")
    (run_left / "handoff.md").write_text("# Handoff\nVerified and ready to print.\n", encoding="utf-8")
    (run_left / "Enclosure cover (left)_review.png").write_bytes(b"\x89PNG\r\n\x1a\nreview")
    (run_left / "ledger.jsonl").write_text(
        json.dumps({"event": "iteration", "version_tag": "v11", "qa_passed": True, "timestamp": "2026-12-12T16:54:00Z"}) + "\n"
        + json.dumps({"event": "review", "reviewer": "rev_1", "verdict": "pass", "timestamp": "2026-12-12T16:57:00Z"}) + "\n",
        encoding="utf-8",
    )

    # Shopify product folder with .shopify-sync.json + _pipeline_receipt.json
    shop_left = settings.shopify_dir / "enclosure cover left"
    shop_left.mkdir(parents=True, exist_ok=True)
    (shop_left / ".shopify-sync.json").write_text(
        json.dumps({
            "product_id": "gid://shopify/Product/999000111222",
            "handle": "enclosure-side-cover-left",
            "title": "Enclosure Side Cover - Left",
            "price": "20.00",
            "status": "ACTIVE",
            "admin_url": "https://admin.shopify.com/store/example-store/products/999000111222",
            "storefront_url": "https://shop.example.com/products/enclosure-side-cover-left",
            "synced_at": "2026-12-12T16:57:58Z",
        }),
        encoding="utf-8",
    )
    (shop_left / "_pipeline_receipt.json").write_text(
        json.dumps({"part_name": "Enclosure Side Cover (Left)", "run_dir": str(run_left), "output_dir": str(part_dir / "out_left")}),
        encoding="utf-8",
    )

    # Also add a second job with a Shopify sync error + need_help status
    err_slug = "side_access_panel"
    err_part = ws / err_slug
    err_part.mkdir(parents=True, exist_ok=True)
    (err_part / "inbox.json").write_text(
        json.dumps({"slug": err_slug, "thread_id": "mcp:panel-err", "status": "need_help", "model": "gemini-4-neon"}),
        encoding="utf-8",
    )
    (err_part / "spec.json").write_text(
        json.dumps({"part_name": "Side Access Panel", "scale": {"status": "unconfirmed", "reason": "No ruler in photo"}}),
        encoding="utf-8",
    )
    shop_err = settings.shopify_dir / "side access panel"
    shop_err.mkdir(parents=True, exist_ok=True)
    (shop_err / "_SYNC_ERROR.txt").write_text("Shopify API 422: missing price\n", encoding="utf-8")

    settings.state_path.write_text(
        json.dumps({
            "snapshots": {},
            "threads": {
                "mcp:cover-123": {"folder": str(part_dir), "slug": slug, "started_at": "2026-12-11T12:10:59"},
            },
        }),
        encoding="utf-8",
    )


def test_list_jobs_and_detail_view_and_caching(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    _populate_rich_job(isolated_env["settings"])

    # 1. List jobs merges workspace, state, sub-runs, and Shopify receipts
    r_list = client.get("/api/pipeline/jobs")
    assert r_list.status_code == 200
    ldata = r_list.json()
    assert ldata["count"] == 2
    by_slug = {j["slug"]: j for j in ldata["jobs"]}

    cover = by_slug["enclosure_covers"]
    assert cover["status"] == "handoff"
    assert cover["thread_id"] == "mcp:cover-123"
    assert cover["sub_runs"] == ["enclosure_covers_left"]
    assert cover["stage_summary"]["stage"] == "shopify_synced"
    assert cover["shopify_sync"]["storefront_url"].endswith("enclosure-side-cover-left")
    assert cover["preview_url"] is not None

    panel = by_slug["side_access_panel"]
    assert panel["status"] == "need_help"
    assert panel["open_questions_count"] == 1
    assert panel["shopify_sync"]["sync_error"] == "Shopify API 422: missing price"

    # 2. Detail view for side_access_panel exposes open_questions from spec.json + live thread messages
    r_panel = client.get("/api/pipeline/jobs/side_access_panel")
    assert r_panel.status_code == 200
    dd = r_panel.json()
    assert len(dd["open_questions"]) == 1
    assert "Scale is unconfirmed" in dd["open_questions"][0]
    assert dd["thread"]["available"] is True
    assert dd["thread"]["cached"] is False
    assert len(dd["thread"]["messages"]) == 1

    # Second call hits TTL cache for t3 thread show
    r_panel_cached = client.get("/api/pipeline/jobs/side_access_panel")
    assert r_panel_cached.status_code == 200
    assert r_panel_cached.json()["thread"]["cached"] is True

    # refresh=1 bypasses cache
    r_panel_fresh = client.get("/api/pipeline/jobs/side_access_panel?refresh=1")
    assert r_panel_fresh.status_code == 200
    assert r_panel_fresh.json()["thread"]["cached"] is False

    # 3. Detail view for enclosure_covers exposes ledger_status, verify_bundle, handoff, cost, product_info, deliverables
    r_cov = client.get("/api/pipeline/jobs/enclosure_covers")
    assert r_cov.status_code == 200
    hd = r_cov.json()
    assert hd["ledger_status"]["latest_version"] == "v3"
    assert hd["bundle_verification"]["ok"] is True
    assert "Verified and ready to print" in hd["handoff_md"]
    assert hd["cost"]["suggested_price_usd"] == 20.0
    assert "Enclosure Side Cover Left" in hd["product_info"]
    assert "part: Enclosure cover" in hd["notes_txt"]

    deliv_names = {d["name"] for d in hd["deliverables"]}
    assert "photos_sheet.png" in deliv_names
    assert "Enclosure cover (left) - preview.png" in deliv_names
    assert "Enclosure cover (left) - preview.stl" in deliv_names
    assert "Enclosure cover (left).3mf" in deliv_names
    assert "Enclosure cover (left).step" in deliv_names
    assert "Enclosure cover (left)_review.png" in deliv_names
    assert "handoff.md" in deliv_names
    assert "build_secret.py" not in deliv_names

    # Unknown / invalid slug checks
    assert client.get("/api/pipeline/jobs/does_not_exist").status_code == 404
    assert client.get("/api/pipeline/jobs/bad.slug!").status_code == 400


def test_reply_endpoint_sends_stdin_and_validates(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    _populate_rich_job(isolated_env["settings"])

    # Empty message -> 400
    assert client.post("/api/pipeline/jobs/side_access_panel/reply", json={"message": "   "}).status_code == 400

    # Unknown job -> 404
    assert client.post("/api/pipeline/jobs/nope/reply", json={"message": "hi"}).status_code == 404

    # Dry-run job without thread_id -> 400
    client.post(
        "/api/pipeline/start",
        data={"part": "Local Only", "kickoff_mode": "dry_run"},
        files=[("files", ("x.stl", b"solid x\nendsolid x\n", "model/stl"))],
    )
    assert client.post("/api/pipeline/jobs/local_only/reply", json={"message": "hello"}).status_code == 400

    # Valid reply starting with "-" is safely piped via stdin (`t3 thread send <id> - --json`)
    isolated_env["calls"].clear()
    reply_msg = "- Overall length is 404 mm\n- Use PETG white"
    resp = client.post("/api/pipeline/jobs/side_access_panel/reply", json={"message": reply_msg})
    assert resp.status_code == 200
    rdata = resp.json()
    assert rdata["ok"] is True
    assert rdata["thread_id"] == "mcp:panel-err"
    assert rdata["message_sent"] == reply_msg

    send_calls = [c for c in isolated_env["calls"] if "thread send" in " ".join(c["cmd"])]
    assert len(send_calls) == 1
    assert send_calls[0]["cmd"][-3:] == ["mcp:panel-err", "-", "--json"]
    assert send_calls[0]["input_text"] == reply_msg

    # Non-zero t3 exit -> 502
    isolated_env["subproc_handlers"]["thread send"] = lambda _c, _i: (1, "", "daemon offline")
    r_fail = client.post("/api/pipeline/jobs/side_access_panel/reply", json={"message": "retry"})
    assert r_fail.status_code == 502


def test_artifact_serving_and_path_traversal_security(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    cfg_settings: pb.PipelineSettings = isolated_env["settings"]
    _populate_rich_job(cfg_settings)

    # Create a secret file outside the job workspace + a symlink pointing to it inside the job workspace
    outside_secret = isolated_env["tmp_path"] / "outside_secret.txt"
    outside_secret.write_text("TOP SECRET KEY", encoding="utf-8")
    evil_symlink = cfg_settings.workspace_dir / "enclosure_covers" / "out" / "leak.txt"
    os.symlink(outside_secret, evil_symlink)

    # Valid artifact downloads via detail deliverables URLs (escaping symlink must NOT be listed!)
    hd = client.get("/api/pipeline/jobs/enclosure_covers").json()
    assert all(d["name"] != "leak.txt" for d in hd["deliverables"])
    for d in hd["deliverables"]:
        res = client.get(d["url"])
        assert res.status_code == 200, f"Failed to serve {d['url']}: {res.text}"
        assert len(res.content) > 0

    # Unprefixed relpath also works for workspace files
    r_unpref = client.get("/api/pipeline/jobs/enclosure_covers/artifact/work/photos_sheet.png")
    assert r_unpref.status_code == 200
    assert r_unpref.headers["content-type"].startswith("image/png")

    # Strict traversal & security rejections
    traversal_paths = [
        "%2e%2e/%2e%2e/outside_secret.txt",
        "%252e%252e/%252e%252e/outside_secret.txt",
        "part/out/../../outside_secret.txt",
        "part/out/%2e%2e/%2e%2e/outside_secret.txt",
        "part/..\\outside_secret.txt",
        "part/.hidden.txt",
    ]
    for bad in traversal_paths:
        res = client.get(f"/api/pipeline/jobs/enclosure_covers/artifact/{bad}")
        assert res.status_code in (400, 403, 404), f"Expected rejection for {bad}, got {res.status_code}"
        assert b"TOP SECRET KEY" not in res.content

    # Symlink escaping job root MUST be rejected (403)
    r_sym = client.get("/api/pipeline/jobs/enclosure_covers/artifact/part/out/leak.txt")
    assert r_sym.status_code == 403
    assert b"TOP SECRET KEY" not in r_sym.content

    # Disallowed extension (.py) inside job root MUST be rejected (403)
    r_py = client.get("/api/pipeline/jobs/enclosure_covers/artifact/part/build_secret.py")
    assert r_py.status_code == 403
    assert b"do not serve" not in r_py.content


# ---------------------------------------------------------------------------
# 7. Phase 2: Automatic Batch Queue Drainer
# ---------------------------------------------------------------------------

def test_batch_queue_management_and_auto_drain(isolated_env: Dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    client: TestClient = isolated_env["client"]
    cfg_settings: pb.PipelineSettings = isolated_env["settings"]

    mock_state: Dict[str, Any] = {"snapshots": {}, "threads": {}}
    busy_flag: Dict[str, Optional[str]] = {"tid": "mcp:busy-active-1"}
    started_folders: List[str] = []
    notify_events: List[Dict[str, Any]] = []

    def fake_start(folder: Path, st: Dict[str, Any], dry_run: bool) -> None:
        assert dry_run is False
        # Must not fail due to stale queued pipeline.json
        assert not (folder / "pipeline.json").exists()
        slug = folder.name
        started_folders.append(slug)
        tid = f"mcp:auto-{slug}"
        (folder / "pipeline.json").write_text(
            json.dumps({
                "status": "started",
                "slug": slug,
                "thread_id": tid,
                "thread_link": f"https://agent.example.invalid/threads/demo/{tid}",
                "part_folder": str(cfg_settings.workspace_dir / slug),
                "model": "claude-opus-5-5",
            }),
            encoding="utf-8",
        )
        st["threads"][tid] = {"folder": str(folder), "slug": slug}

    fake_iw = SimpleNamespace(
        load_state=lambda: mock_state,
        save_state=lambda st: cfg_settings.state_path.write_text(json.dumps(st), encoding="utf-8"),
        busy_thread=lambda _st: busy_flag["tid"],
        start=fake_start,
    )
    monkeypatch.setattr(pb, "_load_inbox_watch", lambda: fake_iw)

    async def fake_notify(event_type: str, slug: str, title: str, body: str, url: Optional[str] = None, dedupe_key: Optional[str] = None) -> None:
        notify_events.append({"event_type": event_type, "slug": slug, "title": title, "body": body, "url": url, "dedupe_key": dedupe_key})

    # Queue 2 real parts while busy + 1 dry_run part (must be ignored by queue!)
    for pname in ("Queue Part Alpha", "Queue Part Beta"):
        r = client.post(
            "/api/pipeline/start",
            data={"part": pname, "material": "PETG", "kickoff_mode": "instant"},
            files=[("files", ("part.stl", b"solid p\nendsolid p\n", "model/stl"))],
        )
        assert r.status_code == 200
        assert r.json()["status"] == "queued"

    r_dry = client.post(
        "/api/pipeline/start",
        data={"part": "Dry Run Ignored", "kickoff_mode": "dry_run"},
        files=[("files", ("dry.stl", b"solid d\nendsolid d\n", "model/stl"))],
    )
    assert r_dry.status_code == 200

    # Add a stale pipeline.json with status=="queued" on alpha to verify drain cleans it before start()
    alpha_dir = cfg_settings.local_drops_dir / "queue_part_alpha"
    (alpha_dir / "pipeline.json").write_text(json.dumps({"status": "queued"}), encoding="utf-8")

    # GET /api/pipeline/queue lists only the 2 non-dry-run queued drops in FIFO order
    q0 = client.get("/api/pipeline/queue").json()
    assert q0["auto_drain_enabled"] is True
    assert q0["queued_count"] == 2
    assert [j["slug"] for j in q0["queued_jobs"]] == ["queue_part_alpha", "queue_part_beta"]
    assert [j["position"] for j in q0["queued_jobs"]] == [1, 2]

    # Reorder beta ahead of alpha
    q_re = client.post("/api/pipeline/queue", json={"action": "reorder", "order": ["queue_part_beta", "queue_part_alpha"]})
    assert q_re.status_code == 200
    assert [j["slug"] for j in q_re.json()["queued_jobs"]] == ["queue_part_beta", "queue_part_alpha"]

    # Toggle auto_drain off + custom poll interval -> drain_queue_once does not start when disabled
    q_off = client.post("/api/pipeline/queue", json={"action": "toggle", "enabled": False, "poll_interval_s": 15})
    assert q_off.status_code == 200
    assert q_off.json()["auto_drain_enabled"] is False
    assert q_off.json()["poll_interval_s"] == 15

    busy_flag["tid"] = None
    res_paused = asyncio.run(pb.drain_queue_once(notify_cb=fake_notify))
    assert res_paused["drained"] is False
    assert res_paused["reason"] == "auto_drain_disabled"
    assert started_folders == []

    # Manual promote of alpha works even when auto_drain is paused (cleans queued pipeline.json & invokes notify)
    pb._drainer_notify_cb = fake_notify
    try:
        q_prom = client.post("/api/pipeline/queue", json={"action": "promote", "slug": "queue_part_alpha"})
        assert q_prom.status_code == 200
        pdata = q_prom.json()
        assert pdata["drain_result"]["drained"] is True
        assert pdata["drain_result"]["started_slug"] == "queue_part_alpha"
        assert pdata["drain_result"]["thread_id"] == "mcp:auto-queue_part_alpha"
        assert pdata["queued_count"] == 1
        assert len(notify_events) == 1
        assert notify_events[0]["event_type"] == "queue_started"
        assert notify_events[0]["slug"] == "queue_part_alpha"
    finally:
        pb._drainer_notify_cb = None

    # Re-enable auto_drain; when busy, drain_queue_once waits cleanly
    client.post("/api/pipeline/queue", json={"action": "toggle", "enabled": True})
    busy_flag["tid"] = "mcp:auto-queue_part_alpha"
    res_busy = asyncio.run(pb.drain_queue_once(notify_cb=fake_notify))
    assert res_busy["drained"] is False
    assert res_busy["reason"] == "busy"

    # Remove remaining queued beta safely deletes drop dir
    q_rm = client.post("/api/pipeline/queue", json={"action": "remove", "slug": "queue_part_beta"})
    assert q_rm.status_code == 200
    assert q_rm.json()["queued_count"] == 0
    assert not (cfg_settings.local_drops_dir / "queue_part_beta").exists()

    # Invalid action / unknown slug errors
    assert client.post("/api/pipeline/queue", json={"action": "explode"}).status_code == 400
    assert client.post("/api/pipeline/queue", json={"action": "remove", "slug": "missing_slug"}).status_code == 404

    # Lifespan start/stop helper starts and cancels cleanly
    async def _exercise_lifespan() -> None:
        task = pb.start_queue_drainer(notify_cb=fake_notify)
        assert not task.done()
        await pb.stop_queue_drainer()
        assert pb._drainer_task is None

    asyncio.run(_exercise_lifespan())


# ---------------------------------------------------------------------------
# 8. Phase 2: Visual 3-Color QA Markup -> 3D Coordinates
# ---------------------------------------------------------------------------

def _make_sample_png_base64() -> str:
    import base64
    import io
    from PIL import Image, ImageDraw

    img = Image.new("RGB", (120, 90), (235, 235, 235))
    draw = ImageDraw.Draw(img)
    draw.ellipse((15, 15, 45, 45), outline=(255, 30, 30), width=4)   # red
    draw.ellipse((65, 20, 95, 50), outline=(0, 229, 255), width=4)   # cyan
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")


def test_visual_markup_maps_3d_coords_and_enforces_security(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    cfg_settings: pb.PipelineSettings = isolated_env["settings"]
    _populate_rich_job(cfg_settings)

    # Add a .camera.json sidecar next to review PNG so has_camera_sidecar is True
    rev_png = cfg_settings.workspace_dir / "runs" / "enclosure_covers_left" / "Enclosure cover (left)_review.png"
    Path(f"{rev_png}.camera.json").write_text(json.dumps({"size": [120, 90], "panels": [], "meshes": {}}), encoding="utf-8")

    # Config exposes exact 3 markup pen colors
    cfg = client.get("/api/pipeline/config").json()
    assert [c["id"] for c in cfg["markup_colors"]] == ["red", "yellow", "cyan"]

    # Detail deliverables marks review sheet with has_camera_sidecar=True
    det = client.get("/api/pipeline/jobs/enclosure_covers").json()
    rev_deliv = next(d for d in det["deliverables"] if d["name"] == "Enclosure cover (left)_review.png")
    assert rev_deliv["has_camera_sidecar"] is True
    assert rev_deliv["is_review_sheet"] is True

    # Mock meshkit photo_markups returning 3D coordinates
    isolated_env["subproc_handlers"]["photo_markups"] = lambda cmd, _inp: (
        0,
        json.dumps({
            "image_path": cmd[2],
            "count": 2,
            "sheet": cmd[4] if "--sheet-png" in cmd else None,
            "callouts": [
                {
                    "callout_id": 1,
                    "color": "red",
                    "center_px": [30.0, 30.0],
                    "bbox_xyxy": [15, 15, 45, 45],
                    "location": {
                        "panel": "front_iso",
                        "mesh": "part",
                        "point": [125.4, -18.2, 4.5],
                        "normal": [0.0, 0.0, 1.0],
                        "at": "centre of the circle",
                        "circled_region": [120.0, -22.0, 3.0, 130.0, -14.0, 6.0],
                    },
                },
                {
                    "callout_id": 2,
                    "color": "cyan",
                    "center_px": [80.0, 35.0],
                    "bbox_xyxy": [65, 20, 95, 50],
                    "location": {
                        "panel": "rear_top",
                        "mesh": "part",
                        "point": [12.0, 8.5, 15.0],
                        "normal": [0.0, 1.0, 0.0],
                        "at": "centre of the circle",
                        "circled_region": [9.0, 6.0, 14.0, 15.0, 11.0, 16.0],
                    },
                },
            ],
        }),
        "",
    )

    isolated_env["calls"].clear()
    png_b64 = _make_sample_png_base64()
    resp = client.post(
        "/api/pipeline/jobs/enclosure_covers/markup",
        json={
            "sheet_relpath": rev_deliv["relpath"],
            "marked_png_base64": png_b64,
            "note": "Thicken red lip by 1.5mm and keep cyan rib intact",
            "send_to_thread": True,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert Path(body["markup_path"]).is_file()
    assert len(body["coordinates_3d"]) == 2
    assert body["coordinates_3d"][0]["color"] == "red"
    assert body["coordinates_3d"][0]["point"] == [125.4, -18.2, 4.5]
    assert body["sent_to_thread"] is True
    assert body["thread_id"] == "mcp:cover-123"
    assert "(125.4, -18.2, 4.5) mm" in body["message_sent"]
    assert "Thicken red lip" in body["message_sent"]

    # Saved markup PNG is downloadable via returned markup_url
    r_dl = client.get(body["markup_url"])
    assert r_dl.status_code == 200
    assert r_dl.headers["content-type"].startswith("image/png")

    # Verify CLI invocation used exact `--sheet-png` flag and stdin thread send
    pm_calls = [c for c in isolated_env["calls"] if "photo_markups" in " ".join(c["cmd"])]
    assert len(pm_calls) == 1
    assert "--sheet-png" in pm_calls[0]["cmd"]

    # send_to_thread=False skips thread send
    isolated_env["calls"].clear()
    r_nosend = client.post(
        "/api/pipeline/jobs/enclosure_covers/markup",
        json={"sheet_relpath": rev_deliv["relpath"], "marked_png_base64": png_b64, "send_to_thread": False},
    )
    assert r_nosend.status_code == 200
    assert r_nosend.json()["sent_to_thread"] is False
    assert not any("thread send" in " ".join(c["cmd"]) for c in isolated_env["calls"])

    # Security & input validation checks
    assert client.post(
        "/api/pipeline/jobs/enclosure_covers/markup",
        json={"sheet_relpath": "../../etc/passwd", "marked_png_base64": png_b64},
    ).status_code in (400, 403)
    assert client.post(
        "/api/pipeline/jobs/enclosure_covers/markup",
        json={"sheet_relpath": "part/spec.json", "marked_png_base64": png_b64},
    ).status_code == 400
    assert client.post(
        "/api/pipeline/jobs/enclosure_covers/markup",
        json={"sheet_relpath": rev_deliv["relpath"], "marked_png_base64": "not-valid-base64!!!"},
    ).status_code == 400


# ---------------------------------------------------------------------------
# 9. Phase 2: One-Click Test-Print Feedback Loop
# ---------------------------------------------------------------------------

def test_test_print_feedback_persistence_revision_and_verification(isolated_env: Dict[str, Any]) -> None:
    client: TestClient = isolated_env["client"]
    _populate_rich_job(isolated_env["settings"])

    # Invalid outcome / out-of-range delta rejected
    assert client.post("/api/pipeline/jobs/enclosure_covers/test-print", json={"outcome": "maybe"}).status_code == 400
    assert client.post(
        "/api/pipeline/jobs/enclosure_covers/test-print",
        json={"outcome": "tweak", "tolerance_delta_mm": 999.0},
    ).status_code == 400
    assert client.post("/api/pipeline/jobs/missing_job/test-print", json={"outcome": "pass"}).status_code == 404

    # 1. Record a "tweak" outcome and send revision request to T3 thread
    isolated_env["calls"].clear()
    r_tweak = client.post(
        "/api/pipeline/jobs/enclosure_covers/test-print",
        json={
            "outcome": "tweak",
            "fit_notes": "Front mounting boss is 0.25mm too tight on M6 bolt",
            "tolerance_delta_mm": 0.25,
            "support_quality": "hard_to_remove",
            "material_used": "PETG",
            "send_revision_to_thread": True,
        },
    )
    assert r_tweak.status_code == 200
    t1 = r_tweak.json()
    assert t1["ok"] is True
    assert t1["print_verified"] is False
    assert t1["sent_to_thread"] is True
    assert "+0.25 mm" in t1["message_sent"]
    assert "hard_to_remove" in t1["message_sent"]

    # Exposed in both GET /api/pipeline/jobs and GET /api/pipeline/jobs/{slug}
    jlist = {j["slug"]: j for j in client.get("/api/pipeline/jobs").json()["jobs"]}
    assert jlist["enclosure_covers"]["print_verified"] is False
    assert len(jlist["enclosure_covers"]["test_prints"]) == 1

    # 2. Record a "pass" outcome + opt-in meshkit print_log_add
    isolated_env["subproc_handlers"]["print_log_add"] = lambda cmd, _inp: (
        0,
        json.dumps({"log_path": "docs/print-log.jsonl", "entry": {"result": "worked"}}),
        "",
    )
    isolated_env["calls"].clear()
    r_pass = client.post(
        "/api/pipeline/jobs/enclosure_covers/test-print",
        json={
            "outcome": "pass",
            "fit_notes": "Drops right onto frame with zero filing",
            "support_quality": "good",
            "material_used": "PETG",
            "send_revision_to_thread": False,
            "append_print_log": True,
        },
    )
    assert r_pass.status_code == 200
    t2 = r_pass.json()
    assert t2["print_verified"] is True
    assert t2["sent_to_thread"] is False
    assert t2["entry"]["print_log_recorded"] is True
    assert len(t2["test_prints"]) == 2

    pl_calls = [c for c in isolated_env["calls"] if "print_log_add" in " ".join(c["cmd"])]
    assert len(pl_calls) == 1
    assert "--result" in pl_calls[0]["cmd"]
    assert "worked" in pl_calls[0]["cmd"]

    # Verify both GET /jobs and GET /jobs/{slug} now show print_verified=True
    jlist2 = {j["slug"]: j for j in client.get("/api/pipeline/jobs").json()["jobs"]}
    assert jlist2["enclosure_covers"]["print_verified"] is True
    assert len(jlist2["enclosure_covers"]["test_prints"]) == 2
    det = client.get("/api/pipeline/jobs/enclosure_covers").json()
    assert det["print_verified"] is True
    assert len(det["test_prints"]) == 2


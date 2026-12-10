# Copyright (C) 2026 Feng Lin
# SPDX-License-Identifier: GPL-3.0-or-later
"""Exercise the endpoint's transfer preparation without inspecting copied files."""

from pathlib import Path

from rrun.endpoint import manifest, stage


def test_transfer_prepare_claims_root_and_never_hashes(tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        raise AssertionError("transfer preparation must rely on the receipt")

    monkeypatch.setattr(manifest, "build_manifest", fail)
    monkeypatch.setattr(manifest, "manifest_digest", fail)
    monkeypatch.setattr(manifest, "_read_file", fail)
    root = tmp_path / "runs"
    args = {
        "root": str(root),
        "project": "example",
        "snapshot": "a" * 12 + "-" + "b" * 12,
        "token": "c" * 32,
        "store_id": "d" * 32,
        "transfer": True,
    }
    result = stage.stage_prepare(args, None)
    assert result["status"] == "absent"
    final = Path(result["path"])
    assert (root / ".rrun-root").exists()
    assert list(final.parent.iterdir()) == []
    final.mkdir()
    (final / "copied").write_text("contents")
    assert stage.stage_prepare(args, None) == {"status": "present", "path": str(final)}

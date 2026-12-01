"""Unit tests for run_etl CLI validation (no Spark session). ASCII only."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path("scripts").resolve()))

import run_etl

from src.ingestion.downloader import sha256_file


def test_snapshot_date_rejected(monkeypatch):
    monkeypatch.setattr(
        sys, "argv",
        ["run_etl.py", "--config", "configs/sample.yaml",
         "--snapshot-date", "not-a-date"],
    )
    with pytest.raises(SystemExit) as exc:
        run_etl.main()
    assert exc.value.code == 2


def test_snapshot_date_accepted_format(monkeypatch):
    # Validation passes; failure (if any) must come later, not from argparse.
    from datetime import date

    assert date.fromisoformat("2024-02-01").isoformat() == "2024-02-01"
    monkeypatch.setattr(
        sys, "argv",
        ["run_etl.py", "--config", "configs/sample.yaml",
         "--snapshot-date", "2024-02-01", "--help"],
    )
    with pytest.raises(SystemExit) as exc:
        run_etl.main()
    assert exc.value.code == 0  # --help exits 0: validation did not reject


@pytest.mark.parametrize(("override", "mismatch", "expected"), [
    (None, False, "2024-02-01"),
    ("2024-02-03", False, "2024-02-03"),
    (None, True, None),
])
def test_etl_uses_acquisition_date_for_downloaded_csv(
    tmp_path, monkeypatch, capsys, override, mismatch, expected,
):
    raw = tmp_path / "sample.csv"
    raw.write_text("unique_key\n1\n", encoding="utf-8")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({
        "acquired_at_utc": "2024-02-02T00:30:00+01:00",
        "sha256": "wrong checksum" if mismatch else sha256_file(raw),
    }), encoding="utf-8")
    config = tmp_path / "sample.json"
    cfg = run_etl.load_config("configs/sample.yaml")
    cfg.update({
        "out_raw": str(raw), "out_manifest": str(manifest),
        "input_csv": str(raw),
        "etl_output": str(tmp_path / "clean"),
        "etl_quality_report": str(tmp_path / "quality.json"),
    })
    config.write_text(json.dumps(cfg), encoding="utf-8")
    arguments = ["run_etl.py", "--config", str(config)]
    if override is not None:
        arguments += ["--snapshot-date", override]
    monkeypatch.setattr(sys, "argv", arguments)
    monkeypatch.setattr(run_etl, "get_spark", lambda *args, **kwargs: _CliSpark())
    monkeypatch.setattr(run_etl, "read_raw", lambda spark, path: path)
    monkeypatch.setattr(run_etl, "clean", lambda frame, snapshot: (frame, {"snapshot_date": snapshot}))
    monkeypatch.setattr(run_etl, "write_clean", lambda frame, path: None)

    if mismatch:
        with pytest.raises(SystemExit) as exc:
            run_etl.main()
        assert exc.value.code == 2
        assert "sample CSV checksum does not match" in capsys.readouterr().err
        return
    assert run_etl.main() == 0
    assert json.loads((tmp_path / "quality.json").read_text())["snapshot_date"] == expected


class _CliSpark:
    version = "stub"

    def stop(self):
        pass

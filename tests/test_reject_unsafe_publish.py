"""The publish gate must reject HTML that would be committed to GitHub Pages."""
from pathlib import Path

from scripts.reject_unsafe_publish import main, scan_paths, unsafe_marker


def test_unsafe_marker_catches_tags_and_handlers():
    assert unsafe_marker('{"proof_address": ""}') is None
    assert unsafe_marker('{"a": "<not-an-address>"}') == "<"
    assert unsafe_marker("onError = alert") == "onerror"
    assert unsafe_marker("javascript:void(0)") == "javascript:"


def test_scan_paths_names_the_bad_file(tmp_path: Path):
    good = tmp_path / "orderbook.json"
    good.write_text('{"offers": []}\n', encoding="utf-8")
    assert scan_paths([good]) == []

    bad = tmp_path / "snapshots" / "one.json"
    bad.parent.mkdir()
    bad.write_text('{"proof_address": "<x>"}\n', encoding="utf-8")
    hits = scan_paths([good, bad.parent])
    assert len(hits) == 1
    assert "one.json" in hits[0]
    assert main([str(bad)]) == 1
    assert main([str(good)]) == 0

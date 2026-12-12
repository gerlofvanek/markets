"""Tests for plain stats artifact generation."""
import io
import json
import os
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from scripts import plain_stats  # noqa: E402


@pytest.fixture
def book():
    path = os.path.join(ROOT, "orderbook.json")
    if not os.path.isfile(path):
        pytest.skip("orderbook.json not present")
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def test_pair_file_slug_rejects_path_and_html():
    assert plain_stats.pair_file_slug("BTC", "XMR") == "BTC-XMR"
    assert plain_stats.pair_file_slug("?12", "BTC") == "?12-BTC"
    assert plain_stats.pair_file_slug("../BTC", "XMR") is None
    assert plain_stats.pair_file_slug("<not-a-ticker>", "XMR") is None


def test_feed_xml_escapes_description(monkeypatch):
    monkeypatch.setattr(
        plain_stats, "render_now_section",
        lambda *a, **k: "see <x> and ]]>",
    )
    xml = plain_stats.build_feed_xml({"timestamp": 1, "updated_at": "t"}, [], {})
    assert "<![CDATA[" not in xml
    assert "<x>" not in xml
    assert "&lt;x&gt;" in xml
    assert "]]&gt;" in xml


def test_build_stats_txt_contains_sections(book):
    offers = plain_stats.live_offers(book)
    text = plain_stats.build_stats_txt(book, offers, {}, [], int(book["timestamp"]))
    assert "Now" in text
    assert "Top pairs" in text
    assert "Liquidity by coin" in text
    assert "Offer freshness" in text


def test_offer_nets_and_counts():
    seen_both = {"networks": ["smsg", "nostr"], "seen_on": ["nostr"]}
    assert plain_stats.offer_nets(seen_both) == ["smsg", "nostr"]
    assert plain_stats.format_offer_nets(seen_both) == "(SMSG) Nostr"
    legacy = {"coin_from": "BTC"}
    assert plain_stats.offer_nets(legacy) == ["smsg"]
    assert plain_stats.format_offer_nets(legacy) == "SMSG"
    counts = plain_stats.count_offers_by_seen([
        {"seen_on": ["smsg", "nostr"]},
        {"seen_on": ["simplex"]},
        {},
    ])
    assert counts == {"smsg": 2, "nostr": 1, "simplex": 1}
    assert "SMSG 2" in plain_stats.format_net_counts(counts)


def test_fetch_prices_llama_without_key(monkeypatch):
    monkeypatch.delenv("COINGECKO_DEMO_API_KEY", raising=False)
    payload = {
        "coins": {
            "coingecko:bitcoin": {"price": 100.5},
            "coingecko:monero": {"price": 2},
        }
    }

    seen = []

    def fake_urlopen(req, timeout=15):
        seen.append(req.full_url)
        if "api.coingecko.com" in req.full_url:
            # Only the coins DefiLlama did not price are asked of CoinGecko.
            assert req.get_header("X-cg-demo-api-key") is None
            asked = req.full_url.split("ids=")[1].split("&")[0].split(",")
            assert "bitcoin" not in asked and "monero" not in asked and "wownero" in asked
            return io.BytesIO(json.dumps({"wownero": {"usd": 0.04}, "bitcoin": {"usd": 1}}).encode())
        assert "coins.llama.fi/prices/current/" in req.full_url
        assert "coingecko:bitcoin" in req.full_url
        return io.BytesIO(json.dumps(payload).encode())

    monkeypatch.setattr(plain_stats.urllib.request, "urlopen", fake_urlopen)
    prices = plain_stats.fetch_prices()
    assert prices["bitcoin"] == 100.5
    assert prices["monero"] == 2.0
    assert prices["wownero"] == 0.04
    assert len(seen) == 2


def test_fetch_prices_survives_keyless_coingecko_refusal(monkeypatch):
    monkeypatch.delenv("COINGECKO_DEMO_API_KEY", raising=False)

    def fake_urlopen(req, timeout=15):
        if "api.coingecko.com" in req.full_url:
            raise plain_stats.urllib.error.HTTPError(req.full_url, 429, "Too Many Requests", None, None)
        return io.BytesIO(json.dumps({"coins": {"coingecko:bitcoin": {"price": 7}}}).encode())

    monkeypatch.setattr(plain_stats.urllib.request, "urlopen", fake_urlopen)
    prices = plain_stats.fetch_prices()
    assert prices == {"bitcoin": 7.0}


def test_fetch_prices_demo_key_then_fills_gaps(monkeypatch):
    monkeypatch.setenv("COINGECKO_DEMO_API_KEY", "demo-key")
    seen = []

    def fake_urlopen(req, timeout=15):
        seen.append(req.full_url)
        if "api.coingecko.com" in req.full_url:
            assert req.get_header("X-cg-demo-api-key") == "demo-key"
            body = {"bitcoin": {"usd": 90}}
        else:
            body = {"coins": {"coingecko:monero": {"price": 3}}}
        return io.BytesIO(json.dumps(body).encode())

    monkeypatch.setattr(plain_stats.urllib.request, "urlopen", fake_urlopen)
    prices = plain_stats.fetch_prices()
    assert prices["bitcoin"] == 90.0
    assert prices["monero"] == 3.0
    assert any("api.coingecko.com" in u for u in seen)
    assert any("coins.llama.fi" in u for u in seen)


def test_build_summary_includes_prices(book):
    offers = plain_stats.live_offers(book)
    summary = plain_stats.build_summary(book, offers, {"bitcoin": 100000.0})
    assert "usd_prices" in summary
    assert summary["usd_prices"].get("BTC") == 100000.0


def test_render_diff_pair_churn():
    manifest = [
        {"file": "a.json", "active_offers": 10, "num_offers": 20, "pair_counts": {"BTC/LTC": 3}},
        {"file": "b.json", "active_offers": 12, "num_offers": 22, "pair_counts": {"BTC/LTC": 5, "XMR/BTC": 1}},
    ]
    diff = plain_stats.render_diff_section(manifest)
    assert "pair offer churn" in diff
    assert "BTC/LTC" in diff


def test_build_ops_data(book):
    health = {"ok": True, "msgs_received": 100, "msg_rate_per_s": 10.0, "duration_s": 10}
    manifest = [{"active_offers": 90, "msg_rate_per_s": 8.0, "revokes_invalid_sig": 0}] * 5
    ops = plain_stats.build_ops_data(book, health, manifest, int(book["timestamp"]))
    assert ops["threat_label"] in ("LOW", "WATCH", "ELEVATED", "HIGH")
    assert "alerts" in ops
    assert "maker_watch" in ops
    assert "scores" in ops


def test_build_ops_data_invalid_revokes(book):
    book = dict(book)
    book["stats"] = dict(book.get("stats") or {})
    book["stats"]["revokes_invalid_sig"] = 2
    ops = plain_stats.build_ops_data(book, {"ok": True, "msgs_received": 1}, [], int(book["timestamp"]))
    assert ops["threat_level"] >= 3
    assert any("Invalid revokes" in a["msg"] for a in ops["alerts"])


def test_render_offer_diff():
    old = {
        "timestamp": 1000,
        "updated_at": "old",
        "offers": [
            {"msg_id": "a", "coin_from": "BTC", "coin_to": "LTC", "amount_from_str": "1",
             "timestamp": 900, "time_valid": 500},
            {"msg_id": "b", "coin_from": "XMR", "coin_to": "BTC", "amount_from_str": "2",
             "timestamp": 900, "time_valid": 500},
        ],
    }
    new = {
        "timestamp": 1100,
        "updated_at": "new",
        "offers": [
            {"msg_id": "a", "coin_from": "BTC", "coin_to": "LTC", "amount_from_str": "1",
             "timestamp": 900, "time_valid": 500},
            {"msg_id": "c", "coin_from": "LTC", "coin_to": "BTC", "amount_from_str": "3",
             "timestamp": 1000, "time_valid": 500},
        ],
    }
    diff = plain_stats.render_offer_diff(old, new)
    assert "offer-level churn" in diff
    assert "appeared     1" in diff
    assert "vanished     1" in diff
    assert "still active: 1" in diff


def test_stats_txt_golden_structure(book):
    offers = plain_stats.live_offers(book)
    now = int(book["timestamp"])
    text = plain_stats.build_stats_txt(book, offers, {}, [], now)
    lines = text.splitlines()
    assert lines[0] == "plain text market stats"
    assert "BasicSwap · SMSG · Nostr · SimpleX" in text
    section_order = ["Now", "Top pairs", "Liquidity by coin", "Offer freshness", "New offers · 24h", "Top addresses"]
    positions = [text.index(s) for s in section_order]
    assert positions == sorted(positions)
    assert text.rstrip().endswith("full view: /")
    assert "=" * plain_stats.RULE_MIN in text


def test_build_bulletins_manifest(tmp_path):
    bdir = tmp_path / "bulletins"
    bdir.mkdir()
    (bdir / "2026-07-27.txt").write_text("daily\n", encoding="utf-8")
    (bdir / "week-2026-W31.txt").write_text("weekly\n", encoding="utf-8")
    manifest = plain_stats.build_bulletins_manifest(str(bdir))
    assert len(manifest) == 2
    kinds = {e["kind"] for e in manifest}
    assert kinds == {"daily", "weekly"}


def test_generate_plain_artifacts(tmp_path, book):
    out = str(tmp_path / "plain")
    manifest = os.path.join(ROOT, "snapshots", "manifest.json")
    plain_stats.generate_plain_artifacts(
        book, out, manifest_path=manifest if os.path.isfile(manifest) else None,
        fetch_usd=False, repo_root=str(tmp_path),
    )
    assert os.path.isfile(os.path.join(out, "stats.txt"))
    assert os.path.isfile(os.path.join(out, "summary.json"))
    assert os.path.isfile(os.path.join(out, "feed.json"))
    assert os.path.isfile(os.path.join(tmp_path, "status.txt"))
    assert os.path.isfile(os.path.join(tmp_path, "stats.txt"))
    bulletins_manifest = os.path.join(out, "bulletins", "manifest.json")
    if os.path.isfile(bulletins_manifest):
        with open(bulletins_manifest, encoding="utf-8") as f:
            assert "bulletins" in json.load(f)
    pairs_dir = os.path.join(out, "pairs")
    if os.path.isdir(pairs_dir):
        assert any(f.endswith(".txt") for f in os.listdir(pairs_dir))


PRICES = {"bitcoin": 47500.0, "monero": 334.0, "litecoin": 38.0}


def _offer(cf, ct, af, at, ts=1_800_000_000, tv=1200, **kw):
    return {"coin_from": cf, "coin_to": ct, "amount_from_str": str(af),
            "amount_to_str": str(at), "timestamp": ts, "time_valid": tv, **kw}


def test_off_market_offers_do_not_set_the_spread():
    """A dust ask at 0.00025 XMR per BTC used to make BTC/XMR read -200%."""
    offers = [
        _offer("XMR", "BTC", 100, 0.7302),      # bid: 136.9 XMR per BTC
        _offer("BTC", "XMR", 0.1, 14.4),        # ask: 144 XMR per BTC
        _offer("BTC", "XMR", 0.001, 0.00000025),  # junk ask
    ]
    assert plain_stats.pair_spread(offers, "BTC", "XMR") < 0       # without prices: crossed
    sp = plain_stats.pair_spread(offers, "BTC", "XMR", PRICES)
    bid, ask = 100 / 0.7302, 144.0
    assert sp == pytest.approx((ask - bid) / ((ask + bid) / 2) * 100)
    assert plain_stats.spread_word(-1.0) == "crossed"


def test_offer_usd_falls_back_to_the_asked_coin():
    wow = _offer("WOW", "LTC", 1000, 10)
    assert plain_stats.offer_usd(wow, PRICES) == pytest.approx(380.0)
    assert plain_stats.offer_usd(_offer("WOW", "PART", 1, 1), PRICES) == 0.0


def test_snapshot_around_needs_a_live_snapshot_near_24h_ago():
    now = 1_800_000_000
    old_schema = {"ts": now - 86400, "active_offers": 5}
    six_hours = {"ts": now - 6 * 3600, "schema": 2, "active_offers": 7}
    assert plain_stats.snapshot_around([old_schema, six_hours], now - 86400) is None
    near = {"ts": now - 86400 + 600, "schema": 2, "active_offers": 9}
    assert plain_stats.snapshot_around([old_schema, near, six_hours], now - 86400) is near


def test_liquidity_delta_uses_todays_prices():
    """Both books are valued at today's prices, so a price move alone is no change."""
    offers = [_offer("XMR", "BTC", 10, 0.07)]
    past = {"live_amounts": {"XMR": 5.0}}
    assert plain_stats.liquidity_delta_pct(offers, PRICES, past) == pytest.approx(100.0)
    assert plain_stats.liquidity_delta_pct(offers, PRICES, None) is None


def test_now_section_has_no_makers_or_firm_tip(book):
    offers = plain_stats.live_offers(book)
    text = plain_stats.render_now_section(book, offers, PRICES, [], int(book["timestamp"]))
    assert "makers" not in text and "firm" not in text and "tip" not in text
    assert "listed size" in text and "live offers" in text


def test_stale_pair_files_are_removed(tmp_path, book):
    out = tmp_path / "plain"
    (out / "pairs").mkdir(parents=True)
    (out / "pairs" / "?19-PART.txt").write_text("stale\n", encoding="utf-8")
    plain_stats.generate_plain_artifacts(book, str(out), fetch_usd=False, repo_root=str(tmp_path))
    assert not (out / "pairs" / "?19-PART.txt").exists()

"""Tests for throttled_fetch. Run with: pytest test_throttled_fetch.py -v"""

import json
from unittest.mock import patch, MagicMock
from urllib.parse import urlparse

import pytest

from throttled_fetch.throttled_fetch import (
    parse_manifest, bin_by_key, split_oversized, pack_jobs,
    StemDownloader, DomainThrottle, Storage,
)
from curl_cffi import requests


def _group_for(item):
    return item.group or urlparse(item.url).netloc


# ---- parse_manifest: validation -----------------------------------------

def test_rejects_missing_keys():
    with pytest.raises(ValueError, match="is missing keys"):
        parse_manifest([{"doi": "a", "url": "https://x.test/1"}])


def test_rejects_invalid_url_scheme():
    with pytest.raises(ValueError, match="invalid URL"):
        parse_manifest([{"doi": "a", "url": "not-a-url", "stem": "s"}])
    with pytest.raises(ValueError, match="invalid URL"):
        parse_manifest([{"doi": "a", "url": "ftp://x.test/1", "stem": "s"}])


def test_rejects_duplicate_doi():
    with pytest.raises(ValueError, match="duplicate doi"):
        parse_manifest([
            {"doi": "a", "url": "https://x.test/1", "stem": "s1"},
            {"doi": "a", "url": "https://x.test/2", "stem": "s2"},
        ])


def test_rejects_duplicate_stem():
    with pytest.raises(ValueError, match="duplicate stem"):
        parse_manifest([
            {"doi": "a", "url": "https://x.test/1", "stem": "s"},
            {"doi": "b", "url": "https://x.test/2", "stem": "s"},
        ])


# ---- group: explicit override vs. lazily derived default -----------------

def test_group_defaults_to_url_netloc(tmp_path):
    manifest = parse_manifest([{"doi": "a", "url": "https://repo.test/a.pdf", "stem": "a"}])
    assert manifest[0].group is None
    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed")
    assert d.group_for(manifest[0]) == "repo.test"


def test_group_explicit_override_respected(tmp_path):
    manifest = parse_manifest([{"doi": "a", "url": "https://repo.test/a.pdf",
                                 "stem": "a", "group": "custom"}])
    assert manifest[0].group == "custom"
    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed")
    assert d.group_for(manifest[0]) == "custom"


# ---- Storage: isolated, no HTTP or threads -----------------------------

def test_storage_success_and_failure_roundtrip(tmp_path):
    storage = Storage(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed")
    storage.ensure_dirs()

    assert not storage.already_attempted("x1")
    storage.persist_success("x1", b"%PDF-fake")
    assert storage.already_attempted("x1")
    assert storage.success_path("x1").read_bytes() == b"%PDF-fake"

    storage.persist_failure("x2", url="https://a.test/x2.pdf", status=404, error=None)
    assert storage.already_attempted("x2")
    data = json.loads(storage.failure_path("x2").read_text())
    assert data["url"] == "https://a.test/x2.pdf"
    assert data["status"] == 404


def test_storage_configurable_extension(tmp_path):
    storage = Storage(output_dir=tmp_path, failed_dir=tmp_path, extension=".html")
    assert storage.extension == "html"
    assert storage.success_path("y").name == "y.html"


def test_retry_transient_failures_clears_only_status_null(tmp_path):
    storage = Storage(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed")
    storage.ensure_dirs()
    storage.persist_failure("real", url="https://a.test/1", status=404, error=None)
    storage.persist_failure("transient", url="https://a.test/2", status=None, error="dns error")

    n_cleared = storage.retry_transient_failures()

    assert n_cleared == 1
    assert not storage.failure_path("transient").exists()
    assert storage.failure_path("real").exists()  # genuine HTTP error left untouched


# ---- DomainThrottle -------------------------------------------------------

def test_domain_throttle_enforces_cooldown():
    import time
    throttle = DomainThrottle(cooldown_sec=0.1)
    t0 = time.monotonic()
    throttle.wait()  # first call: no wait
    t1 = time.monotonic()
    throttle.wait()  # second call: should wait ~0.1s
    t2 = time.monotonic()
    assert (t1 - t0) < 0.05
    assert 0.08 < (t2 - t1) < 0.25


# ---- split_oversized + pack_jobs -------------------------------------------

def _make_manifest(n, domain="big.test"):
    return parse_manifest([
        {"doi": f"10.1/{i}", "url": f"https://{domain}/{i}.pdf", "stem": f"s{i}"}
        for i in range(n)
    ])


def test_oversized_domain_splits_with_shared_throttle():
    manifest = _make_manifest(20)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3, key_fn=_group_for)
    big_jobs = [j for j in jobs if j.throttle is not None]

    assert len(big_jobs) > 1
    assert len({id(j.throttle) for j in big_jobs}) == 1  # one shared throttle object


def test_small_domain_stays_single_job_no_throttle():
    manifest = _make_manifest(3)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=100, key_fn=_group_for)
    assert len(jobs) == 1
    assert jobs[0].throttle is None


def test_pack_jobs_distributes_across_threads():
    manifest = _make_manifest(20)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3, key_fn=_group_for)
    thread_bins = pack_jobs(jobs, num_threads=4)
    assert len(thread_bins) == 4
    total_items = sum(len(job.items) for bin_ in thread_bins for job in bin_)
    assert total_items == 20


def test_pack_jobs_lpt_balances_bins():
    """LPT should distribute items roughly evenly across bins even with
    skewed input (one large group + many small ones)."""
    large = _make_manifest(50, domain="large.test")
    small_parts = [
        parse_manifest([{"doi": f"10.2/{i}", "url": f"https://s{i}.test/a.pdf", "stem": f"t{i}"}])
        for i in range(10)
    ]
    manifest = large + [item for part in small_parts for item in part]
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3, key_fn=_group_for)
    bins = pack_jobs(jobs, num_threads=4)
    totals = [sum(len(j.items) for j in b) for b in bins]
    assert max(totals) - min(totals) <= 15  # rough balance, not strict equality


def test_pack_jobs_preserves_shared_throttle():
    """Jobs that share a DomainThrottle before packing must still share
    the same throttle object (by identity) after pack_jobs."""
    manifest = _make_manifest(20)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3, key_fn=_group_for)
    throttled = [j for j in jobs if j.throttle is not None]
    assert len(throttled) > 1  # precondition: the split did occur

    bins = pack_jobs(jobs, num_threads=4)
    flat = [j for b in bins for j in b if j.throttle is not None]
    throttle_ids = {id(j.throttle) for j in flat}
    assert len(throttle_ids) == 1  # still one shared throttle object


# ---- BulkDownloader: download_one / run (mocked HTTP) ---------------------

def _fake_get_factory(behavior):
    """behavior: dict from url-substring to status_code, or 'raise'."""
    def fake_get(url, timeout=None):
        for key, code in behavior.items():
            if key in url:
                if code == "raise":
                    raise requests.exceptions.Timeout("simulated timeout")
                resp = MagicMock()
                resp.status_code = code
                if code == 200:
                    resp.content = b"%PDF-content"
                return resp
        resp = MagicMock()
        resp.status_code = 200
        resp.content = b"%PDF-default"
        return resp
    return fake_get


def test_run_reports_ok_failed_and_persists_files(tmp_path):
    manifest = parse_manifest([
        {"doi": "10.1/ok", "url": "https://a.test/ok.pdf", "stem": "ok"},
        {"doi": "10.1/missing", "url": "https://a.test/404.pdf", "stem": "missing"},
        {"doi": "10.1/timeout", "url": "https://a.test/timeout.pdf", "stem": "timeout"},
    ])
    fake_get = _fake_get_factory({"404": 404, "timeout": "raise"})

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01)
    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=fake_get):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
        results = d.run(pack_jobs(jobs, num_threads=2))

    assert sum(r.n_ok for r in results) == 1
    assert sum(r.n_failed for r in results) == 2
    assert (tmp_path / "pdfs" / "ok.pdf").exists()
    assert (tmp_path / "failed" / "missing.json").exists()
    assert (tmp_path / "failed" / "timeout.json").exists()


def test_rerun_is_idempotent_no_new_http_calls(tmp_path):
    manifest = _make_manifest(5)
    fake_get = _fake_get_factory({})

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01)
    jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
    thread_bins = pack_jobs(jobs, num_threads=2)

    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=fake_get):
        r1 = d.run(thread_bins)
    assert sum(r.n_ok for r in r1) == 5

    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=fake_get) as mock_get:
        r2 = d.run(thread_bins)
    assert sum(r.n_skipped for r in r2) == 5
    assert mock_get.call_count == 0


def test_202_retries_up_to_limit_then_fails(tmp_path):
    manifest = parse_manifest([{"doi": "10.1/p", "url": "https://a.test/p.pdf", "stem": "p"}])
    call_count = {"n": 0}

    def always_202(url, timeout=None):
        call_count["n"] += 1
        resp = MagicMock()
        resp.status_code = 202
        return resp

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01, max_202_retries=2, retry_delay_sec=0.01)
    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=always_202):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert call_count["n"] == 3  # 1 attempt + 2 retries
    assert results[0].n_failed == 1
    fail_json = json.loads(d.storage.failure_path("p").read_text())
    assert fail_json["retries"] == 2
    assert fail_json["status"] == 202


def test_202_then_200_counts_as_ok(tmp_path):
    manifest = parse_manifest([{"doi": "10.1/p", "url": "https://a.test/p.pdf", "stem": "p"}])
    call_count = {"n": 0}

    def pending_then_ok(url, timeout=None):
        call_count["n"] += 1
        resp = MagicMock()
        if call_count["n"] < 2:
            resp.status_code = 202
        else:
            resp.status_code = 200
            resp.content = b"%PDF-real"
        return resp

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01, max_202_retries=3, retry_delay_sec=0.01)
    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=pending_then_ok):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert results[0].n_ok == 1
    assert call_count["n"] == 2


def test_content_validator_rejects_fake_200(tmp_path):
    """Simulates a bot page that responds 200 with HTML instead of a PDF."""
    manifest = parse_manifest([{"doi": "10.1/fake", "url": "https://a.test/fake.pdf", "stem": "fake"}])

    def fake_200_html(url, timeout=None):
        resp = MagicMock()
        resp.status_code = 200
        resp.content = b"<html>Please verify you are human</html>"
        return resp

    is_pdf = lambda content: content.startswith(b"%PDF-")

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01, content_validator=is_pdf)
    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=fake_200_html):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert results[0].n_failed == 1
    assert not (tmp_path / "pdfs" / "fake.pdf").exists()
    fail_json = json.loads(d.storage.failure_path("fake").read_text())
    assert fail_json["status"] == 200
    assert "content_validator" in fail_json["error"]


def test_no_content_validator_by_default_accepts_anything(tmp_path):
    """Without a validator (default), behavior is unchanged — any 200 is 'ok'."""
    manifest = parse_manifest([{"doi": "10.1/x", "url": "https://a.test/x.pdf", "stem": "x"}])

    def fake_200_anything(url, timeout=None):
        resp = MagicMock()
        resp.status_code = 200
        resp.content = b"not really a pdf, but no validator is set"
        return resp

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01)  # content_validator not set
    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=fake_200_anything):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert results[0].n_ok == 1
    assert (tmp_path / "pdfs" / "x.pdf").exists()

def test_build_report_columns_and_categories(tmp_path):
    manifest = parse_manifest([
        {"doi": "10.1/ok", "url": "https://a.test/ok.pdf", "stem": "ok"},
        {"doi": "10.1/bad", "url": "https://a.test/404.pdf", "stem": "bad"},
        {"doi": "10.1/never", "url": "https://a.test/never.pdf", "stem": "never"},
    ])
    fake_get = _fake_get_factory({"404": 404})

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01)
    with patch("throttled_fetch.throttled_fetch.requests.Session.get", side_effect=fake_get):
        jobs = split_oversized(manifest[:2], cooldown_sec=0.01, max_seconds=100, key_fn=_group_for)
        d.run(pack_jobs(jobs, num_threads=2))

    report = d.build_report(manifest)

    assert set(report.columns) >= {"doi", "stem", "url", "group", "status", "http_status", "error"}
    assert report.loc[report.stem == "ok", "status"].item() == "ok"
    assert report.loc[report.stem == "bad", "http_status"].item() == 404
    assert report.loc[report.stem == "never", "status"].item() == "not_attempted"

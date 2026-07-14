"""Tests for throttled_fetch. Kør med: pytest test_throttled_fetch.py -v"""

import json
from unittest.mock import patch, MagicMock

import pytest

from throttled_fetch import (
    parse_manifest, default_group, bin_by_key, split_oversized, pack_jobs,
    StemDownloader, DomainThrottle, Storage, requests,
)


# ---- parse_manifest: validering -----------------------------------------

def test_rejects_missing_keys():
    with pytest.raises(ValueError, match="mangler nøgler"):
        parse_manifest([{"doi": "a", "url": "https://x.test/1"}])


def test_rejects_invalid_url_scheme():
    with pytest.raises(ValueError, match="ugyldig URL"):
        parse_manifest([{"doi": "a", "url": "not-a-url", "stem": "s"}])
    with pytest.raises(ValueError, match="ugyldig URL"):
        parse_manifest([{"doi": "a", "url": "ftp://x.test/1", "stem": "s"}])


def test_rejects_duplicate_doi():
    with pytest.raises(ValueError, match="duplikeret doi"):
        parse_manifest([
            {"doi": "a", "url": "https://x.test/1", "stem": "s1"},
            {"doi": "a", "url": "https://x.test/2", "stem": "s2"},
        ])


def test_rejects_duplicate_stem():
    with pytest.raises(ValueError, match="duplikeret stem"):
        parse_manifest([
            {"doi": "a", "url": "https://x.test/1", "stem": "s"},
            {"doi": "b", "url": "https://x.test/2", "stem": "s"},
        ])


# ---- group: eksplicit override vs. dovent afledt default -----------------

def test_group_defaults_to_url_netloc():
    manifest = parse_manifest([{"doi": "a", "url": "https://repo.test/a.pdf", "stem": "a"}])
    assert manifest[0].group is None
    assert default_group(manifest[0]) == "repo.test"


def test_group_explicit_override_respected():
    manifest = parse_manifest([{"doi": "a", "url": "https://repo.test/a.pdf",
                                 "stem": "a", "group": "custom"}])
    assert manifest[0].group == "custom"
    assert default_group(manifest[0]) == "custom"


# ---- Storage: isoleret, uden HTTP eller tråde -----------------------------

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
    storage.persist_failure("transient", url="https://a.test/2", status=None, error="dns fejl")

    n_cleared = storage.retry_transient_failures()

    assert n_cleared == 1
    assert not storage.failure_path("transient").exists()
    assert storage.failure_path("real").exists()  # ægte HTTP-fejl urørt


# ---- DomainThrottle -------------------------------------------------------

def test_domain_throttle_enforces_cooldown():
    import time
    throttle = DomainThrottle(cooldown_sec=0.1)
    t0 = time.monotonic()
    throttle.wait()  # første kald: ingen ventetid
    t1 = time.monotonic()
    throttle.wait()  # andet kald: skal vente ~0.1s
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
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3)
    big_jobs = [j for j in jobs if j.throttle is not None]

    assert len(big_jobs) > 1
    assert len({id(j.throttle) for j in big_jobs}) == 1  # ét delt throttle-objekt


def test_small_domain_stays_single_job_no_throttle():
    manifest = _make_manifest(3)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=100)
    assert len(jobs) == 1
    assert jobs[0].throttle is None


def test_pack_jobs_distributes_across_threads():
    manifest = _make_manifest(20)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3)
    thread_bins = pack_jobs(jobs, num_threads=4)
    assert len(thread_bins) == 4
    total_items = sum(len(job.items) for bin_ in thread_bins for job in bin_)
    assert total_items == 20


# ---- BulkDownloader: download_one / run (mocket HTTP) ---------------------

def _fake_get_factory(behavior):
    """behavior: dict fra url-substring til status_code, eller 'raise'."""
    def fake_get(url, timeout=None):
        for key, code in behavior.items():
            if key in url:
                if code == "raise":
                    raise requests.exceptions.Timeout("simuleret timeout")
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
    with patch("curl_cffi.requests.Session.get", side_effect=fake_get):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100)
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
    jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100)
    thread_bins = pack_jobs(jobs, num_threads=2)

    with patch("curl_cffi.requests.Session.get", side_effect=fake_get):
        r1 = d.run(thread_bins)
    assert sum(r.n_ok for r in r1) == 5

    with patch("curl_cffi.requests.Session.get", side_effect=fake_get) as mock_get:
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
    with patch("curl_cffi.requests.Session.get", side_effect=always_202):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert call_count["n"] == 3  # 1 forsøg + 2 retries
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
    with patch("curl_cffi.requests.Session.get", side_effect=pending_then_ok):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert results[0].n_ok == 1
    assert call_count["n"] == 2


def test_content_validator_rejects_fake_200(tmp_path):
    """Simulerer en bot-side der svarer 200 med HTML i stedet for en PDF."""
    manifest = parse_manifest([{"doi": "10.1/fake", "url": "https://a.test/fake.pdf", "stem": "fake"}])

    def fake_200_html(url, timeout=None):
        resp = MagicMock()
        resp.status_code = 200
        resp.content = b"<html>Please verify you are human</html>"
        return resp

    is_pdf = lambda content: content.startswith(b"%PDF-")

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01, content_validator=is_pdf)
    with patch("curl_cffi.requests.Session.get", side_effect=fake_200_html):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100)
        results = d.run(pack_jobs(jobs, num_threads=1))

    assert results[0].n_failed == 1
    assert not (tmp_path / "pdfs" / "fake.pdf").exists()
    fail_json = json.loads(d.storage.failure_path("fake").read_text())
    assert fail_json["status"] == 200
    assert "content_validator" in fail_json["error"]


def test_no_content_validator_by_default_accepts_anything(tmp_path):
    """Uden validator (default) er adfærden uændret — enhver 200 er 'ok'."""
    manifest = parse_manifest([{"doi": "10.1/x", "url": "https://a.test/x.pdf", "stem": "x"}])

    def fake_200_anything(url, timeout=None):
        resp = MagicMock()
        resp.status_code = 200
        resp.content = b"ikke rigtig en pdf, men ingen validator er sat"
        return resp

    d = StemDownloader(output_dir=tmp_path / "pdfs", failed_dir=tmp_path / "failed",
                        cooldown_sec=0.01)  # content_validator ikke angivet
    with patch("curl_cffi.requests.Session.get", side_effect=fake_200_anything):
        jobs = split_oversized(manifest, cooldown_sec=0.01, max_seconds=100)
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
    with patch("curl_cffi.requests.Session.get", side_effect=fake_get):
        jobs = split_oversized(manifest[:2], cooldown_sec=0.01, max_seconds=100)
        d.run(pack_jobs(jobs, num_threads=2))

    report = d.build_report(manifest)

    assert set(report.columns) >= {"doi", "stem", "url", "group", "status", "http_status", "error"}
    assert report.loc[report.stem == "ok", "status"].item() == "ok"
    assert report.loc[report.stem == "bad", "http_status"].item() == 404
    assert report.loc[report.stem == "never", "status"].item() == "not_attempted"

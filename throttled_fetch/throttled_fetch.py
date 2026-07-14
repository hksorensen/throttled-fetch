"""
throttled_fetch — domain-partitioned, threaded, filesystem-cached bulk downloader.

Rate-limited, threaded bulk download of files spread across many
different servers (e.g. PDFs from publisher URLs). Groups manifest
items by server (default: URL host), assigns one thread per group
(or several for oversized groups, sharing a cooldown), and uses the
filesystem itself as a cache — a rerun only attempts what has not yet
been marked as fetched or failed.

Best suited to corpora spread across many domains. For a single-domain
corpus (e.g. arXiv only), thread parallelism gives no real advantage
over simple sequential fetching with a cooldown — see DomainThrottle
for why.

Example:

    from pathlib import Path
    from throttled_fetch import parse_manifest, StemDownloader

    records = [...]  # list of dicts with doi/url/stem (+ optional group)
    manifest = parse_manifest(records)

    downloader = StemDownloader(
        output_dir=Path("/Volumes/ExtDisk/diagram-transitions/pdfs"),
        failed_dir=Path("/Volumes/ExtDisk/diagram-transitions/failed"),
        cooldown_sec=1.5,
    )
    thread_bins = downloader.prepare(manifest, num_threads=16, max_seconds=20 * 60)
    results = downloader.run(thread_bins)
    report = downloader.build_report(manifest)
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from urllib.parse import urlparse
import json
import logging
import math
import threading
import time

from curl_cffi import requests
from tqdm import tqdm

logger = logging.getLogger(__name__)


# ---- 1) Manifest -------------------------------------------------------

REQUIRED_KEYS = {"doi", "url", "stem"}


@dataclass(frozen=True)
class ManifestItem:
    doi: str
    url: str
    stem: str
    group: str | None = None  # explicit override; default is derived lazily, see BulkDownloader.group_for


def parse_manifest(records: list[dict]) -> list[ManifestItem]:
    """Validate and convert raw dicts (e.g. from JSON/pandas) into ManifestItem.
    Fails early on missing keys, invalid URL, or duplicated doi/stem — cheap
    to catch here (O(n)) rather than letting it slip through as a cryptic
    curl_cffi error or filename collision later.
    """
    items: list[ManifestItem] = []
    seen_dois: set[str] = set()
    seen_stems: set[str] = set()

    for i, r in enumerate(records):
        missing = REQUIRED_KEYS - r.keys()
        if missing:
            raise ValueError(f"record {i} is missing keys: {missing}")

        doi, stem, url = r["doi"], r["stem"], r["url"]

        if urlparse(url).scheme not in ("http", "https"):
            raise ValueError(f"record {i} has an invalid URL (missing http/https): {url!r}")
        if doi in seen_dois:
            raise ValueError(f"duplicate doi: {doi!r}")
        if stem in seen_stems:
            raise ValueError(f"duplicate stem: {stem!r}")
        seen_dois.add(doi)
        seen_stems.add(stem)

        items.append(ManifestItem(doi=doi, url=url, stem=stem, group=r.get("group")))

    return items


# ---- 2) Generic LPT binning (independent of download logic) -------------

def bin_by_key(items, key_fn, n_bins: int, weight_fn=None) -> list[list]:
    """Distribute items into n_bins lists via Longest-Processing-Time-first,
    grouped by key_fn (items sharing a key are NEVER split across multiple
    bins). weight_fn defaults to 1 per item (i.e. counts items).
    """
    weight_fn = weight_fn or (lambda _: 1)

    groups: dict = {}
    for item in items:
        groups.setdefault(key_fn(item), []).append(item)

    group_weights = [
        (key, group, sum(weight_fn(i) for i in group))
        for key, group in groups.items()
    ]
    group_weights.sort(key=lambda t: t[2], reverse=True)

    bins: list[list] = [[] for _ in range(n_bins)]
    bin_totals = [0.0] * n_bins

    for _, group, weight in group_weights:
        i = min(range(n_bins), key=lambda b: bin_totals[b])
        bins[i].extend(group)
        bin_totals[i] += weight

    return bins


# ---- 3) Cooldown coordination for split domains ---------------------

@dataclass
class DomainThrottle:
    """Shared cooldown state for a single domain that has been split
    across multiple threads. Used ONLY for oversized domains — regular
    bins have exclusive access to their domain within their own thread
    and don't need this.
    """
    cooldown_sec: float
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _last_call: float = field(default=0.0)

    def wait(self) -> None:
        with self._lock:
            remaining = self.cooldown_sec - (time.monotonic() - self._last_call)
            if remaining > 0:
                time.sleep(remaining)
            self._last_call = time.monotonic()


@dataclass
class Job:
    """A single unit of execution: a list of ManifestItems plus an optional
    shared throttle (set if several Jobs share the same group, i.e. the
    domain has been split across multiple threads).
    """
    items: list[ManifestItem]
    throttle: DomainThrottle | None = None


# ---- 4) Binning pipeline -------------------------------------------------

def split_oversized(
    manifest: list[ManifestItem],
    cooldown_sec: float,
    max_seconds: float,
    key_fn: Callable[[ManifestItem], str],
) -> list[Job]:
    """Group manifest by key_fn. Groups whose expected duration
    (n_items * cooldown_sec) exceeds max_seconds are split into k
    roughly equal Jobs sharing one DomainThrottle. Other groups become
    a single Job with no throttle (thread-exclusive access, a plain
    sleep is enough).
    """
    groups: dict[str, list[ManifestItem]] = {}
    for item in manifest:
        groups.setdefault(key_fn(item), []).append(item)

    jobs: list[Job] = []
    for group in groups.values():
        expected_seconds = len(group) * cooldown_sec
        if expected_seconds <= max_seconds:
            jobs.append(Job(items=group, throttle=None))
            continue

        k = math.ceil(expected_seconds / max_seconds)
        throttle = DomainThrottle(cooldown_sec)
        chunk_size = math.ceil(len(group) / k)
        for start in range(0, len(group), chunk_size):
            jobs.append(Job(items=group[start:start + chunk_size], throttle=throttle))

    return jobs


def pack_jobs(jobs: list[Job], num_threads: int) -> list[list[Job]]:
    """Distribute Jobs across num_threads thread-bins using
    Longest-Processing-Time-first (LPT). Each Job is an atomic unit;
    Jobs sharing a DomainThrottle may safely land in the same bin
    (they execute sequentially in that thread, which is harmless).
    """
    sorted_jobs = sorted(jobs, key=lambda j: len(j.items), reverse=True)
    bins: list[list[Job]] = [[] for _ in range(num_threads)]
    bin_totals = [0] * num_threads

    for job in sorted_jobs:
        i = min(range(num_threads), key=lambda b: bin_totals[b])
        bins[i].append(job)
        bin_totals[i] += len(job.items)

    return bins


# ---- 5) Result ----------------------------------------------------------

@dataclass
class BinResult:
    n_ok: int = 0
    n_failed: int = 0
    n_skipped: int = 0


# ---- 6) Storage -----------------------------------------------------------

class Storage:
    """Filesystem-based storage: success = <id>.<extension> exists,
    failure = <id>.json exists. Separated from BulkDownloader so it can
    be tested in isolation without HTTP or threads.
    """

    def __init__(self, output_dir: Path, failed_dir: Path, extension: str = "pdf"):
        self.output_dir = Path(output_dir)
        self.failed_dir = Path(failed_dir)
        self.extension = extension.lstrip(".")

    def ensure_dirs(self) -> None:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.failed_dir.mkdir(parents=True, exist_ok=True)

    def success_path(self, id_: str) -> Path:
        return self.output_dir / f"{id_}.{self.extension}"

    def failure_path(self, id_: str) -> Path:
        return self.failed_dir / f"{id_}.json"

    def persist_success(self, id_: str, content: bytes) -> None:
        target = self.success_path(id_)
        tmp = target.with_suffix(target.suffix + ".tmp")
        tmp.write_bytes(content)
        tmp.rename(target)  # atomic — a crash mid-write does not produce a false cache-hit

    def persist_failure(self, id_: str, url: str, status: int | None,
                         error: str | None, **extra) -> None:
        payload = {
            "url": url,
            "status": status,
            "error": error,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        payload.update(extra)
        self.failure_path(id_).write_text(json.dumps(payload))

    def already_attempted(self, id_: str) -> bool:
        return self.success_path(id_).exists() or self.failure_path(id_).exists()

    def retry_transient_failures(self) -> int:
        """Clear marker files for connection-level failures (status=null in
        the JSON — DNS, TLS, timeout, etc.), so they are retried on the next
        run(). Does NOT touch genuine HTTP errors (404/403/...) — those are
        a signal about the URL itself, not about the network at this moment.
        Returns the number of cleared markers.
        """
        n_cleared = 0
        for marker in self.failed_dir.glob("*.json"):
            data = json.loads(marker.read_text())
            if data.get("status") is None:
                marker.unlink()
                n_cleared += 1
        return n_cleared


# ---- 7) Downloader (abstract) ---------------------------------------------

DEFAULT_HEADERS = {
    # Many publisher WAFs (Cloudflare/Akamai/PerimeterX) block the default
    # "python-requests/x.x" User-Agent regardless of whether the content is
    # actually open access — it's bot detection, not a license check.
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0.0.0 Safari/537.36"),
    "Accept": "application/pdf,*/*",
}


class BulkDownloader(ABC):
    """Base class for rate-limited, threaded bulk download with the
    filesystem as cache, via a Storage instance.

    Subclasses MUST implement `id_for`.
    """

    def __init__(self, output_dir: Path, failed_dir: Path,
                 cooldown_sec: float = 1.0, timeout: float = 30.0,
                 headers: dict | None = None, extension: str = "pdf",
                 max_202_retries: int = 3, retry_delay_sec: float = 5.0,
                 content_validator: Callable[[bytes], bool] | None = None):
        self.storage = Storage(output_dir, failed_dir, extension=extension)
        self.cooldown_sec = cooldown_sec
        self.timeout = timeout
        self.headers = {**DEFAULT_HEADERS, **(headers or {})}
        self.max_202_retries = max_202_retries
        self.retry_delay_sec = retry_delay_sec
        self.content_validator = content_validator

    @abstractmethod
    def id_for(self, item: ManifestItem) -> str:
        """Derive a path-safe filename (without extension) for a single manifest item."""

    # -- grouping -------------------------------------------------------------

    def group_for(self, item: ManifestItem) -> str:
        """Return the throttle-group key for an item.
        Default: explicit item.group override if set, otherwise URL netloc.
        Subclasses may override to implement custom grouping strategies.
        """
        return item.group or urlparse(item.url).netloc

    def prepare(
        self,
        manifest: list[ManifestItem],
        num_threads: int,
        max_seconds: float,
    ) -> list[list[Job]]:
        """Convenience: split_oversized + pack_jobs in one call."""
        jobs = split_oversized(manifest, self.cooldown_sec, max_seconds,
                                key_fn=self.group_for)
        return pack_jobs(jobs, num_threads)

    # -- core --------------------------------------------------------------

    def download_one(self, item: ManifestItem, session: requests.Session) -> str:
        """"ok" | "failed" | "skipped". Handles 200 (success, possibly
        rejected by content_validator), 202 (retry up to max_202_retries
        times — some publisher platforms generate the PDF on demand,
        others use 202 as a bot flare), other HTTP status codes, and
        network exceptions (all as "failed"). None of these may stop the
        rest of the thread.
        """
        id_ = self.id_for(item)
        if self.storage.already_attempted(id_):
            return "skipped"

        attempts_202 = 0
        while True:
            try:
                resp = session.get(item.url, timeout=self.timeout)
            except requests.exceptions.RequestException as e:
                self.storage.persist_failure(id_, item.url, status=None, error=str(e))
                return "failed"

            if resp.status_code == 200:
                if self.content_validator is not None and not self.content_validator(resp.content):
                    self.storage.persist_failure(
                        id_, item.url, status=200,
                        error="received 200, but content failed content_validator",
                    )
                    return "failed"
                self.storage.persist_success(id_, resp.content)
                return "ok"

            if resp.status_code == 202 and attempts_202 < self.max_202_retries:
                attempts_202 += 1
                time.sleep(self.retry_delay_sec)
                continue

            if resp.status_code == 202:
                self.storage.persist_failure(
                    id_, item.url, status=202,
                    error=f"exhausted {self.max_202_retries} attempts, still generating",
                    retries=attempts_202,
                )
                return "failed"

            self.storage.persist_failure(id_, item.url, status=resp.status_code, error=None)
            return "failed"

    def _run_thread_bin(self, jobs: list[Job], pbar: tqdm) -> BinResult:
        result = BinResult()
        with requests.Session(impersonate="chrome") as session:  # reuse connection per thread
            session.headers.update(self.headers)
            for job in jobs:
                for item in job.items:
                    status = self.download_one(item, session)
                    if status == "ok":
                        result.n_ok += 1
                    elif status == "failed":
                        result.n_failed += 1
                    else:
                        result.n_skipped += 1
                    pbar.update(1)
                    if status != "skipped":
                        (job.throttle.wait() if job.throttle is not None
                         else time.sleep(self.cooldown_sec))
        return result

    def build_report(self, manifest: list[ManifestItem]):
        """DataFrame overview of the whole manifest, derived from the
        current state of the filesystem. Columns: doi, stem, url, group,
        status ('ok'/'failed'/'not_attempted'), http_status, error.
        An exhausted 202 counts as 'failed' (bot flare, not a genuine wait
        — confirmed by a browser fetching the same URL fine), but
        'retries' is recorded in the failure JSON itself as diagnostics.
        Requires pandas (imported locally).
        """
        import pandas as pd

        rows = []
        for item in manifest:
            id_ = self.id_for(item)
            row = {"doi": item.doi, "stem": item.stem, "url": item.url,
                   "group": self.group_for(item)}
            if self.storage.success_path(id_).exists():
                row |= {"status": "ok", "http_status": 200, "error": None}
            elif self.storage.failure_path(id_).exists():
                data = json.loads(self.storage.failure_path(id_).read_text())
                row |= {"status": "failed", "http_status": data.get("status"),
                        "error": data.get("error")}
            else:
                row |= {"status": "not_attempted", "http_status": None, "error": None}
            rows.append(row)

        return pd.DataFrame(rows)

    def run(self, thread_bins: list[list[Job]]) -> list[BinResult]:
        self.storage.ensure_dirs()

        total = sum(len(job.items) for bin_ in thread_bins for job in bin_)
        pbar = tqdm(total=total, desc="Downloading", unit="pdf")

        results = []
        with ThreadPoolExecutor(max_workers=len(thread_bins)) as executor:
            futures = [executor.submit(self._run_thread_bin, bin_, pbar)
                       for bin_ in thread_bins]
            for f in as_completed(futures):
                try:
                    results.append(f.result())
                except Exception as e:
                    # Last line of defense: an unexpected error in the thread
                    # logic itself (not a single URL failure — download_one
                    # already handles those) must not cost the reporting for
                    # the rest of the batch.
                    logger.warning("a thread failed unexpectedly: %r", e)
                    results.append(BinResult())

        pbar.close()
        return results


# ---- 8) Concrete subclass: id via stem -------------------------------

class StemDownloader(BulkDownloader):
    """Uses ManifestItem.stem directly as the filename (already validated
    as unique by parse_manifest)."""

    def id_for(self, item: ManifestItem) -> str:
        return item.stem

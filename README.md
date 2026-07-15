# throttled-fetch

**Version:** 0.1.1
**Location:** `~/Documents/dh4pmp/packages/throttled-fetch`

A utility package for rate-limited HTTP requests with configurable throttling and retry logic.

---

## Installation

```bash
pip install -e packages/throttled-fetch
```

## Dependencies

| Package | Purpose |
|---|---|

Standard library only: —

---

<!-- BEGIN_API_DOCS -->
## API

### Classes

#### ManifestItem
Fields:
- `doi: str`
- `url: str`
- `stem: str`
- `group: str | None = None`

#### DomainThrottle
Shared cooldown state for a single domain that has been split across multiple threads. Used ONLY for oversized domains — regular bins have exclusive access to their domain within their own thread and don't need this.

Fields:
- `cooldown_sec: float`

Methods:
- `wait() -> None`

#### Job
A single unit of execution: a list of ManifestItems plus an optional shared throttle (set if several Jobs share the same group, i.e. the domain has been split across multiple threads).

Fields:
- `items: list[ManifestItem]`
- `throttle: DomainThrottle | None = None`

#### BinResult
Fields:
- `n_ok: int = 0`
- `n_failed: int = 0`
- `n_skipped: int = 0`

#### Storage
Filesystem-based storage: success = `<id>.<extension>` exists, failure = `<id>.json` exists. Separated from BulkDownloader so it can be tested in isolation without HTTP or threads.

Methods:
- `ensure_dirs() -> None`
- `success_path(id_: str) -> Path`
- `failure_path(id_: str) -> Path`
- `persist_success(id_: str, content: bytes) -> None`
- `persist_failure(id_: str, url: str, status: int | None, error: str | None, **extra) -> None`
- `already_attempted(id_: str) -> bool`
- `retry_transient_failures() -> int` — Clear marker files for connection-level failures (status=null in the JSON — DNS, TLS, timeout, etc.), so they are retried on the next run(). Does NOT touch genuine HTTP errors (404/403/...). Returns the number of cleared markers.

#### BulkDownloader
Base class for rate-limited, threaded bulk download with the filesystem as cache, via a Storage instance. Subclasses MUST implement `id_for`.

Methods:
- `id_for(item: ManifestItem) -> str` — Derive a path-safe filename (without extension) for a single manifest item.
- `group_for(item: ManifestItem) -> str` — Return the throttle-group key for an item. Default: explicit item.group override if set, otherwise URL netloc. Subclasses may override to implement custom grouping strategies.
- `prepare(manifest: list[ManifestItem], num_threads: int, max_seconds: float) -> list[list[Job]]` — Convenience: split_oversized + pack_jobs in one call.
- `download_one(item: ManifestItem, session: requests.Session) -> str` — "ok" | "failed" | "skipped". Handles 200 (success, possibly rejected by content_validator), 202 (retry up to max_202_retries times), other HTTP status codes, and network exceptions (all as "failed"). None of these may stop the rest of the thread.
- `build_report(manifest: list[ManifestItem])` — DataFrame overview of the whole manifest, derived from the current state of the filesystem. Columns: doi, stem, url, group, status ('ok'/'failed'/'not_attempted'), http_status, error. An exhausted 202 counts as 'failed' but 'retries' is recorded in the failure JSON. Requires pandas (imported locally).
- `run(thread_bins: list[list[Job]]) -> list[BinResult]`

#### StemDownloader
Uses ManifestItem.stem directly as the filename (already validated as unique by parse_manifest).

Methods:
- `id_for(item: ManifestItem) -> str`

### Functions

#### parse_manifest
```python
parse_manifest(records: list[dict]) -> list[ManifestItem]
```
Validate and convert raw dicts (e.g. from JSON/pandas) into ManifestItem. Fails early on missing keys, invalid URL, or duplicated doi/stem — cheap to catch here (O(n)) rather than letting it slip through as a cryptic curl_cffi error or filename collision later.

#### bin_by_key
```python
bin_by_key(items, key_fn, n_bins: int, weight_fn=None) -> list[list]
```
Distribute items into n_bins lists via Longest-Processing-Time-first, grouped by key_fn (items sharing a key are NEVER split across multiple bins). weight_fn defaults to 1 per item (i.e. counts items).

#### split_oversized
```python
split_oversized(manifest: list[ManifestItem], cooldown_sec: float, max_seconds: float, key_fn: Callable[[ManifestItem], str]) -> list[Job]
```
Group manifest by key_fn. Groups whose expected duration (n_items * cooldown_sec) exceeds max_seconds are split into k roughly equal Jobs sharing one DomainThrottle. Other groups become a single Job with no throttle (thread-exclusive access, a plain sleep is enough).

#### pack_jobs
```python
pack_jobs(jobs: list[Job], num_threads: int) -> list[list[Job]]
```
Distribute Jobs across num_threads thread-bins using Longest-Processing-Time-first (LPT). Each Job is an atomic unit; Jobs sharing a DomainThrottle may safely land in the same bin (they execute sequentially in that thread, which is harmless).

### CLI

<!-- END_API_DOCS -->

---

## Minimal example

```python
from pathlib import Path
from throttled_fetch import parse_manifest, StemDownloader

records = [
    {"doi": "10.1000/xyz1", "url": "https://example.org/paper1.pdf", "stem": "paper1"},
    {"doi": "10.1000/xyz2", "url": "https://example.org/paper2.pdf", "stem": "paper2"},
]
manifest = parse_manifest(records)

downloader = StemDownloader(
    output_dir=Path("./pdfs"),
    failed_dir=Path("./failed"),
    cooldown_sec=1.5,
)
thread_bins = downloader.prepare(manifest, num_threads=4, max_seconds=20 * 60)
results = downloader.run(thread_bins)
report = downloader.build_report(manifest)
```

## Known limitations

<!-- Freetext — review manually on breaking changes -->

## Used by

<!-- Freetext — which projects import this package -->
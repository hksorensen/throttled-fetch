# throttled_fetch — spec: init, cleanup, and refactor

## Overview

New package `throttled_fetch` extracted from a notebook. The implementation
(`throttled_fetch/throttled_fetch.py`) and tests (`tests/test_throttled_fetch.py`)
already exist on disk. This session covers:

1. Add `throttled_fetch/__init__.py`
2. Add `curl_cffi` and `tqdm` to `pyproject.toml` dependencies; bump version to `0.1.1`
3. Fix stale module name in docstring (`bulk_downloader` → `throttled_fetch`)
4. Translate all docstrings to English
5. Move `default_group` logic into `BulkDownloader` as `group_for(self, item) -> str`
6. Rewrite `pack_jobs` as direct LPT without routing through `bin_by_key`
7. Fix patch path in tests
8. Add two new tests for `pack_jobs` / throttle integrity

---

## 1. `throttled_fetch/__init__.py` (new file)

```python
"""throttled_fetch — domain-partitioned, threaded, filesystem-cached bulk downloader."""

from importlib.metadata import version, PackageNotFoundError

try:
    __version__ = version("throttled_fetch")
except PackageNotFoundError:
    __version__ = "unknown"

from throttled_fetch.throttled_fetch import (
    BulkDownloader,
    parse_manifest,
    ManifestItem,
)

__all__ = ["__version__", "BulkDownloader", "parse_manifest", "ManifestItem"]
```

`StemDownloader` is intentionally not exported — users subclass `BulkDownloader` directly.

---

## 2. `pyproject.toml`

- Bump `version` from `0.1.0` to `0.1.1`
- Add to `dependencies`:
  ```toml
  "curl_cffi",
  "tqdm",
  ```

---

## 3. Docstring fix in `throttled_fetch/throttled_fetch.py`

In the module-level docstring, replace:

```python
from bulk_downloader import (
    parse_manifest, split_oversized, pack_jobs, StemDownloader,
)
```

with:

```python
from throttled_fetch import (
    parse_manifest, split_oversized, pack_jobs, StemDownloader,
)
```

---

## 4. Translate all docstrings to English

Translate every docstring in `throttled_fetch/throttled_fetch.py` to English.
This includes the module docstring, all class docstrings, and all function
docstrings. Preserve meaning and technical detail exactly — do not summarise
or omit. Danish inline comments in code may also be translated, but
this is lower priority.

---

## 5. `group_for` as instance method on `BulkDownloader`

Remove the module-level `default_group` function. Add `group_for` as an
overridable instance method on `BulkDownloader`:

```python
def group_for(self, item: ManifestItem) -> str:
    """Return the throttle-group key for an item.
    Default: explicit item.group override if set, otherwise URL netloc.
    Subclasses may override to implement custom grouping strategies.
    """
    return item.group or urlparse(item.url).netloc
```

Update all call sites that currently call `default_group(item)` to call
`self.group_for(item)` instead. Affected sites:

- `split_oversized` — currently takes `key_fn=default_group`; it must now
  receive `key_fn` as a callable passed in from the downloader. Signature
  becomes:
  ```python
  def split_oversized(
      manifest: list[ManifestItem],
      cooldown_sec: float,
      max_seconds: float,
      key_fn: Callable[[ManifestItem], str],
  ) -> list[Job]:
  ```
  Remove the `key_fn=default_group` default — callers must pass it explicitly.

- `BulkDownloader` must pass `key_fn=self.group_for` when calling
  `split_oversized`. Add a convenience method:
  ```python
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
  ```

- `build_report` currently calls `default_group(item)` for the `group` column.
  Update to `self.group_for(item)`.

`default_group` is removed entirely — it is not exported.

---

## 6. Rewrite `pack_jobs` as direct LPT

Replace the current `pack_jobs` implementation with a direct LPT loop.
`bin_by_key` is kept as an internal utility but is no longer called by
`pack_jobs`.

```python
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
```

---

## 7. Fix patch path in tests

All `patch(...)` calls in `tests/test_throttled_fetch.py` currently target
`curl_cffi.requests.Session.get`. Replace with:

```python
patch("throttled_fetch.throttled_fetch.requests.Session.get", ...)
```

Also update the import in the test file: remove `requests` from the
`from throttled_fetch import (...)` line — it is an internal dependency,
not part of the public API.

Update the call to `default_group` in the test
`test_group_defaults_to_url_netloc` and `test_group_explicit_override_respected`:
these currently call the free function `default_group`. Since that function
is removed, instantiate a `StemDownloader` (with dummy paths) and call
`group_for` on it instead.

---

## 8. New tests

Add two tests to `tests/test_throttled_fetch.py`:

### 8a. LPT balance

```python
def test_pack_jobs_lpt_balances_bins():
    """LPT should distribute items roughly evenly across bins even with
    skewed input (one large group + many small ones)."""
    # One large domain (50 items) + 10 small domains (1 item each)
    large = _make_manifest(50, domain="large.test")
    small_parts = [
        parse_manifest([{"doi": f"10.2/{i}", "url": f"https://s{i}.test/a.pdf", "stem": f"t{i}"}])
        for i in range(10)
    ]
    manifest = large + [item for part in small_parts for item in part]
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3)
    bins = pack_jobs(jobs, num_threads=4)
    totals = [sum(len(j.items) for j in b) for b in bins]
    assert max(totals) - min(totals) <= 15  # rough balance, not strict equality
```

### 8b. Throttle object survives binning

```python
def test_pack_jobs_preserves_shared_throttle():
    """Jobs that share a DomainThrottle before packing must still share
    the same throttle object (by identity) after pack_jobs."""
    manifest = _make_manifest(20)
    jobs = split_oversized(manifest, cooldown_sec=0.05, max_seconds=0.3)
    throttled = [j for j in jobs if j.throttle is not None]
    assert len(throttled) > 1  # precondition: split did occur

    bins = pack_jobs(jobs, num_threads=4)
    flat = [j for b in bins for j in b if j.throttle is not None]
    throttle_ids = {id(j.throttle) for j in flat}
    assert len(throttle_ids) == 1  # still one shared throttle object
```

Note: `split_oversized` in these tests needs a `key_fn` argument now.
Pass `lambda item: item.group or urlparse(item.url).netloc` directly,
or import and instantiate a `StemDownloader` and use its `group_for`.
Use whichever is cleaner — a lightweight lambda is fine in test context.

---

## Files to stage

```
throttled_fetch/__init__.py          (new)
throttled_fetch/throttled_fetch.py   (modified)
tests/test_throttled_fetch.py        (modified)
pyproject.toml                       (modified)
CLAUDE_WORKFLOW.md                   (updated: session closed, session_files cleared)
```

Do not run `git commit`. Print the commit command and wait:

```
git commit -m "feat(throttled_fetch): add __init__, refactor group_for, rewrite pack_jobs as LPT

- feat: add __init__.py with version and public exports
- feat: group_for as overridable instance method on BulkDownloader
- feat: BulkDownloader.prepare() convenience method
- refactor: pack_jobs rewritten as direct LPT without bin_by_key
- fix: patch path in tests updated to throttled_fetch.throttled_fetch.requests
- fix: stale bulk_downloader reference in module docstring
- chore: translate all docstrings to English
- chore: bump version to 0.1.1, add curl_cffi and tqdm to dependencies
- test: add test_pack_jobs_lpt_balances_bins and test_pack_jobs_preserves_shared_throttle"
```

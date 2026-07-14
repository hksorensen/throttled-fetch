"""
throttled_fetch — domæne-partitioneret, trådbaseret, filsystem som cache.

Rate-limited, trådbaseret bulk-download af filer spredt over mange
forskellige servere (fx PDF'er fra forlags-URL'er). Grupperer manifest-
items efter server (default: URL-host), tildeler én tråd pr. gruppe
(eller flere for oversize-grupper, med delt cooldown), og bruger selve
filsystemet som cache — en genkørsel forsøger kun det, der endnu ikke
er markeret som hentet eller fejlet.

Bedst egnet til korpora spredt over mange domæner. For et enkelt-domæne
korpus (fx udelukkende arXiv) giver tråd-parallellisme ingen reel
fordel ud over simpel sekventiel hentning med cooldown — se
DomainThrottle for hvorfor.

Eksempel:

    from pathlib import Path
    from bulk_downloader import (
        parse_manifest, split_oversized, pack_jobs, StemDownloader,
    )

    records = [...]  # liste af dicts med doi/url/stem (+ evt. group)
    manifest = parse_manifest(records)

    jobs = split_oversized(manifest, cooldown_sec=1.5, max_seconds=20 * 60)
    thread_bins = pack_jobs(jobs, num_threads=16)

    downloader = StemDownloader(
        output_dir=Path("/Volumes/ExtDisk/diagram-transitions/pdfs"),
        failed_dir=Path("/Volumes/ExtDisk/diagram-transitions/failed"),
        cooldown_sec=1.5,
    )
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
    group: str | None = None  # eksplicit override; default afledes dovent, se default_group


def parse_manifest(records: list[dict]) -> list[ManifestItem]:
    """Validér og konvertér rå dicts (fx fra JSON/pandas) til ManifestItem.
    Fejler tidligt ved manglende nøgler, ugyldig URL, eller duplikeret
    doi/stem — billigt at fange her (O(n)) frem for at lade det smutte
    igennem som en kryptisk curl_cffi-fejl eller filnavnekollision senere.
    """
    items: list[ManifestItem] = []
    seen_dois: set[str] = set()
    seen_stems: set[str] = set()

    for i, r in enumerate(records):
        missing = REQUIRED_KEYS - r.keys()
        if missing:
            raise ValueError(f"record {i} mangler nøgler: {missing}")

        doi, stem, url = r["doi"], r["stem"], r["url"]

        if urlparse(url).scheme not in ("http", "https"):
            raise ValueError(f"record {i} har ugyldig URL (mangler http/https): {url!r}")
        if doi in seen_dois:
            raise ValueError(f"duplikeret doi: {doi!r}")
        if stem in seen_stems:
            raise ValueError(f"duplikeret stem: {stem!r}")
        seen_dois.add(doi)
        seen_stems.add(stem)

        items.append(ManifestItem(doi=doi, url=url, stem=stem, group=r.get("group")))

    return items


# ---- 2) Generisk LPT-binning (uafhængig af download-logik) -------------

def bin_by_key(items, key_fn, n_bins: int, weight_fn=None) -> list[list]:
    """Fordel items i n_bins lister via Longest-Processing-Time-first,
    grupperet efter key_fn (items med samme nøgle splittes ALDRIG over
    flere bins). weight_fn default = 1 pr. item (dvs. optæl antal).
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


# ---- 3) Cooldown-koordinering for splittede domæner ---------------------

@dataclass
class DomainThrottle:
    """Delt cooldown-state for ét domæne, der er splittet over flere
    tråde. Bruges KUN til oversize-domæner — almindelige bins er alene
    om deres domæne i egen tråd og har ikke brug for dette.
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
    """Én udførelses-enhed: en liste af ManifestItems plus en evt. delt
    throttle (sat hvis flere Jobs deler samme gruppe, dvs. domænet er
    splittet over flere tråde).
    """
    items: list[ManifestItem]
    throttle: DomainThrottle | None = None


# ---- 4) Binning-pipeline -------------------------------------------------

def default_group(item: ManifestItem) -> str:
    """Standard-grupperingsnøgle: eksplicit override hvis givet, ellers
    URL'ens host. Beregnes dovent, når en gruppering rent faktisk skal
    bruges (binning, rapportering) — ikke gemt permanent på ManifestItem,
    da gruppering er en egenskab ved *strategien*, ikke ved dataen selv.
    """
    return item.group or urlparse(item.url).netloc


def split_oversized(manifest: list[ManifestItem], cooldown_sec: float,
                     max_seconds: float, key_fn=default_group) -> list[Job]:
    """Gruppér manifest efter key_fn (default: default_group). Grupper
    hvis forventede tid (n_items * cooldown_sec) overstiger max_seconds
    splittes i k nogenlunde lige store Jobs, der deler én DomainThrottle.
    Øvrige grupper bliver ét Job uden throttle (tråd-eksklusiv adgang,
    en simpel sleep er nok).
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
    """LPT-pak Jobs (vægtet efter itemtal) over num_threads tråd-bins.
    Jobs der deler throttle kan sagtens havne i samme tråd-bin — det
    er harmløst, blot sekventielt udførelse i den tråd.
    """
    return bin_by_key(
        jobs,
        key_fn=id,  # hvert Job er sin egen gruppe ift. bin_by_key
        n_bins=num_threads,
        weight_fn=lambda job: len(job.items),
    )


# ---- 5) Resultat ----------------------------------------------------------

@dataclass
class BinResult:
    n_ok: int = 0
    n_failed: int = 0
    n_skipped: int = 0


# ---- 6) Storage -----------------------------------------------------------

class Storage:
    """Filsystem-baseret lagring: success = <id>.<extension> findes,
    failure = <id>.json findes. Adskilt fra BulkDownloader for at kunne
    testes isoleret uden HTTP og tråde.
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
        tmp.rename(target)  # atomisk — crash midt i giver ikke falsk cache-hit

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
        """Ryd markørfiler for forbindelses-niveau-fejl (status=null i
        JSON'en — DNS, TLS, timeout m.m.), så de forsøges igen ved næste
        run(). Rører IKKE ægte HTTP-fejl (404/403/...) — de er et signal
        om selve URL'en, ikke om netværket i øjeblikket.
        Returnerer antal ryddede markører.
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
    # Mange forlags-WAF'er (Cloudflare/Akamai/PerimeterX) blokerer default
    # "python-requests/x.x" User-Agent, uanset om indholdet reelt er open
    # access — det er bot-detektion, ikke en license-check.
    "User-Agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                   "Chrome/124.0.0.0 Safari/537.36"),
    "Accept": "application/pdf,*/*",
}


class BulkDownloader(ABC):
    """Basisklasse for rate-limited, trådbaseret bulk-download med
    filsystem som cache, via en Storage-instans.

    Underklasser SKAL implementere `id_for`.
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
        """Afled sti-sikkert filnavn (uden extension) for ét manifest-item."""

    # -- kerne --------------------------------------------------------------

    def download_one(self, item: ManifestItem, session: requests.Session) -> str:
        """"ok" | "failed" | "skipped". Håndterer 200 (success, evt.
        afvist af content_validator), 202 (forsøg igen op til
        max_202_retries gange — nogle forlags-platforme genererer
        PDF'en on-demand, andre bruger 202 som bot-flare), øvrige
        HTTP-statuskoder og netværks-exceptions (som "failed"). Ingen
        af delene må stoppe resten af tråden.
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
                        error="modtog 200, men indhold bestod ikke content_validator",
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
                    error=f"udtømte {self.max_202_retries} forsøg, stadig under generering",
                    retries=attempts_202,
                )
                return "failed"

            self.storage.persist_failure(id_, item.url, status=resp.status_code, error=None)
            return "failed"

    def _run_thread_bin(self, jobs: list[Job], pbar: tqdm) -> BinResult:
        result = BinResult()
        with requests.Session(impersonate="chrome") as session:  # genbrug forbindelse pr. tråd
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
        """DataFrame-oversigt over hele manifestet, afledt af filsystemets
        tilstand lige nu. Kolonner: doi, stem, url, group, status
        ('ok'/'failed'/'not_attempted'), http_status, error. Udtømt 202
        tælles som 'failed' (bot-flare, ikke reel ventetid — bekræftet
        ved at en browser henter samme URL fint), men 'retries' står i
        selve fejl-JSON'en som diagnostik. Kræver pandas (lokalt import).
        """
        import pandas as pd

        rows = []
        for item in manifest:
            id_ = self.id_for(item)
            row = {"doi": item.doi, "stem": item.stem, "url": item.url,
                   "group": default_group(item)}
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
                    # Sidste forsvarslinje: en uventet fejl i selve
                    # tråd-logikken (ikke en enkelt URL-fejl — dem
                    # håndterer download_one allerede) må ikke koste
                    # rapporteringen for resten af batchen.
                    logger.warning("en tråd fejlede uventet: %r", e)
                    results.append(BinResult())

        pbar.close()
        return results


# ---- 8) Konkret underklasse: id via stem -------------------------------

class StemDownloader(BulkDownloader):
    """Bruger ManifestItem.stem direkte som filnavn (allerede unikt
    valideret af parse_manifest)."""

    def id_for(self, item: ManifestItem) -> str:
        return item.stem

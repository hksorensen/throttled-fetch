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

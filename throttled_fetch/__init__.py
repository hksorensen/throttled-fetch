"""
throttled_fetch


"""

from importlib.metadata import version, PackageNotFoundError
try:
    __version__ = version("throttled_fetch")
except PackageNotFoundError:
    __version__ = "0.1.0"

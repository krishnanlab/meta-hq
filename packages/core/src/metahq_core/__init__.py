try:
    # Generated at build/install time from the git tag (see pyproject.toml).
    from metahq_core._version import __version__
except ImportError:  # pragma: no cover - only when imported from a raw source tree
    __version__ = "0.0.0+unknown"

"""Lightweight configuration loader for the price-cache library.

Config file resolution order (highest priority first):
  1. ``--configfile`` CLI argument
  2. ``PRICE_CACHE_CONFIG`` environment variable
  3. ``config.json`` in the current working directory

Value priority for each setting:
  1. CLI argument (if explicitly provided)
  2. ``config.json``
  3. Hardcoded default (identical behaviour when no config file is present)
"""
import argparse
import os

try:
    import json5 as _parser
except ImportError:
    import json as _parser  # type: ignore[no-redef]

_config: dict = {}
_loaded: bool = False


def load_config(path: str | None = None) -> dict:
    """Load config from *path*, ``PRICE_CACHE_CONFIG`` env var, or ``config.json``.

    A missing file is silently treated as an empty config — scripts work without
    a config file, falling back to their hardcoded defaults.

    Args:
        path: Explicit path to the JSON/JSON5 config file.  When ``None``, falls
            back to the ``PRICE_CACHE_CONFIG`` environment variable, then to
            ``config.json`` in the current working directory.

    Returns:
        The loaded config dict (may be empty if no file was found).
    """
    global _config, _loaded
    if path is None:
        path = os.environ.get("PRICE_CACHE_CONFIG", "config.json")
    try:
        with open(path) as f:
            _config = _parser.load(f)
    except FileNotFoundError:
        _config = {}
    _loaded = True
    return _config


def get_config() -> dict:
    """Return the loaded config dict, auto-loading with defaults if needed.

    Returns:
        The most-recently loaded config dict.  Calls :func:`load_config` with
        no arguments (i.e., falling back to ``config.json``) if config has not
        been loaded yet.
    """
    if not _loaded:
        load_config()
    return _config


def load_config_from_args(argv: list[str] | None = None) -> dict:
    """Pre-parse ``--configfile`` from *argv* and load the config.

    Call this at the very start of each ``main()`` before the real arg parser
    runs.  Uses ``parse_known_args`` so unknown flags are ignored.

    Args:
        argv: Argument list to parse.  Defaults to ``sys.argv[1:]`` when
            ``None``.

    Returns:
        The loaded config dict.
    """
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--configfile", default=None)
    known, _ = pre.parse_known_args(argv)
    path = known.configfile or os.environ.get("PRICE_CACHE_CONFIG", "config.json")
    return load_config(path)

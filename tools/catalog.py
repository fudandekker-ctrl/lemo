#!/usr/bin/env python3
"""Compatibility entry; implementation belongs to its product module."""
from pathlib import Path as _Path
import sys as _sys
_root = next(p for p in _Path(__file__).resolve().parents if (p / "modules").is_dir() and (p / "scripts").is_dir())
_source = _root / "modules/frontend/postgres/runtime/catalog_binding.py"
_sys.path.insert(0, str(_source.parent))
__file__ = str(_source)
exec(_source.read_text(), globals())

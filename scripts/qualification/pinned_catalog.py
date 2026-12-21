"""Compatibility imports for hosts with scripts/qualification on PYTHONPATH."""

from pathlib import Path
import sys

_core = Path(__file__).resolve().parents[2] / "src/backend/access/lakehouse/core"
sys.path.insert(0, str(_core))
try:
    from anvai_io.pinned_catalog import (
        DEFAULT_ENABLED,
        DEFAULT_TTL_MS,
        CatalogPolicy,
        Pin,
        PinnedCatalog,
    )
finally:
    sys.path.pop(0)

__all__ = ["DEFAULT_ENABLED", "DEFAULT_TTL_MS", "CatalogPolicy", "Pin", "PinnedCatalog"]

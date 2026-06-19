"""Analysis layer: derived metrics computed from the canonical dataset.

Modules here consume the validated canonical DataFrame and produce
aggregate analytical outputs. They do no I/O and no source ingestion;
the caller loads the canonical data and persists the results.
"""

from __future__ import annotations

__all__: list[str] = []

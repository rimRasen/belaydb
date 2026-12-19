"""Rigor-first durable execution on SQLite (Python SDK, pre-alpha).

Only a packaging scaffold so far: the workflow API arrives in milestone M5.
"""

from belaydb._native import sqlite_version, version

__all__ = ["sqlite_version", "version"]

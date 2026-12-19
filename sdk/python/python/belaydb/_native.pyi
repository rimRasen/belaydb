"""Type stubs for the Rust extension module ``belaydb._native``."""

def version() -> str:
    """Version of the native extension (the ``belaydb-py`` crate)."""
    ...

def sqlite_version() -> str:
    """Version of the SQLite library bundled into the engine."""
    ...

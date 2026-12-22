"""The user's own SQL in the engine's database (API.md section 15, G5)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from typing import Any, Callable, Union

SqlValue = Union[None, bool, int, float, str, bytes]
SqlParams = Union[Sequence[SqlValue], Mapping[str, SqlValue]]


class SqlResult:
    """What one statement returned. All rows are in memory already."""

    __slots__ = ("_rows", "columns", "lastrowid", "rowcount")

    def __init__(self, raw: tuple[list[str], list[tuple], int, int | None]) -> None:
        self.columns, rows, self.rowcount, self.lastrowid = raw
        self._rows = iter(rows)

    def __iter__(self) -> Iterator[tuple]:
        return self._rows

    def fetchone(self) -> tuple | None:
        """The next row, or None if there is none left."""
        return next(self._rows, None)

    def fetchall(self) -> list[tuple]:
        """The rows not fetched yet."""
        return list(self._rows)


def _call(f: Callable[..., Any], *args: Any) -> Any:
    return f(*args)


class Transaction:
    """An open write transaction. Belongs to the code it was given to."""

    __slots__ = ("_guard", "_native")

    def __init__(self, native: Any, guard: Callable[..., Any] = _call) -> None:
        self._native = native
        # For a step of a run: `RunContext.guarded`, which gives the run up on
        # a storage error even if the step's code swallows the exception.
        self._guard = guard

    def execute(self, sql: str, params: SqlParams = ()) -> SqlResult:
        """Run one SQL statement."""
        return SqlResult(self._guard(self._native.execute, sql, params))


__all__ = ["SqlResult", "Transaction"]

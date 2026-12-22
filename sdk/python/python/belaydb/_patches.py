"""`patched`: changing workflow code while runs are unfinished (API.md section 18)."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Generator
from typing import Any, NoReturn

from belaydb._runtime import Branch, validate_name
from belaydb._waits import _enter


def _question(name: str, *, want_async: bool) -> tuple[Branch, Callable[[], bool]]:
    branch = _enter("patched", want_async=want_async)
    validate_name("patch", name)
    run, (pos, child) = branch.run, branch.here()
    return branch, lambda: bool(run.call("patched", run.lease, pos.branch, pos.index, child, name))


def patched(name: str) -> bool:
    """True if this run may take the changed code called `name`, False if it
    was already past this point with the old code (API.md section 18)."""
    return _question(name, want_async=False)[1]()


class _Answer(Awaitable[bool]):
    """Must be awaited. A plain coroutine would count as true in an `if`, and
    send every old run into the new code."""

    def __init__(self, branch: Branch, ask: Callable[[], bool]) -> None:
        self._branch, self._ask = branch, ask

    async def _get(self) -> bool:
        with self._branch.working():
            return await asyncio.to_thread(self._ask)

    def __await__(self) -> Generator[Any, None, bool]:
        return self._get().__await__()

    def __bool__(self) -> NoReturn:
        raise TypeError("write `if await belaydb.patched_async(...)`: `await` is missing")


def patched_async(name: str) -> Awaitable[bool]:
    """:func:`patched` for async workflows: ``if await belaydb.patched_async("x"):``."""
    return _Answer(*_question(name, want_async=True))

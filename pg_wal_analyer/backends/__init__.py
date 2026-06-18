"""Backend abstraction for WAL decoding.

All WAL decode backends must implement the WALBackend protocol. This keeps
the rest of the project independent from any specific decode tool or approach.
"""

from __future__ import annotations

from typing import Iterator, Protocol

from pg_wal_analyer.core.event import WalEvent


class WALBackend(Protocol):
    """Interface that every decode backend must satisfy."""

    def info(self) -> dict:
        """Return a dict describing the backend (name, version, capabilities)."""
        ...

    def events(self) -> Iterator[WalEvent]:
        """Yield decoded WAL events in LSN order."""
        ...

"""Filter logic applied to a stream of WalEvent objects.

All filter parameters are optional; passing None disables that dimension.
"""

from __future__ import annotations

import datetime as dt
from typing import Optional, Set

from pg_wal_analyer.core.event import WalEvent


def matches(
    event: WalEvent,
    *,
    start_time: Optional[dt.datetime] = None,
    end_time: Optional[dt.datetime] = None,
    databases: Optional[Set[str]] = None,
    schemas: Optional[Set[str]] = None,
    tables: Optional[Set[str]] = None,
    operations: Optional[Set[str]] = None,
    xid: Optional[int] = None,
    lsn_start: Optional[str] = None,
    lsn_end: Optional[str] = None,
    search: Optional[str] = None,
) -> bool:
    """Return True when an event satisfies all supplied filter dimensions."""

    if start_time is not None or end_time is not None:
        ts = event.timestamp
        if ts is None:
            # Events without a timestamp are excluded from time-windowed queries.
            return False
        if start_time is not None and ts < start_time:
            return False
        if end_time is not None and ts > end_time:
            return False

    if databases and event.database not in databases:
        return False

    if schemas and event.schema not in schemas:
        return False

    if tables and event.table not in tables:
        return False

    if operations and event.operation not in operations:
        return False

    if xid is not None and event.xid != xid:
        return False

    if lsn_start is not None:
        if event.lsn is None or _lsn_int(event.lsn) < _lsn_int(lsn_start):
            return False

    if lsn_end is not None:
        if event.lsn is None or _lsn_int(event.lsn) > _lsn_int(lsn_end):
            return False

    if search:
        needle = search.lower()
        if needle not in event.raw.lower():
            return False

    return True


def _lsn_int(lsn: str) -> int:
    """Convert a pg_waldump LSN string (XX/YYYYYYYY) to a sortable integer."""
    try:
        high, low = lsn.split("/")
        return (int(high, 16) << 32) | int(low, 16)
    except (ValueError, AttributeError):
        return 0

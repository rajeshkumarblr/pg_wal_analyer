"""Transaction reconstruction.

WAL records for a transaction's row changes (INSERT/UPDATE/DELETE) carry no
timestamp — only the transaction's COMMIT/ABORT record does, and it appears
*after* the data records in LSN order. This module backfills each data event's
timestamp from its transaction's commit record so that time-window filtering
works on row changes, not just commit records.

Subtransactions are mapped to their top-level transaction via ASSIGNMENT
records, so a subtransaction's rows inherit the top-level commit timestamp.

Note: backfilling requires the commit record to be present in the same batch of
events, so it applies to bounded scans (analyze/stats), not the streaming tail
mode where the commit may not have been read yet.
"""

from __future__ import annotations

import re
from typing import Dict, List

from pg_wal_analyer.core.event import (
    WalEvent,
    OPERATION_ABORT,
    OPERATION_ASSIGN,
    OPERATION_COMMIT,
)

# ASSIGNMENT desc looks like: "xtop 745: subxacts: 746 747"
_XTOP_RE = re.compile(r"xtop\s+(\d+).*?subxacts?:\s*([\d\s]+)", re.I)


def build_subxid_map(events: List[WalEvent]) -> Dict[int, int]:
    """Return ``{subxid: top_xid}`` derived from ASSIGNMENT records."""
    mapping: Dict[int, int] = {}
    for event in events:
        if event.operation == OPERATION_ASSIGN and event.raw:
            match = _XTOP_RE.search(event.raw)
            if match:
                top = int(match.group(1))
                for sub in match.group(2).split():
                    try:
                        mapping[int(sub)] = top
                    except ValueError:
                        pass
    return mapping


def backfill_timestamps(events: List[WalEvent]) -> List[WalEvent]:
    """Assign each data event the timestamp of its transaction's commit/abort.

    Mutates events in place and returns the same list for convenience. Events
    that already have a timestamp, or whose transaction has no commit record in
    this batch, are left unchanged.
    """
    submap = build_subxid_map(events)

    commit_ts: Dict[int, object] = {}
    for event in events:
        if (
            event.operation in (OPERATION_COMMIT, OPERATION_ABORT)
            and event.timestamp is not None
            and event.xid is not None
        ):
            commit_ts[event.xid] = event.timestamp

    for event in events:
        if event.timestamp is not None or event.xid is None:
            continue
        ts = commit_ts.get(event.xid)
        if ts is None:
            top = submap.get(event.xid)
            if top is not None:
                ts = commit_ts.get(top)
        if ts is not None:
            event.timestamp = ts  # type: ignore[assignment]

    return events

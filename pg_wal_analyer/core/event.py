"""Normalized WAL event model.

Every backend must convert its raw output into WalEvent instances before the
event reaches any filter, enricher, or renderer. This makes all downstream
logic backend-agnostic.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class WalEvent:
    """A single decoded WAL record in normalized form.

    Fields with Unknown value are set to None rather than a placeholder
    string so callers can distinguish "not present" from "empty".
    """

    # WAL position
    lsn: str                           # e.g. "23/4C4DC3F0"
    prev_lsn: Optional[str] = None    # LSN of preceding record

    # Transaction identity
    xid: Optional[int] = None         # top-level transaction ID
    subxid: Optional[int] = None      # subtransaction ID when != xid

    # Timing
    timestamp: Optional[dt.datetime] = None  # commit timestamp (UTC)

    # Resource manager / operation
    resource_manager: Optional[str] = None   # e.g. "Heap", "Transaction"
    record_type: Optional[str] = None        # e.g. "INSERT", "COMMIT"
    operation: Optional[str] = None         # normalised: "insert" | "update"
                                             # | "delete" | "commit" | "abort"
                                             # | "assign" | "other" | None

    # Relation identity (from WAL, before enrichment)
    tablespace_oid: Optional[int] = None
    database_oid: Optional[int] = None
    relation_oid: Optional[int] = None       # relfilenode

    # Enriched namespace (populated by the enricher if DB access is available)
    database: Optional[str] = None
    schema: Optional[str] = None
    table: Optional[str] = None

    # Source tracking
    source_segment: Optional[str] = None    # 24-char WAL segment filename
    source_kind: Optional[str] = None       # "live" | "archive" | "file"

    # Raw text for debugging / full-text search
    raw: str = field(default="")


@dataclass
class CommitInfo:
    """Commit/abort record captured during a scan.

    Used to backfill timestamps into data events that share the same xid.
    """

    xid: int
    committed: bool   # True = COMMIT, False = ABORT
    timestamp: Optional[dt.datetime] = None


OPERATION_INSERT = "insert"
OPERATION_UPDATE = "update"
OPERATION_DELETE = "delete"
OPERATION_COMMIT = "commit"
OPERATION_ABORT  = "abort"
OPERATION_ASSIGN = "assign"
OPERATION_OTHER  = "other"

DATA_OPERATIONS = frozenset({OPERATION_INSERT, OPERATION_UPDATE, OPERATION_DELETE})
TXN_OPERATIONS  = frozenset({OPERATION_COMMIT, OPERATION_ABORT, OPERATION_ASSIGN})

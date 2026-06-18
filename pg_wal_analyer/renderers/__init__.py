"""Output renderers.

Each renderer takes an iterable of WalEvent objects and returns a list of
strings ready to print or write to a file.
"""

from __future__ import annotations

import csv
import io
import json
from typing import Dict, Iterable, List

from pg_wal_analyer.core.event import WalEvent


def render_table(events: Iterable[WalEvent]) -> List[str]:
    """Human-readable fixed-width table."""
    rows: List[Dict] = [_to_dict(e) for e in events]
    if not rows:
        return []

    lsn_w    = 16
    xid_w    = 10
    ts_w     = 26
    op_w     = 8
    rel_w    = 36
    src_w    = 10

    header = (
        f"{'LSN':<{lsn_w}} {'XID':>{xid_w}} {'TIMESTAMP':<{ts_w}}"
        f" {'OP':<{op_w}} {'RELATION':<{rel_w}} {'SRC':<{src_w}}"
    )
    sep = "-" * len(header)

    out = [header, sep]
    for r in rows:
        out.append(
            f"{r['lsn']:<{lsn_w}}"
            f" {r['xid']:>{xid_w}}"
            f" {r['timestamp']:<{ts_w}}"
            f" {r['operation']:<{op_w}}"
            f" {r['relation']:<{rel_w}}"
            f" {r['source_kind']:<{src_w}}"
        )
    return out


def render_json(events: Iterable[WalEvent]) -> List[str]:
    """Pretty-printed JSON array."""
    return json.dumps([_to_dict(e) for e in events], indent=2, default=str).splitlines()


def render_jsonl(events: Iterable[WalEvent]) -> List[str]:
    """One JSON object per line; suitable for streaming."""
    return [json.dumps(_to_dict(e), default=str) for e in events]


_CSV_FIELDS = ["lsn", "xid", "subxid", "timestamp", "operation", "database",
               "schema", "table", "relation_oid", "source_kind", "source_segment", "raw"]


def render_csv(events: Iterable[WalEvent]) -> List[str]:
    """CSV with a stable column schema."""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=_CSV_FIELDS, extrasaction="ignore")
    writer.writeheader()
    for event in events:
        writer.writerow({k: (v if v is not None else "") for k, v in _to_dict(event).items()})
    return buf.getvalue().splitlines()


def _to_dict(e: WalEvent) -> Dict:
    rel_parts = [p for p in (e.database, e.schema, e.table) if p]
    relation = ".".join(rel_parts) if rel_parts else (
        f"oid:{e.relation_oid}" if e.relation_oid else "-"
    )
    return {
        "lsn":            e.lsn or "-",
        "xid":            str(e.xid) if e.xid is not None else "-",
        "subxid":         str(e.subxid) if e.subxid is not None else "",
        "timestamp":      e.timestamp.isoformat() if e.timestamp else "-",
        "operation":      e.operation or "-",
        "database":       e.database or "",
        "schema":         e.schema or "",
        "table":          e.table or "",
        "relation":       relation,
        "relation_oid":   str(e.relation_oid) if e.relation_oid is not None else "",
        "source_kind":    e.source_kind or "",
        "source_segment": e.source_segment or "",
        "raw":            e.raw,
    }

"""Stats aggregation over a collection of WalEvent objects."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List

from pg_wal_analyer.core.event import WalEvent, OPERATION_INSERT, OPERATION_UPDATE, OPERATION_DELETE


@dataclass
class RelationStats:
    inserts: int = 0
    updates: int = 0
    deletes: int = 0

    @property
    def total(self) -> int:
        return self.inserts + self.updates + self.deletes


@dataclass
class ScanStats:
    total_events: int = 0
    data_events: int = 0
    by_relation: Dict[str, RelationStats] = field(default_factory=dict)
    by_database: Dict[str, RelationStats] = field(default_factory=dict)
    by_schema: Dict[str, RelationStats] = field(default_factory=dict)
    xids_seen: int = 0

    def render_table(self) -> List[str]:
        """Return a simple human-readable summary."""
        lines: List[str] = []
        lines.append(f"{'TABLE':<48} {'INS':>8} {'UPD':>8} {'DEL':>8} {'TOTAL':>8}")
        lines.append("-" * 80)
        for rel, s in sorted(self.by_relation.items(), key=lambda x: -x[1].total):
            lines.append(f"{rel:<48} {s.inserts:>8} {s.updates:>8} {s.deletes:>8} {s.total:>8}")
        lines.append("-" * 80)
        lines.append(f"Total events scanned: {self.total_events}, data events: {self.data_events}, xids: {self.xids_seen}")
        return lines


def aggregate(events: List[WalEvent]) -> ScanStats:
    """Aggregate a list of events into a ScanStats summary."""
    stats = ScanStats()
    xids: set = set()

    by_rel: Dict[str, RelationStats] = defaultdict(RelationStats)
    by_db:  Dict[str, RelationStats] = defaultdict(RelationStats)
    by_sch: Dict[str, RelationStats] = defaultdict(RelationStats)

    for event in events:
        stats.total_events += 1
        if event.xid is not None:
            xids.add(event.xid)

        op = event.operation
        if op not in (OPERATION_INSERT, OPERATION_UPDATE, OPERATION_DELETE):
            continue

        stats.data_events += 1
        rel_key = ".".join(
            part
            for part in (event.database, event.schema, event.table)
            if part
        ) or f"oid:{event.relation_oid}"

        if op == OPERATION_INSERT:
            by_rel[rel_key].inserts += 1
            if event.database:
                by_db[event.database].inserts += 1
            if event.schema:
                by_sch[event.schema].inserts += 1
        elif op == OPERATION_UPDATE:
            by_rel[rel_key].updates += 1
            if event.database:
                by_db[event.database].updates += 1
            if event.schema:
                by_sch[event.schema].updates += 1
        elif op == OPERATION_DELETE:
            by_rel[rel_key].deletes += 1
            if event.database:
                by_db[event.database].deletes += 1
            if event.schema:
                by_sch[event.schema].deletes += 1

    stats.by_relation = dict(by_rel)
    stats.by_database = dict(by_db)
    stats.by_schema   = dict(by_sch)
    stats.xids_seen   = len(xids)
    return stats

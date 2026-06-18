"""Tests for the normalized event model and filter logic."""

from __future__ import annotations

import datetime as dt
import unittest

from pg_wal_analyer.core.event import WalEvent, OPERATION_INSERT, OPERATION_UPDATE
from pg_wal_analyer.core.filter import matches
from pg_wal_analyer.core.stats import aggregate


UTC = dt.timezone.utc


def _event(**kwargs) -> WalEvent:
    defaults = dict(lsn="0/1000000", xid=100, operation=OPERATION_INSERT)
    defaults.update(kwargs)
    return WalEvent(**defaults)


class TestFilter(unittest.TestCase):

    def test_no_filters_matches_everything(self):
        e = _event()
        self.assertTrue(matches(e))

    def test_time_window_excludes_outside(self):
        ts = dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
        e = _event(timestamp=ts)
        after = dt.datetime(2026, 6, 1, 13, 0, 0, tzinfo=UTC)
        self.assertFalse(matches(e, start_time=after))

    def test_time_window_includes_inside(self):
        ts = dt.datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
        e = _event(timestamp=ts)
        before = dt.datetime(2026, 6, 1, 11, 0, 0, tzinfo=UTC)
        after  = dt.datetime(2026, 6, 1, 13, 0, 0, tzinfo=UTC)
        self.assertTrue(matches(e, start_time=before, end_time=after))

    def test_database_filter(self):
        e = _event(database="mydb")
        self.assertTrue(matches(e, databases={"mydb"}))
        self.assertFalse(matches(e, databases={"otherdb"}))

    def test_schema_filter(self):
        e = _event(schema="public")
        self.assertTrue(matches(e, schemas={"public"}))
        self.assertFalse(matches(e, schemas={"private"}))

    def test_table_filter(self):
        e = _event(table="orders")
        self.assertTrue(matches(e, tables={"orders"}))
        self.assertFalse(matches(e, tables={"shipments"}))

    def test_operation_filter(self):
        e = _event(operation=OPERATION_INSERT)
        self.assertTrue(matches(e, operations={OPERATION_INSERT}))
        self.assertFalse(matches(e, operations={OPERATION_UPDATE}))

    def test_xid_filter(self):
        e = _event(xid=999)
        self.assertTrue(matches(e, xid=999))
        self.assertFalse(matches(e, xid=1))

    def test_search_filter(self):
        e = _event(raw="INSERT off 1 flags 0x00 NEEDLE_VALUE blkref")
        self.assertTrue(matches(e, search="needle_value"))
        self.assertFalse(matches(e, search="absent_string"))

    def test_no_timestamp_excluded_from_time_window(self):
        e = _event(timestamp=None)
        start = dt.datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
        self.assertFalse(matches(e, start_time=start))


class TestStats(unittest.TestCase):

    def test_aggregate_counts_operations(self):
        events = [
            _event(operation=OPERATION_INSERT, database="db", schema="public", table="t1"),
            _event(operation=OPERATION_INSERT, database="db", schema="public", table="t1"),
            _event(operation=OPERATION_UPDATE, database="db", schema="public", table="t1"),
        ]
        stats = aggregate(events)
        self.assertEqual(stats.data_events, 3)
        key = "db.public.t1"
        self.assertIn(key, stats.by_relation)
        self.assertEqual(stats.by_relation[key].inserts, 2)
        self.assertEqual(stats.by_relation[key].updates, 1)
        self.assertEqual(stats.by_relation[key].deletes, 0)

    def test_aggregate_unknown_relation_uses_oid(self):
        events = [_event(relation_oid=12345)]
        stats = aggregate(events)
        self.assertIn("oid:12345", stats.by_relation)


class TestWaldumpParser(unittest.TestCase):

    def test_parse_insert_line(self):
        from pg_wal_analyer.backends.waldump import _parse_line
        line = (
            "rmgr: Heap        len (rec/tot):  55/  55, tx:        200, "
            "lsn: 0/01000020, prev 0/01000000, "
            "desc: INSERT off 1 flags 0x00, blkref #0: rel 1663/5/111 blk 0"
        )
        e = _parse_line(line)
        self.assertIsNotNone(e)
        assert e is not None
        self.assertEqual(e.lsn, "0/01000020")
        self.assertEqual(e.xid, 200)
        self.assertEqual(e.operation, "insert")
        self.assertEqual(e.relation_oid, 111)

    def test_parse_commit_line(self):
        from pg_wal_analyer.backends.waldump import _parse_line
        line = (
            "rmgr: Transaction len (rec/tot): 34/34, tx:        200, "
            "lsn: 0/01000060, prev 0/01000020, "
            "desc: COMMIT 2026-06-10 10:00:00 UTC"
        )
        e = _parse_line(line)
        self.assertIsNotNone(e)
        assert e is not None
        self.assertEqual(e.operation, "commit")

    def test_skips_non_wal_lines(self):
        from pg_wal_analyer.backends.waldump import _parse_line
        self.assertIsNone(_parse_line("pg_waldump: error: some error"))
        self.assertIsNone(_parse_line(""))


if __name__ == "__main__":
    unittest.main(verbosity=2)

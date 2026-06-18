"""End-to-end regression test: decode known operations from real WAL.

Spins up a throwaway PostgreSQL cluster, builds an ``ecommerce`` schema,
performs a KNOWN number of inserts/updates/deletes, then runs the analyzer
pipeline (pg_waldump backend -> OID enrichment -> stats) and asserts the
decoded operation counts match exactly.

Run with:
    python3 -m unittest tests.integration.test_ecommerce_e2e
"""

from __future__ import annotations

import unittest

from pg_wal_analyer.backends.waldump import PgWaldumpBackend
from pg_wal_analyer.core.stats import aggregate
from pg_wal_analyer.core.transaction import backfill_timestamps
from pg_wal_analyer.enrichers.metadata import (
    enrich_event,
    is_catalog_event,
    resolve_oids,
)

try:
    from tests.integration.ephemeral_cluster import EphemeralCluster
    _CLUSTER_IMPORT_ERROR = None
except Exception as exc:  # pragma: no cover - import guard
    EphemeralCluster = None  # type: ignore
    _CLUSTER_IMPORT_ERROR = exc


# Known operation counts. Edit here and the assertions stay in sync.
N_USERS = 5
N_PRODUCTS = 8
N_ORDERS = 6
N_PRODUCT_UPDATES = 3
N_ORDER_DELETES = 2

_SCHEMA_SQL = """
CREATE TABLE users (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    email text NOT NULL
);
CREATE TABLE products (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10,2) NOT NULL,
    stock int NOT NULL DEFAULT 0
);
CREATE TABLE orders (
    id         serial PRIMARY KEY,
    user_id    int REFERENCES users(id),
    product_id int REFERENCES products(id),
    quantity   int NOT NULL
);
"""


def _can_run() -> bool:
    if EphemeralCluster is None:
        return False
    try:
        from tests.integration.ephemeral_cluster import _find_bindir
        return _find_bindir() is not None
    except Exception:
        return False


@unittest.skipUnless(_can_run(), f"no PostgreSQL toolset available ({_CLUSTER_IMPORT_ERROR})")
class TestEcommerceEndToEnd(unittest.TestCase):
    cluster: "EphemeralCluster"
    start_lsn: str

    @classmethod
    def setUpClass(cls) -> None:
        cls.cluster = EphemeralCluster()
        cls.cluster.initdb()
        cls.cluster.start()

        c = cls.cluster
        c.sql("CREATE DATABASE ecommerce;")
        c.script(_SCHEMA_SQL, dbname="ecommerce")

        # Capture the LSN AFTER DDL so we only analyze the data operations.
        c.sql("CHECKPOINT;", dbname="ecommerce")
        cls.start_lsn = c.sql("SELECT pg_current_wal_lsn();", dbname="ecommerce")

        # Perform KNOWN operations, one row per statement => one WAL record each.
        stmts = []
        for i in range(1, N_USERS + 1):
            stmts.append(
                f"INSERT INTO users(name,email) VALUES('user{i}','user{i}@example.com');"
            )
        for i in range(1, N_PRODUCTS + 1):
            stmts.append(
                f"INSERT INTO products(name,price,stock) VALUES('product{i}', {i}.99, 100);"
            )
        for i in range(1, N_ORDERS + 1):
            stmts.append(
                f"INSERT INTO orders(user_id,product_id,quantity) VALUES(1, {i}, {i});"
            )
        for i in range(1, N_PRODUCT_UPDATES + 1):
            stmts.append(f"UPDATE products SET stock = stock - 1 WHERE id = {i};")
        for i in range(1, N_ORDER_DELETES + 1):
            stmts.append(f"DELETE FROM orders WHERE id = {i};")
        c.script("\n".join(stmts), dbname="ecommerce")

        # Flush WAL so pg_waldump can read every record.
        c.sql("CHECKPOINT;", dbname="ecommerce")

    @classmethod
    def tearDownClass(cls) -> None:
        if getattr(cls, "cluster", None) is not None:
            cls.cluster.cleanup()

    # ── helper ────────────────────────────────────────────────────────────────

    def _decode_events(self):
        c = self.cluster
        oid_map = resolve_oids(
            host=c.socket_dir,
            port=c.port,
            dbname="ecommerce",
            user="postgres",
            psql=c.bin("psql"),
        )
        self.assertTrue(oid_map, "OID enrichment returned no relations")

        backend = PgWaldumpBackend(
            pg_waldump=c.bin("pg_waldump"),
            wal_path=c.wal_dir,
            start_lsn=self.start_lsn,
        )

        events = []
        for event in backend.events():
            enrich_event(event, oid_map)
            if is_catalog_event(event):
                continue
            events.append(event)

        backfill_timestamps(events)
        return events

    def _decode_stats(self):
        return aggregate(self._decode_events())

    # ── tests ─────────────────────────────────────────────────────────────────

    def test_operation_counts_match(self):
        stats = self._decode_stats()
        rel = stats.by_relation

        self.assertIn("public.users", rel, f"users not decoded; saw {list(rel)}")
        self.assertIn("public.products", rel, f"products not decoded; saw {list(rel)}")
        self.assertIn("public.orders", rel, f"orders not decoded; saw {list(rel)}")

        users = rel["public.users"]
        self.assertEqual(users.inserts, N_USERS)
        self.assertEqual(users.updates, 0)
        self.assertEqual(users.deletes, 0)

        products = rel["public.products"]
        self.assertEqual(products.inserts, N_PRODUCTS)
        self.assertEqual(products.updates, N_PRODUCT_UPDATES)
        self.assertEqual(products.deletes, 0)

        orders = rel["public.orders"]
        self.assertEqual(orders.inserts, N_ORDERS)
        self.assertEqual(orders.updates, 0)
        self.assertEqual(orders.deletes, N_ORDER_DELETES)

    def test_total_data_events(self):
        stats = self._decode_stats()
        expected = (
            N_USERS + N_PRODUCTS + N_ORDERS + N_PRODUCT_UPDATES + N_ORDER_DELETES
        )
        self.assertEqual(stats.data_events, expected)

    def test_data_events_get_backfilled_timestamps(self):
        from pg_wal_analyer.core.event import DATA_OPERATIONS
        from pg_wal_analyer.core.filter import matches

        events = self._decode_events()
        data_events = [e for e in events if e.operation in DATA_OPERATIONS]
        self.assertTrue(data_events, "no data events decoded")

        # Every row change should have inherited its commit timestamp.
        without_ts = [e for e in data_events if e.timestamp is None]
        self.assertEqual(without_ts, [], "some data events lack a backfilled timestamp")

        # A time window spanning the whole run must now include data events.
        earliest = min(e.timestamp for e in data_events)
        latest = max(e.timestamp for e in data_events)
        in_window = [
            e for e in data_events
            if matches(e, start_time=earliest, end_time=latest)
        ]
        self.assertEqual(len(in_window), len(data_events))


if __name__ == "__main__":
    unittest.main()

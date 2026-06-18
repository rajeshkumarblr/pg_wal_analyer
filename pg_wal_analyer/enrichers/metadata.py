"""PostgreSQL metadata enrichment.

Provides three capabilities:
  1. OID resolution — map WAL relfilenodes to schema.table names via psql.
  2. Version detection — detect the PG server major version.
  3. pg_waldump discovery — find the versioned pg_waldump binary.
"""

from __future__ import annotations

import os
import subprocess
from typing import Dict, List, Optional, Tuple

from pg_wal_analyer.core.event import WalEvent

# Schemas considered "system/catalog" and excluded by default.
CATALOG_SCHEMAS = frozenset({
    "pg_catalog",
    "information_schema",
    "pg_toast",
})

# PostgreSQL's FirstNormalObjectId.  User-created objects always get OIDs at or
# above this value; anything below belongs to the bootstrap catalog.
FIRST_NORMAL_OID = 16384

# Standard locations to search for versioned pg_waldump binaries.
_WALDUMP_TEMPLATES = [
    "/usr/lib/postgresql/{major}/bin/pg_waldump",
    "/usr/pgsql-{major}/bin/pg_waldump",
    "/usr/local/pgsql-{major}/bin/pg_waldump",
    "/opt/homebrew/opt/postgresql@{major}/bin/pg_waldump",
]


# ── psql helper ──────────────────────────────────────────────────────────────

def _psql_base(
    host: str,
    port: int,
    dbname: str,
    user: str,
    psql: str,
) -> List[str]:
    cmd = [psql]
    if host:
        cmd += ["-h", host]
    if port:
        cmd += ["-p", str(port)]
    if user:
        cmd += ["-U", user]
    cmd += ["-d", dbname or "postgres", "-t", "-A"]
    return cmd


def _run_psql(cmd: List[str], timeout: int = 10) -> Optional[str]:
    try:
        proc = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout)
        return proc.stdout if proc.returncode == 0 else None
    except Exception:
        return None


# ── OID resolution ────────────────────────────────────────────────────────────

def resolve_oids(
    host: str = "",
    port: int = 0,
    dbname: str = "postgres",
    user: str = "",
    psql: str = "psql",
    verbose: bool = False,
) -> Dict[int, Tuple[str, str]]:
    """Return ``{relfilenode: (schema, table)}`` for all user-visible relations.

    Queries the live PostgreSQL cluster. Falls back to an empty dict on any
    connection failure so the tool stays useful without DB access.
    """
    sql = (
        "SELECT c.relfilenode, n.nspname, c.relname "
        "FROM pg_class c "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind IN ('r','t','m','p','i') AND c.relfilenode > 0"
    )
    cmd = _psql_base(host, port, dbname, user, psql) + ["-c", sql]
    if verbose:
        import sys
        print(f"# enricher: {' '.join(cmd)}", file=sys.stderr)

    output = _run_psql(cmd)
    if output is None:
        return {}

    result: Dict[int, Tuple[str, str]] = {}
    for line in output.splitlines():
        parts = line.strip().split("|")
        if len(parts) == 3:
            try:
                result[int(parts[0])] = (parts[1], parts[2])
            except ValueError:
                pass
    return result


# ── Version detection ─────────────────────────────────────────────────────────

def detect_major_version(
    host: str = "",
    port: int = 0,
    dbname: str = "postgres",
    user: str = "",
    psql: str = "psql",
) -> Optional[int]:
    """Return the PG server's major version (e.g. 15) or None on failure."""
    cmd = _psql_base(host, port, dbname, user, psql) + [
        "-c", "SHOW server_version_num",
    ]
    output = _run_psql(cmd, timeout=5)
    if output is None:
        return None
    v = output.strip()
    return int(v) // 10000 if v.isdigit() else None


def find_waldump_for_version(major: int) -> Optional[str]:
    """Return the path to ``pg_waldump`` for the given PG major version."""
    for template in _WALDUMP_TEMPLATES:
        path = template.format(major=major)
        if os.path.isfile(path) and os.access(path, os.X_OK):
            return path
    return None


# ── Enrichment helpers ────────────────────────────────────────────────────────

def enrich_event(
    event: WalEvent,
    oid_map: Dict[int, Tuple[str, str]],
) -> None:
    """Populate schema/table on the event in-place from the OID map."""
    if event.relation_oid is not None:
        entry = oid_map.get(event.relation_oid)
        if entry:
            event.schema, event.table = entry


def is_catalog_event(event: WalEvent, include_catalogs: bool = False) -> bool:
    """Return True if this event belongs to a system catalog and should be skipped.

    Events without a relation (COMMIT, ABORT, ASSIGNMENT) are never skipped.
    """
    if include_catalogs:
        return False
    if event.relation_oid is None:
        return False  # transaction-level records have no relation
    # After enrichment: check schema name.
    if event.schema in CATALOG_SCHEMAS:
        return True
    # Without enrichment: use the FirstNormalObjectId heuristic.
    if event.schema is None and event.relation_oid < FIRST_NORMAL_OID:
        return True
    return False

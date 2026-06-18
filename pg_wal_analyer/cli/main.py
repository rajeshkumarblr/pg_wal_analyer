"""CLI entry points for pg_wal_analyer.

Three sub-commands:
  analyze   decode WAL, apply filters, print results
  stats     decode WAL, aggregate and print per-table statistics
  tail      continuously follow WAL and stream records

Environment variables
---------------------
PG_WAL_DIR        Default WAL directory (overridden by positional arg).
PG_WALDUMP_BIN    Default pg_waldump binary path (overridden by --pg-waldump).
PGHOST            Default PG host (overridden by --pg-host).
PGPORT            Default PG port (overridden by --pg-port).
PGUSER            Default PG user (overridden by --pg-user).
PGDATABASE        Default PG database (overridden by --pg-dbname).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import shlex
import sys
from typing import Optional

from pg_wal_analyer import __version__
from pg_wal_analyer.backends.waldump import PgWaldumpBackend
from pg_wal_analyer.core.filter import matches
from pg_wal_analyer.core.stats import aggregate
from pg_wal_analyer.core.transaction import backfill_timestamps
from pg_wal_analyer.enrichers.metadata import (
    detect_major_version,
    enrich_event,
    find_waldump_for_version,
    is_catalog_event,
    resolve_oids,
)
from pg_wal_analyer.renderers import render_csv, render_json, render_jsonl, render_table
from pg_wal_analyer.renderers import _to_dict


def _parse_time(value: str) -> dt.datetime:
    raw = value.strip().replace(" ", "T", 1)
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    parsed = dt.datetime.fromisoformat(raw)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def _parse_interval(value: str) -> dt.timedelta:
    import re
    m = re.fullmatch(r"\s*(\d+)\s*([a-zA-Z]+)\s*", value)
    if not m:
        raise argparse.ArgumentTypeError("--interval must be like 5min or 2h")
    n, unit = int(m.group(1)), m.group(2).lower()
    if unit in {"s", "sec", "secs", "second", "seconds"}:
        return dt.timedelta(seconds=n)
    if unit in {"m", "min", "mins", "minute", "minutes"}:
        return dt.timedelta(minutes=n)
    if unit in {"h", "hr", "hrs", "hour", "hours"}:
        return dt.timedelta(hours=n)
    if unit in {"d", "day", "days"}:
        return dt.timedelta(days=n)
    raise argparse.ArgumentTypeError(f"unknown interval unit: {unit}")


def _pg_conn_args(args) -> tuple:
    host   = getattr(args, "pg_host",   None) or os.environ.get("PGHOST",     "")
    port   = getattr(args, "pg_port",   0)    or int(os.environ.get("PGPORT",  "0"))
    user   = getattr(args, "pg_user",   None) or os.environ.get("PGUSER",     "")
    dbname = getattr(args, "pg_dbname", None) or os.environ.get("PGDATABASE", "postgres")
    return host, port, user, dbname


def _resolve_wal_path(args) -> str:
    if args.wal_path:
        return args.wal_path
    return os.environ.get("PG_WAL_DIR", "")


def _resolve_waldump(args) -> str:
    explicit = getattr(args, "pg_waldump", "")
    if explicit:
        return explicit
    env_bin = os.environ.get("PG_WALDUMP_BIN", "").strip()
    if env_bin:
        return env_bin
    host, port, user, dbname = _pg_conn_args(args)
    psql = getattr(args, "psql", "psql")
    major = detect_major_version(host=host, port=port, dbname=dbname, user=user, psql=psql)
    if major is not None:
        versioned = find_waldump_for_version(major)
        if versioned:
            if getattr(args, "verbose", False):
                print(f"# auto-selected pg_waldump for PG {major}: {versioned}", file=sys.stderr)
            return versioned
    return "pg_waldump"


def _resolve_oid_map(args) -> dict:
    if getattr(args, "no_enrich", False):
        return {}
    host, port, user, dbname = _pg_conn_args(args)
    psql    = getattr(args, "psql", "psql")
    verbose = getattr(args, "verbose", False)
    oid_map = resolve_oids(host=host, port=port, dbname=dbname, user=user,
                           psql=psql, verbose=verbose)
    if verbose:
        print(f"# enricher: resolved {len(oid_map)} OIDs", file=sys.stderr)
    return oid_map


def _make_backend(args) -> PgWaldumpBackend:
    return PgWaldumpBackend(
        pg_waldump = _resolve_waldump(args),
        extra_args = shlex.split(args.pg_waldump_args) if args.pg_waldump_args else [],
        wal_path   = _resolve_wal_path(args),
        verbose    = getattr(args, "verbose", False),
    )


def _build_filter_kwargs(args) -> dict:
    start_time: Optional[dt.datetime] = None
    end_time:   Optional[dt.datetime] = None
    if args.interval:
        delta      = _parse_interval(args.interval)
        end_time   = dt.datetime.now(dt.timezone.utc)
        start_time = end_time - delta
    else:
        if args.start_time:
            start_time = _parse_time(args.start_time)
        if args.end_time:
            end_time = _parse_time(args.end_time)
    ops = None
    if args.op:
        raw_ops = {o.strip().lower() for o in args.op.split(",")}
        mapping = {"i": "insert", "u": "update", "d": "delete",
                   "insert": "insert", "update": "update", "delete": "delete"}
        ops = {mapping[o] for o in raw_ops if o in mapping}
    return {
        "start_time": start_time,
        "end_time":   end_time,
        "databases":  {args.database} if args.database else None,
        "schemas":    {args.schema}   if args.schema   else None,
        "tables":     {args.table}    if args.table     else None,
        "operations": ops,
        "xid":        int(args.xid)   if args.xid       else None,
        "lsn_start":  args.lsn_start  or None,
        "lsn_end":    args.lsn_end    or None,
        "search":     args.search.strip() or None,
    }


def _stream_events(backend, oid_map, filters, include_catalogs):
    for e in backend.events():
        if oid_map:
            enrich_event(e, oid_map)
        if is_catalog_event(e, include_catalogs=include_catalogs):
            continue
        if matches(e, **filters):
            yield e


def _collect_events(backend, oid_map, include_catalogs):
    """Decode + enrich + catalog-skip, returning a materialized list.

    Used by bounded scans (analyze/stats) so timestamps can be backfilled from
    commit records before time-window filtering is applied.
    """
    events = []
    for e in backend.events():
        if oid_map:
            enrich_event(e, oid_map)
        if is_catalog_event(e, include_catalogs=include_catalogs):
            continue
        events.append(e)
    return events


def cmd_analyze(args) -> int:
    backend          = _make_backend(args)
    filters          = _build_filter_kwargs(args)
    oid_map          = _resolve_oid_map(args)
    include_catalogs = getattr(args, "include_catalogs", False)
    events = _collect_events(backend, oid_map, include_catalogs)
    backfill_timestamps(events)
    filtered = [e for e in events if matches(e, **filters)]
    fmt = getattr(args, "format", "table")
    if fmt == "table":
        lines = render_table(filtered)
    elif fmt == "json":
        lines = render_json(filtered)
    elif fmt == "jsonl":
        lines = render_jsonl(filtered)
    else:
        lines = render_csv(filtered)
    for line in lines:
        print(line)
    if not getattr(args, "no_summary", False):
        print(f"\n# {len(filtered)} record(s) matched", file=sys.stderr)
    return 0


def cmd_stats(args) -> int:
    backend          = _make_backend(args)
    filters          = _build_filter_kwargs(args)
    oid_map          = _resolve_oid_map(args)
    include_catalogs = getattr(args, "include_catalogs", False)
    events = _collect_events(backend, oid_map, include_catalogs)
    backfill_timestamps(events)
    filtered = [e for e in events if matches(e, **filters)]
    stats = aggregate(filtered)
    for line in stats.render_table():
        print(line)
    return 0


def cmd_tail(args) -> int:
    backend = PgWaldumpBackend(
        pg_waldump = _resolve_waldump(args),
        extra_args = shlex.split(args.pg_waldump_args) if args.pg_waldump_args else [],
        wal_path   = _resolve_wal_path(args),
        follow     = True,
        verbose    = getattr(args, "verbose", False),
    )
    filters          = _build_filter_kwargs(args)
    oid_map          = _resolve_oid_map(args)
    include_catalogs = getattr(args, "include_catalogs", False)
    fmt              = getattr(args, "format", "jsonl")
    out = open(args.output, "a", encoding="utf-8") if args.output else sys.stdout
    try:
        for event in _stream_events(backend, oid_map, filters, include_catalogs):
            if fmt == "jsonl":
                line = json.dumps(_to_dict(event), default=str)
            elif fmt == "table":
                line = "\n".join(render_table([event]))
            else:
                line = json.dumps(_to_dict(event), default=str)
            print(line, file=out, flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        if args.output and out is not sys.stdout:
            out.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pg-wal-analyer",
        description=(
            "PostgreSQL WAL analysis toolkit.\n\n"
            "Env vars: PG_WAL_DIR, PG_WALDUMP_BIN, PGHOST, PGPORT, PGUSER, PGDATABASE"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("wal_path", nargs="?", default="",
        help="WAL dir or segment file. Falls back to $PG_WAL_DIR.")
    shared.add_argument("--pg-waldump", default="",
        help="pg_waldump binary. Auto-detected from PG version if omitted. Overrides $PG_WALDUMP_BIN.")
    shared.add_argument("--pg-waldump-args", default="")
    shared.add_argument("--pg-host",   default="", help="PG host/socket. Overrides $PGHOST.")
    shared.add_argument("--pg-port",   type=int, default=0, help="PG port. Overrides $PGPORT.")
    shared.add_argument("--pg-user",   default="", help="PG user. Overrides $PGUSER.")
    shared.add_argument("--pg-dbname", default="", help="PG database. Overrides $PGDATABASE.")
    shared.add_argument("--psql", default="psql")
    shared.add_argument("--no-enrich", action="store_true",
        help="Skip OID->name resolution; show raw OIDs.")
    shared.add_argument("--include-catalogs", action="store_true",
        help="Include PG system/catalog tables (hidden by default).")
    shared.add_argument("--start-time", default="")
    shared.add_argument("--end-time",   default="")
    shared.add_argument("--interval",   default="")
    shared.add_argument("--database",   default="")
    shared.add_argument("--schema",     default="")
    shared.add_argument("--table",      default="")
    shared.add_argument("--op",         default="")
    shared.add_argument("--xid",        default="")
    shared.add_argument("--lsn-start",  default="")
    shared.add_argument("--lsn-end",    default="")
    shared.add_argument("--search",     default="")
    shared.add_argument("--verbose", action="store_true")

    p_a = sub.add_parser("analyze", parents=[shared])
    p_a.add_argument("--format", default="table",
        choices=["table", "json", "jsonl", "csv"])
    p_a.add_argument("--no-summary", action="store_true")

    sub.add_parser("stats", parents=[shared])

    p_t = sub.add_parser("tail", parents=[shared])
    p_t.add_argument("--format", default="jsonl",
        choices=["table", "json", "jsonl", "csv"])
    p_t.add_argument("--output", default="")

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    if args.command == "analyze":
        sys.exit(cmd_analyze(args))
    elif args.command == "stats":
        sys.exit(cmd_stats(args))
    elif args.command == "tail":
        sys.exit(cmd_tail(args))


if __name__ == "__main__":
    main()

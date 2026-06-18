"""CLI entry points for pg_wal_analyer.

Three sub-commands:
  analyze   decode WAL, apply filters, print results
  stats     decode WAL, aggregate and print per-table statistics
  tail      continuously follow WAL and stream records
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys
from typing import Optional

from pg_wal_analyer import __version__
from pg_wal_analyer.backends.waldump import PgWaldumpBackend
from pg_wal_analyer.core.filter import matches
from pg_wal_analyer.core.stats import aggregate
from pg_wal_analyer.renderers import render_table, render_json, render_jsonl, render_csv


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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pg-wal-analyer",
        description="PostgreSQL WAL analysis toolkit",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    # ── shared parent for analyze / stats / tail ──────────────────────────────
    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("wal_path", nargs="?", default="",
        help="WAL directory or segment file (auto-detected when omitted)")
    shared.add_argument("--pg-waldump", default="pg_waldump",
        help="Path to pg_waldump binary")
    shared.add_argument("--pg-waldump-args", default="",
        help="Extra raw args forwarded to pg_waldump")

    # time window
    shared.add_argument("--start-time", default="")
    shared.add_argument("--end-time", default="")
    shared.add_argument("--interval", default="")

    # namespace filters
    shared.add_argument("--database", default="",
        help="Filter by database name")
    shared.add_argument("--schema", default="",
        help="Filter by schema name")
    shared.add_argument("--table", default="",
        help="Filter by table name (may include schema, e.g. public.orders)")

    # operation filter
    shared.add_argument("--op", default="",
        help="Filter operations: comma-separated list of insert,update,delete")

    # other filters
    shared.add_argument("--xid", default="",
        help="Filter by transaction ID")
    shared.add_argument("--lsn-start", default="",
        help="Minimum LSN (inclusive)")
    shared.add_argument("--lsn-end", default="",
        help="Maximum LSN (inclusive)")
    shared.add_argument("--search", default="",
        help="Case-insensitive substring filter on raw record text")

    # ── analyze ───────────────────────────────────────────────────────────────
    p_analyze = sub.add_parser("analyze", parents=[shared],
        help="Decode WAL, apply filters, and print records")
    p_analyze.add_argument("--format", default="table",
        choices=["table", "json", "jsonl", "csv"],
        help="Output format (default: table)")
    p_analyze.add_argument("--no-summary", action="store_true",
        help="Suppress the matched/total footer line")

    # ── stats ─────────────────────────────────────────────────────────────────
    sub.add_parser("stats", parents=[shared],
        help="Decode WAL and show per-table operation counts")

    # ── tail ──────────────────────────────────────────────────────────────────
    p_tail = sub.add_parser("tail", parents=[shared],
        help="Continuously follow WAL and stream records")
    p_tail.add_argument("--format", default="jsonl",
        choices=["table", "json", "jsonl", "csv"],
        help="Output format for streaming (default: jsonl)")
    p_tail.add_argument("--output", default="",
        help="Append output to this file instead of stdout")

    return parser


def _build_filter_kwargs(args) -> dict:
    """Translate parsed CLI args into filter.matches() keyword arguments."""
    import shlex

    start_time: Optional[dt.datetime] = None
    end_time:   Optional[dt.datetime] = None

    if args.interval:
        delta = _parse_interval(args.interval)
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


def _make_backend(args) -> PgWaldumpBackend:
    import shlex
    return PgWaldumpBackend(
        pg_waldump = args.pg_waldump,
        extra_args = shlex.split(args.pg_waldump_args) if args.pg_waldump_args else [],
        wal_path   = args.wal_path,
    )


def cmd_analyze(args) -> int:
    backend = _make_backend(args)
    filters = _build_filter_kwargs(args)

    filtered = [e for e in backend.events() if matches(e, **filters)]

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
    backend = _make_backend(args)
    filters = _build_filter_kwargs(args)

    filtered = [e for e in backend.events() if matches(e, **filters)]
    stats = aggregate(filtered)
    for line in stats.render_table():
        print(line)
    return 0


def cmd_tail(args) -> int:
    import shlex

    backend = PgWaldumpBackend(
        pg_waldump = args.pg_waldump,
        extra_args = shlex.split(args.pg_waldump_args) if args.pg_waldump_args else [],
        wal_path   = args.wal_path,
        follow     = True,
    )
    filters = _build_filter_kwargs(args)
    fmt = getattr(args, "format", "jsonl")

    import json
    from pg_wal_analyer.renderers import _to_dict

    out = open(args.output, "a", encoding="utf-8") if args.output else sys.stdout
    try:
        for event in backend.events():
            if not matches(event, **filters):
                continue
            if fmt == "jsonl":
                line = json.dumps(_to_dict(event), default=str)
            elif fmt == "table":
                from pg_wal_analyer.renderers import render_table
                lines = render_table([event])
                line = "\n".join(lines)
            else:
                line = json.dumps(_to_dict(event), default=str)
            print(line, file=out, flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        if args.output and out is not sys.stdout:
            out.close()
    return 0


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    if args.command == "analyze":
        sys.exit(cmd_analyze(args))
    elif args.command == "stats":
        sys.exit(cmd_stats(args))
    elif args.command == "tail":
        sys.exit(cmd_tail(args))

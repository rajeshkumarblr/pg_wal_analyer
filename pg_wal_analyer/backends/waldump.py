"""pg_waldump backend.

Wraps the external pg_waldump binary, parses its text output, and yields
normalized WalEvent objects. This is the default backend for v1.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
import datetime as dt
from typing import Dict, Iterator, List, Optional, Sequence

from pg_wal_analyer.core.event import (
    WalEvent,
    OPERATION_INSERT,
    OPERATION_UPDATE,
    OPERATION_DELETE,
    OPERATION_COMMIT,
    OPERATION_ABORT,
    OPERATION_ASSIGN,
    OPERATION_OTHER,
)

# ── regex patterns matching pg_waldump output lines ──────────────────────────

_LSN_RE     = re.compile(r"\blsn:\s*([0-9A-Fa-f]+/[0-9A-Fa-f]+)", re.I)
_PREV_RE    = re.compile(r"\bprev\s+([0-9A-Fa-f]+/[0-9A-Fa-f]+)", re.I)
_XID_RE     = re.compile(r"\btx:\s*([0-9]+)", re.I)
_RMGR_RE    = re.compile(r"^rmgr:\s*(\S+)", re.I)
_REL_RE     = re.compile(r"\brel\s+([0-9]+)/([0-9]+)/([0-9]+)\b", re.I)
_DESC_RE    = re.compile(r"\bdesc:\s*(.*)", re.I)

# Commit/abort desc carries the transaction timestamp right after the keyword,
# e.g. "COMMIT 2026-06-10 10:00:00.123456 UTC" or "ABORT 2026-06-10 10:00:00 UTC".
_COMMIT_TS_RE = re.compile(
    r"\b(?:COMMIT|ABORT)\s+(\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d+)?)", re.I
)

# benign pg_waldump tail messages (expected at end of live WAL)
_TAIL_MARKERS = (
    "invalid record length",
    "invalid magic number",
    "invalid resource manager id",
    "record with incorrect prev-link",
    "record with invalid length",
    "missing contrecord",
)


# Resource managers that emit row-level data changes. Index AMs (Btree, Hash,
# Gist, etc.) also use INSERT/DELETE wording in their desc text, but those are
# index maintenance records, NOT logical row changes, so they must be excluded.
_HEAP_RMGRS = {"heap", "heap2"}
_XACT_RMGRS = {"transaction", "xact"}

# Leading desc tokens that map to logical row operations (heap rmgrs only).
_INSERT_TOKENS = {"INSERT", "MULTI_INSERT"}
_UPDATE_TOKENS = {"UPDATE", "HOT_UPDATE"}
_DELETE_TOKENS = {"DELETE"}


def _parse_operation(rmgr: Optional[str], desc: str) -> Optional[str]:
    if not desc:
        return None

    # The record kind is the first whitespace-delimited token of desc. Strip any
    # trailing flag such as "+INIT" (e.g. "INSERT+INIT", "MULTI_INSERT+INIT").
    token = desc.split(None, 1)[0].upper()
    base = token.split("+", 1)[0]

    rmgr_lc = rmgr.lower() if rmgr else ""

    if rmgr_lc in _HEAP_RMGRS:
        if base in _INSERT_TOKENS:
            return OPERATION_INSERT
        if base in _UPDATE_TOKENS:
            return OPERATION_UPDATE
        if base in _DELETE_TOKENS:
            return OPERATION_DELETE
        # Other heap activity (LOCK, PRUNE, VACUUM, FREEZE_PAGE, LOCK_UPDATED…).
        return OPERATION_OTHER

    if rmgr_lc in _XACT_RMGRS:
        if base == "COMMIT":
            return OPERATION_COMMIT
        if base == "ABORT":
            return OPERATION_ABORT
        if base == "ASSIGNMENT":
            return OPERATION_ASSIGN
        return OPERATION_OTHER

    # Any other resource manager (Btree, Sequence, XLOG, Standby, …) is not a
    # logical row change.
    return None


def _parse_commit_timestamp(desc: str) -> Optional[dt.datetime]:
    """Extract the transaction timestamp from a COMMIT/ABORT desc, as UTC.

    pg_waldump prints the timestamp in the server's log timezone. We attach UTC;
    clusters used for forensic analysis are conventionally run in UTC. Returns
    None if no timestamp is present.
    """
    match = _COMMIT_TS_RE.search(desc)
    if not match:
        return None
    raw = match.group(1).replace(" ", "T")
    # Normalize fractional seconds to 6 digits; fromisoformat (3.10) is strict.
    if "." in raw:
        head, frac = raw.split(".", 1)
        raw = f"{head}.{(frac + '000000')[:6]}"
    try:
        return dt.datetime.fromisoformat(raw).replace(tzinfo=dt.timezone.utc)
    except ValueError:
        return None


def _parse_line(line: str) -> Optional[WalEvent]:
    lsn_m  = _LSN_RE.search(line)
    if not lsn_m:
        return None

    prev_m = _PREV_RE.search(line)
    xid_m  = _XID_RE.search(line)
    rmgr_m = _RMGR_RE.match(line)
    rel_m  = _REL_RE.search(line)
    desc_m = _DESC_RE.search(line)

    desc_text = desc_m.group(1).strip() if desc_m else ""
    rmgr_name = rmgr_m.group(1) if rmgr_m else None
    operation = _parse_operation(rmgr_name, desc_text)

    timestamp = None
    if operation in (OPERATION_COMMIT, OPERATION_ABORT):
        timestamp = _parse_commit_timestamp(desc_text)

    event = WalEvent(
        lsn      = lsn_m.group(1),
        prev_lsn = prev_m.group(1) if prev_m else None,
        xid      = int(xid_m.group(1)) if xid_m else None,
        timestamp        = timestamp,
        resource_manager = rmgr_name,
        record_type      = desc_text.split()[0] if desc_text else None,
        operation        = operation,
        tablespace_oid   = int(rel_m.group(1)) if rel_m else None,
        database_oid     = int(rel_m.group(2)) if rel_m else None,
        relation_oid     = int(rel_m.group(3)) if rel_m else None,
        raw              = line.rstrip(),
    )
    return event


class PgWaldumpBackend:
    """WAL decode backend that calls the external pg_waldump binary."""

    def __init__(
        self,
        pg_waldump: str = "pg_waldump",
        extra_args: Optional[Sequence[str]] = None,
        wal_path: str = "",
        start_lsn: Optional[str] = None,
        end_lsn: Optional[str] = None,
        xid: Optional[int] = None,
        follow: bool = False,
        show_tail_warning: bool = False,
        verbose: bool = False,
    ) -> None:
        self._pg_waldump     = pg_waldump
        self._extra_args     = list(extra_args or [])
        self._wal_path       = wal_path
        self._start_lsn      = start_lsn
        self._end_lsn        = end_lsn
        self._xid            = xid
        self._follow         = follow
        self._show_tail_warning = show_tail_warning
        self._verbose        = verbose

    # ── WALBackend protocol ───────────────────────────────────────────────────

    def info(self) -> Dict:
        try:
            proc = subprocess.run(
                [self._pg_waldump, "--version"],
                text=True,
                capture_output=True,
            )
            return {"backend": "pg_waldump", "version": proc.stdout.strip()}
        except FileNotFoundError:
            return {"backend": "pg_waldump", "version": "not found"}

    def events(self) -> Iterator[WalEvent]:
        cmd = self._build_cmd()
        if self._verbose:
            print(f"# running: {' '.join(shlex.quote(c) for c in cmd)}", file=sys.stderr)

        proc = subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert proc.stdout is not None

        lines_seen = 0
        try:
            for line in proc.stdout:
                event = _parse_line(line)
                if event is not None:
                    lines_seen += 1
                    yield event
        finally:
            proc.wait()
            stderr_text = proc.stderr.read() if proc.stderr else ""
            if proc.returncode not in (0, 1):
                print(
                    f"pg_waldump exited {proc.returncode}: {stderr_text[:400]}",
                    file=sys.stderr,
                )
            elif stderr_text:
                is_tail = any(m in stderr_text.lower() for m in _TAIL_MARKERS)
                if not is_tail:
                    # Unexpected stderr — always show so problems are visible.
                    print(f"pg_waldump stderr: {stderr_text[:400]}", file=sys.stderr)
                elif self._show_tail_warning:
                    print(f"[tail] {stderr_text.strip()}", file=sys.stderr)

            if self._verbose:
                print(f"# pg_waldump exit={proc.returncode}, events parsed={lines_seen}", file=sys.stderr)

            if proc.stdout:
                proc.stdout.close()
            if proc.stderr:
                proc.stderr.close()
    # ── helpers ───────────────────────────────────────────────────────────────

    def _wal_segments(self, wal_dir: str) -> List[str]:
        """Return sorted list of 24-char WAL segment filenames in wal_dir."""
        seg_re = re.compile(r"^[0-9A-F]{24}$")
        try:
            return sorted(
                name for name in os.listdir(wal_dir)
                if seg_re.match(name)
            )
        except OSError:
            return []

    def _build_cmd(self) -> List[str]:
        cmd: List[str] = [self._pg_waldump, *self._extra_args]

        if self._start_lsn:
            cmd += ["-s", self._start_lsn]
        if self._end_lsn:
            cmd += ["-e", self._end_lsn]
        if self._xid is not None:
            cmd += ["-x", str(self._xid)]
        if self._follow:
            cmd += ["-f"]

        if self._wal_path:
            if os.path.isdir(self._wal_path):
                segments = self._wal_segments(self._wal_path)
                if not segments:
                    print(
                        f"pg_wal_analyer: no WAL segments found in {self._wal_path}",
                        file=sys.stderr,
                    )
                else:
                    # Decode all segments: pass first as start and last as end.
                    # pg_waldump reads all segments between startseg and endseg.
                    cmd += ["-p", self._wal_path, segments[0], segments[-1]]
            else:
                cmd.append(self._wal_path)

        return cmd

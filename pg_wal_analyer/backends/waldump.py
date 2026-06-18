"""pg_waldump backend.

Wraps the external pg_waldump binary, parses its text output, and yields
normalized WalEvent objects. This is the default backend for v1.
"""

from __future__ import annotations

import re
import shlex
import subprocess
import sys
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

# benign pg_waldump tail messages (expected at end of live WAL)
_TAIL_MARKERS = (
    "invalid record length",
    "invalid magic number",
    "invalid resource manager id",
    "record with incorrect prev-link",
    "record with invalid length",
    "missing contrecord",
)


def _parse_operation(rmgr: Optional[str], desc: str) -> Optional[str]:
    d = desc.upper()
    if "INSERT" in d or "MULTI_INSERT" in d:
        return OPERATION_INSERT
    if "UPDATE" in d:
        return OPERATION_UPDATE
    if "DELETE" in d:
        return OPERATION_DELETE
    if "COMMIT" in d:
        return OPERATION_COMMIT
    if "ABORT" in d:
        return OPERATION_ABORT
    if "ASSIGNMENT" in d:
        return OPERATION_ASSIGN
    if rmgr and rmgr.lower() in {"heap", "heap2"}:
        return OPERATION_OTHER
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

    event = WalEvent(
        lsn      = lsn_m.group(1),
        prev_lsn = prev_m.group(1) if prev_m else None,
        xid      = int(xid_m.group(1)) if xid_m else None,
        resource_manager = rmgr_name,
        record_type      = desc_text.split()[0] if desc_text else None,
        operation        = _parse_operation(rmgr_name, desc_text),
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
    ) -> None:
        self._pg_waldump     = pg_waldump
        self._extra_args     = list(extra_args or [])
        self._wal_path       = wal_path
        self._start_lsn      = start_lsn
        self._end_lsn        = end_lsn
        self._xid            = xid
        self._follow         = follow
        self._show_tail_warning = show_tail_warning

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
        proc = subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        assert proc.stdout is not None

        try:
            for line in proc.stdout:
                event = _parse_line(line)
                if event is not None:
                    yield event
        finally:
            proc.wait()
            if proc.returncode not in (0, 1):
                stderr = proc.stderr.read() if proc.stderr else ""
                if not any(m in stderr.lower() for m in _TAIL_MARKERS):
                    print(
                        f"pg_waldump exited {proc.returncode}: {stderr[:400]}",
                        file=sys.stderr,
                    )
            elif self._show_tail_warning:
                stderr = proc.stderr.read() if proc.stderr else ""
                if any(m in stderr.lower() for m in _TAIL_MARKERS):
                    print(f"[tail] {stderr.strip()}", file=sys.stderr)

    # ── helpers ───────────────────────────────────────────────────────────────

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
            import os
            if os.path.isdir(self._wal_path):
                cmd += ["-p", self._wal_path]
            else:
                cmd.append(self._wal_path)

        return cmd

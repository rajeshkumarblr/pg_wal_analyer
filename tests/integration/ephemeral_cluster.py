"""Throwaway PostgreSQL cluster for integration tests.

Spins up a fully isolated cluster in a temp directory using ``initdb`` /
``pg_ctl``, talks to it over a private Unix socket, and tears it down on exit.
Nothing touches the developer's real cluster on port 9712.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
from typing import List, Optional, Tuple

# PG major versions we know how to locate, newest-first preference is not
# important here; we just need one whose binaries are all present.
_CANDIDATE_VERSIONS = (15, 16, 17, 18)

_BIN_TEMPLATES = [
    "/usr/lib/postgresql/{major}/bin",
    "/usr/pgsql-{major}/bin",
    "/usr/local/pgsql-{major}/bin",
    "/opt/homebrew/opt/postgresql@{major}/bin",
]


def _find_bindir() -> Optional[Tuple[int, str]]:
    """Return ``(major, bindir)`` for the first version with a full toolset."""
    needed = ("initdb", "pg_ctl", "postgres", "psql", "pg_waldump")
    for major in _CANDIDATE_VERSIONS:
        for template in _BIN_TEMPLATES:
            bindir = template.format(major=major)
            if all(
                os.access(os.path.join(bindir, tool), os.X_OK)
                for tool in needed
            ):
                return major, bindir
    return None


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class EphemeralCluster:
    """A self-contained PostgreSQL cluster usable as a context manager."""

    def __init__(self) -> None:
        found = _find_bindir()
        if found is None:
            raise RuntimeError("no usable PostgreSQL toolset found")
        self.major, self.bindir = found
        self.datadir = tempfile.mkdtemp(prefix="pgwa_e2e_")
        self.port = _free_port()
        # Keep the socket inside the data dir so it is private and cleaned up.
        self.socket_dir = self.datadir
        self._started = False

    # ── binary paths ─────────────────────────────────────────────────────────

    def bin(self, name: str) -> str:
        return os.path.join(self.bindir, name)

    @property
    def wal_dir(self) -> str:
        return os.path.join(self.datadir, "pg_wal")

    # ── lifecycle ────────────────────────────────────────────────────────────

    def initdb(self) -> None:
        subprocess.run(
            [self.bin("initdb"), "-D", self.datadir, "-U", "postgres",
             "--auth=trust", "-E", "UTF8"],
            check=True, capture_output=True, text=True,
        )
        # Append a fast, isolated config.
        conf = os.path.join(self.datadir, "postgresql.conf")
        with open(conf, "a", encoding="utf-8") as fh:
            fh.write("\n# pg_wal_analyer integration test settings\n")
            fh.write("listen_addresses = ''\n")           # socket only
            fh.write(f"unix_socket_directories = '{self.socket_dir}'\n")
            fh.write(f"port = {self.port}\n")
            fh.write("fsync = off\n")                       # speed; throwaway
            fh.write("full_page_writes = on\n")             # realistic WAL
            fh.write("wal_level = replica\n")
            fh.write("autovacuum = off\n")                  # no surprise WAL

    def start(self) -> None:
        subprocess.run(
            [self.bin("pg_ctl"), "-D", self.datadir, "-w", "-l",
             os.path.join(self.datadir, "logfile"), "start"],
            check=True, capture_output=True, text=True,
        )
        self._started = True

    def stop(self) -> None:
        if self._started:
            subprocess.run(
                [self.bin("pg_ctl"), "-D", self.datadir, "-m", "immediate", "stop"],
                capture_output=True, text=True,
            )
            self._started = False

    def cleanup(self) -> None:
        self.stop()
        shutil.rmtree(self.datadir, ignore_errors=True)

    # ── psql helpers ─────────────────────────────────────────────────────────

    def _psql_cmd(self, dbname: str) -> List[str]:
        return [
            self.bin("psql"), "-h", self.socket_dir, "-p", str(self.port),
            "-U", "postgres", "-d", dbname, "-v", "ON_ERROR_STOP=1",
            "-t", "-A", "--no-psqlrc",
        ]

    def sql(self, statement: str, dbname: str = "postgres") -> str:
        proc = subprocess.run(
            self._psql_cmd(dbname) + ["-c", statement],
            check=True, capture_output=True, text=True,
        )
        return proc.stdout.strip()

    def script(self, statements: str, dbname: str = "postgres") -> None:
        subprocess.run(
            self._psql_cmd(dbname),
            input=statements, check=True, capture_output=True, text=True,
        )

    # ── context manager ──────────────────────────────────────────────────────

    def __enter__(self) -> "EphemeralCluster":
        self.initdb()
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.cleanup()

"""Integration tests for pg_wal_analyer.

These tests spin up a real, throwaway PostgreSQL cluster, perform known
operations, and assert that the analyzer decodes them correctly end to end.
They are skipped automatically when no PostgreSQL binaries are available.
"""

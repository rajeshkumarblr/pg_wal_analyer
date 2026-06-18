# pg_wal_analyer

`pg_wal_analyer` is a PostgreSQL WAL analysis tool for operators and developers.

The goal is to make WAL easier to inspect for incident response, debugging, and
historical analysis by building a higher-level workflow on top of PostgreSQL's
existing WAL decoding tools.

## Initial Direction

Version 1 will focus on a practical CLI that uses `pg_waldump` as its decoding
backend and adds:

- time-window filtering
- database / schema / table filters
- operation filters (`insert`, `update`, `delete`)
- combined filters across those dimensions
- stats views
- archive support for local and cloud-backed WAL sources
- tail mode for continuous streaming

The project is intended for PostgreSQL in general, not any single product or
distribution.

## Why This Exists

PostgreSQL already provides low-level WAL tools such as `pg_waldump` and
`pg_walinspect`, but they are not optimized for operator-friendly workflows.

This project aims to provide:

- a simpler investigation workflow
- stable machine-readable output
- transaction-aware views
- archive-aware analysis
- a foundation for future tooling such as editor integrations and dashboards

## Planned v1 Scope

- external `pg_waldump` backend
- normalized event model
- filterable CLI output (`table`, `json`, `csv`, `jsonl`)
- stats mode
- tail/follow mode
- local and archived WAL inputs

## Non-Goals for v1

- bundling PostgreSQL binaries
- a native WAL parser
- a UI or editor extension

Those may come later once the CLI workflow and data model stabilize.

## License

MIT
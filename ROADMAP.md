# Roadmap

## Vision

Build a generic PostgreSQL WAL investigation toolkit that helps operators,
developers, and database engineers answer questions such as:

- What changed in this time window?
- Which transaction touched this table?
- Did it commit or abort?
- Which archived WAL segment contains the event?
- How do I continuously follow WAL activity in a usable stream?

This project should be PostgreSQL-focused and product-neutral.

## Guiding Decisions

### 1. Start with `pg_waldump`

Version 1 should use PostgreSQL's existing `pg_waldump` binary as the decode
backend instead of attempting a full native WAL parser.

Reasons:

- PostgreSQL already owns correctness for WAL decode
- version-specific WAL format handling is difficult and expensive to reimplement
- the main value of this project is workflow, filtering, enrichment, and UX
- this keeps v1 small enough to ship and validate quickly

### 2. Do not bundle PostgreSQL binaries in v1

Even though PostgreSQL is permissively licensed, bundling `pg_waldump` would
add avoidable maintenance overhead:

- per-platform packaging
- per-version binary management
- update and security burden
- larger release surface

Instead, v1 should detect and use an installed `pg_waldump` and provide clear
setup documentation.

### 3. Keep a backend abstraction

The codebase should be designed so that `pg_waldump` is only one backend.
Possible future backends:

- `pg_waldump` backend (v1 default)
- native Rust/C backend
- `pg_walinspect` SQL backend for environments where direct file access is not available

That preserves flexibility without forcing an early parser rewrite.

### 4. Prefer Python for v1

Python is the right starting point because:

- the first bottleneck is usually external WAL decode and I/O, not Python CPU
- iteration speed is more important than raw throughput for the first release
- the current prototype already proves the workflow direction
- parse-heavy pieces can move to Rust later if profiling justifies it

## v1 Product Scope

### Core Goals

Deliver a useful CLI for PostgreSQL WAL analysis with practical filtering and
streaming workflows.

### Filters

Support these filter dimensions in v1:

- time window: `start-time`, `end-time`, `interval`
- database
- schema
- table
- operation: `insert`, `update`, `delete`
- transaction id / xid
- LSN range
- free-text search on raw record descriptions

Support combinations of the above.

### Data Sources

Support these input modes in v1:

- local WAL directory
- local/NFS archive directory
- cloud archive providers behind a provider abstraction

Initial priority order:

1. local WAL directory
2. local archive / NFS
3. one cloud provider implementation
4. additional cloud providers after the interface stabilizes

Cloud/archive providers to plan for:

- AWS S3
- Azure Blob Storage
- Google Cloud Storage
- NFS / mounted archive directory

### Output Modes

Version 1 should support:

- human-readable table output
- JSON output
- CSV output
- JSONL output for streaming and pipelines

### Stats

Provide stats views such as:

- per table counts
- per schema counts
- per operation counts
- per xid summaries
- per time bucket summaries

### Tail Mode

Tail mode is a first-class v1 feature.

Requirements:

- continuously follow WAL activity
- stream records to stdout
- optionally write continuously to a file
- support machine-readable streaming output such as JSONL
- support a checkpoint/resume story later

## Suggested v1 Architecture

Keep the design modular from the beginning.

### Layers

1. input layer
   - live WAL
   - archive providers

2. backend decode layer
   - `pg_waldump` adapter

3. parse and normalize layer
   - convert decoder output into a stable event model

4. filter/query layer
   - apply time, namespace, operation, xid, and search filters

5. enrichment layer
   - map relfilenode / relation IDs to database, schema, and table names

6. output layer
   - table
   - json
   - csv
   - jsonl

7. runtime modes
   - snapshot analysis
   - stats
   - tail/follow

### Backend Interface

Define an internal backend contract early.

Example responsibilities:

- accept WAL input source and decode range
- emit raw decoded records
- report version / capability information
- hide backend-specific argument construction from the rest of the system

This keeps the rest of the project independent from `pg_waldump` specifics.

## Normalized Event Model

All backends should normalize to a common event structure.

Minimum fields for v1:

- lsn
- xid
- subxid
- timestamp
- resource manager
- operation
- relation identity
- database
- schema
- table
- source segment
- source kind (`live`, `archive`, etc.)
- raw description

This event model is the foundation for all renderers and future UI work.

## Non-Goals for v1

Do not do these in the first release:

- bundle `pg_waldump` binaries
- reimplement PostgreSQL WAL parsing in Rust/C
- build a full VS Code extension
- build a web dashboard
- over-optimize before measuring real bottlenecks

## Future Directions After v1

### v2

- richer transaction reconstruction
  - [x] commit-timestamp extraction from COMMIT/ABORT records
  - [x] backfill timestamps onto row changes (incl. subtransactions via ASSIGNMENT)
- better archive provider coverage
- checkpoint/resume for tail mode
- more detailed stats and summaries
- performance profiling and hotspots review

### v3

- optional native parser backend in Rust/C if needed
- editor integration, likely VS Code first
- visual timeline and transaction explorer

## Success Criteria for v1

Version 1 is successful if it can do all of the following well:

- analyze PostgreSQL WAL generically
- filter by time, database, schema, table, operation, and xid
- produce stable structured output
- support useful archive-based analysis
- stream live WAL in a tail mode
- stay simple to install and explain

## Immediate Next Steps

1. define the normalized event schema
2. define the CLI surface for `analyze`, `stats`, and `tail`
3. implement a `pg_waldump` backend adapter
4. implement namespace enrichment for database/schema/table mapping
5. implement snapshot mode before tail mode
6. add local archive/NFS support
7. add one cloud archive provider after the provider interface is stable
# clickhouse_el

An extract-load pipeline with one deliberate boundary in the middle:

```text
MSSQL --ADBC/Arrow--> durable Parquet file --ClickHouse HTTP--> ClickHouse
```

The Parquet file is the pipeline's “frozen tray of data”. If ClickHouse is
temporarily unavailable, loading can be retried from disk without querying
MSSQL again.

## Setup

Install [uv](https://docs.astral.sh/uv/) and the Microsoft SQL Server ADBC
driver. The Python package provides the ADBC manager; the native driver must be
installed and discoverable by ADBC as `mssql`.

```powershell
uv sync
Copy-Item config\pipeline.example.yml config\pipeline.yml
```

Set passwords as environment variables rather than putting secrets in YAML:

```powershell
$env:MSSQL_PASSWORD = "..."
$env:CLICKHOUSE_PASSWORD = "..."
```

Edit `config/pipeline.yml` with the table and date column to extract.

## Run

Preview SQL and output paths without connecting:

```powershell
uv run python -m ani.clickhouse.cli --config config/pipeline.yml --dry-run
```

Run configured tables:

```powershell
uv run python -m ani.clickhouse.cli --config config/pipeline.yml
```

Each monthly window opens a fresh MSSQL ADBC connection, streams Arrow batches
to `*.partial.parquet`, atomically renames the completed file, loads that file
into a ClickHouse staging table, publishes it, and only then saves a checkpoint.

`replace` truncates the target and inserts staged rows. `append` inserts staged
rows into the target. Target tables must already exist with compatible schemas.

This is reliable delivery, not automatic deduplication. If an `append` table
can receive updated source rows, confirm its source key and version rules
before choosing a ClickHouse deduplication engine.

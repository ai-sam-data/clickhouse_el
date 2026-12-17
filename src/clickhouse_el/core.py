from __future__ import annotations

import json
import os
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import adbc_driver_manager.dbapi as adbc
import clickhouse_connect
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from tenacity import Retrying, stop_after_attempt, wait_exponential

_ENV = re.compile(r"\$\{([A-Z0-9_]+)\}")


def expand_env(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: expand_env(item) for key, item in value.items()}
    if isinstance(value, list):
        return [expand_env(item) for item in value]
    if isinstance(value, str):
        def replace(match: re.Match[str]) -> str:
            name = match.group(1)
            if name not in os.environ:
                raise RuntimeError(f"Required environment variable {name} is not set")
            return os.environ[name]
        return _ENV.sub(replace, value)
    return value


def load_config(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as handle:
        return expand_env(yaml.safe_load(handle))


def quote_identifier(name: str) -> str:
    return "[" + name.replace("]", "]]" ) + "]"


def quote_ch_identifier(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def month_windows(start: datetime, cutoff: datetime) -> Iterator[tuple[datetime, datetime]]:
    current = start
    while current < cutoff:
        next_month = (current.replace(year=current.year + 1, month=1, day=1)
                      if current.month == 12
                      else current.replace(month=current.month + 1, day=1))
        end = min(next_month, cutoff)
        yield current, end
        current = end


@dataclass(frozen=True)
class TableSpec:
    name: str
    date_column: str | None
    mode: str


def query_for(source: dict[str, Any], table: TableSpec, start: datetime | None,
              end: datetime | None) -> str:
    table_ref = ".".join(quote_identifier(x) for x in (
        source["database"], source.get("schema", "dbo"), table.name))
    if start is None or end is None:
        return f"SELECT * FROM {table_ref}"
    column = quote_identifier(table.date_column or "")
    return (f"SELECT * FROM {table_ref} WHERE {column} >= '{start.isoformat(sep=' ', timespec='seconds')}' "
            f"AND {column} < '{end.isoformat(sep=' ', timespec='seconds')}'")


def parquet_path(root: Path, table: TableSpec, start: datetime | None) -> Path:
    suffix = "full" if start is None else f"{start:%Y-%m}"
    return root / table.name / f"{suffix}.parquet"


def mssql_connection(source: dict[str, Any]):
    uri = (f"Server={source['server']};Database={source['database']};"
           f"Uid={source['user']};Pwd={source['password']};"
           "TrustServerCertificate=true;Connection Timeout=600;")
    return adbc.connect(driver=source.get("driver", "mssql"), uri=uri)


def extract_to_parquet(source: dict[str, Any], table: TableSpec, start: datetime | None,
                       end: datetime | None, output: Path) -> int:
    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_suffix(".partial.parquet")
    partial.unlink(missing_ok=True)
    writer: pq.ParquetWriter | None = None
    rows = 0
    try:
        with mssql_connection(source) as connection:
            with connection.cursor() as cursor:
                cursor.execute(query_for(source, table, start, end))
                reader = cursor.fetch_record_batch()
                for batch in reader:
                    if writer is None:
                        writer = pq.ParquetWriter(partial, batch.schema)
                    writer.write_table(pa.Table.from_batches([batch]))
                    rows += batch.num_rows
        if writer is None:
            partial.unlink(missing_ok=True)
            return 0
        writer.close()
        partial.replace(output)
        return rows
    except Exception:
        if writer is not None:
            writer.close()
        partial.unlink(missing_ok=True)
        raise


def clickhouse_client(target: dict[str, Any]):
    return clickhouse_connect.get_client(
        host=target["host"], port=target.get("port", 8123),
        username=target["user"], password=target["password"],
        database=target["database"],
    )


def load_parquet_to_clickhouse(target: dict[str, Any], table: TableSpec, parquet: Path) -> None:
    client = clickhouse_client(target)
    stage = f"{table.name}__stage_{uuid.uuid4().hex[:12]}"
    database = quote_ch_identifier(target["database"])
    target_ref = f"{database}.{quote_ch_identifier(table.name)}"
    stage_ref = f"{database}.{quote_ch_identifier(stage)}"
    try:
        client.command(f"CREATE TABLE {stage_ref} AS {target_ref} ENGINE = MergeTree ORDER BY tuple()")
        client.command(f"INSERT INTO {stage_ref} FORMAT Parquet", data=parquet.read_bytes())
        if table.mode == "replace":
            client.command(f"TRUNCATE TABLE {target_ref}")
        client.command(f"INSERT INTO {target_ref} SELECT * FROM {stage_ref}")
    finally:
        client.command(f"DROP TABLE IF EXISTS {stage_ref}")
        client.close()


def checkpoint_key(table: TableSpec, start: datetime | None) -> str:
    return f"{table.name}:{start.isoformat() if start else 'full'}"


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(state, indent=2, default=str), encoding="utf-8")
    temporary.replace(path)


def run(config: dict[str, Any], dry_run: bool = False) -> None:
    source = config["databases"]["source"]
    target = config["databases"]["target"]
    settings = config["pipeline"]
    root = Path(settings["parquet_dir"])
    state_path = Path(settings["state_file"])
    state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {"completed": {}}
    cutoff = datetime.now(timezone.utc).replace(microsecond=0)
    initial = datetime.fromisoformat(settings["initial_from"].replace("Z", "+00:00"))
    for raw in settings["tables"]:
        table = TableSpec(raw["name"], raw.get("date_column"), raw.get("mode", "append"))
        windows = [(None, None)] if table.date_column is None else list(month_windows(initial, cutoff))
        for start, end in windows:
            key = checkpoint_key(table, start)
            output = parquet_path(root, table, start)
            if state["completed"].get(key):
                continue
            print(f"{table.name}: {query_for(source, table, start, end)} -> {output}")
            if dry_run:
                continue
            empty_window = False
            for attempt in Retrying(
                stop=stop_after_attempt(settings.get("retry_attempts", 3)),
                wait=wait_exponential(multiplier=settings.get("retry_wait_seconds", 5), max=60),
                reraise=True,
            ):
                with attempt:
                    if not output.exists():
                        rows = extract_to_parquet(source, table, start, end, output)
                        if rows == 0:
                            state["completed"][key] = {
                                "parquet": None,
                                "rows": 0,
                                "completed_at": datetime.now(timezone.utc).isoformat(),
                            }
                            save_state(state_path, state)
                            empty_window = True
                            break
                    load_parquet_to_clickhouse(target, table, output)
            if empty_window:
                continue
            state["completed"][key] = {
                "parquet": str(output),
                "completed_at": datetime.now(timezone.utc).isoformat(),
            }
            save_state(state_path, state)

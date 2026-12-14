"""Generate BigQuery DDL (CREATE TABLE statements) from `metadata/tables.yml`.

On GCP the medallion layers live in a dataset:

    <project>.<dataset>.bronze.<source>
    <project>.<dataset>.<silver_table>
    <project>.<dataset>.<gold_name>

This generator emits the `bq mkdataset` / `CREATE TABLE` script you would run
once to scaffold the schema, plus the INSERT-ish SQL that expresses the Silver
cleansing recipe. It reads the same metadata the pipeline uses, so the schema
and the transformation logic can never drift apart.

The output is plain text — no BigQuery client import — so it runs anywhere and
is reviewable in a PR. Point it at your real project and run the produced SQL
with `bq query --nouse_legacy_sql` or the BigQuery UI.

Run from the repo root:
    python -m src.etl.bq_schema                 # prints DDL to stdout
    python -m src.etl.bq_schema --out sql/      # also writes sql/schema.sql
"""

from __future__ import annotations

import argparse
import csv
import os
from typing import List, Optional

from ..metadata import Metadata, Source, load


def _bq_type_for(source: Source, col: str) -> str:
    """Infer a BigQuery column type from the metadata clean recipe."""
    clean = source.clean or {}
    if col in (clean.get("int_columns") or []):
        return "INTEGER"
    if col in (clean.get("numeric_columns") or []):
        return "FLOAT64"
    if col in (clean.get("date_columns") or []):
        return "DATE"
    if col == clean.get("status_column"):
        return "STRING"
    if any(c.get("name") == col for c in (clean.get("computed") or [])):
        return "FLOAT64"
    # SCD-2 audit columns
    if source.scd_type == 2 and col in ("version", "is_active"):
        return "INTEGER"
    if source.scd_type == 2 and col in ("valid_from", "valid_to"):
        return "DATE"
    return "STRING"


def _source_header(source: Source, root: str) -> List[str]:
    """The source's column names, read from its CSV header.

    The file header is the source of truth for *which* columns exist; the
    clean recipe only says how to type/coerce them. This keeps the DDL and
    the DML in lockstep — both are built from this same list.
    """
    path = source.path
    if source.scd_type == 2 and source.snapshots:
        path = source.snapshots[0].get("path") or source.path
    if not path:
        return []
    full = os.path.join(root, path)
    with open(full, "r", encoding="utf-8", newline="") as fh:
        reader = csv.reader(fh)
        return next(reader, [])


def _silver_columns(source: Source, root: str) -> List[str]:
    """Full column list of the Silver table: source header + computed + SCD-2 audit."""
    cols = list(_source_header(source, root))
    clean = source.clean or {}
    for comp in clean.get("computed") or []:
        if comp.get("name") and comp["name"] not in cols:
            cols.append(comp["name"])
    if source.scd_type == 2:
        for c in ("version", "valid_from", "valid_to", "is_active"):
            if c not in cols:
                cols.append(c)
    return cols


def bronze_table(dataset: str, source: Source) -> str:
    return f"{dataset}.bronze.{source.name}"


def bronze_ddl(dataset: str, source: Source, root: str) -> str:
    """Bronze is a raw mirror: every source column as STRING."""
    table = bronze_table(dataset, source)
    cols = _source_header(source, root)
    lines = [f"CREATE TABLE IF NOT EXISTS {table} ("]
    for i, c in enumerate(cols):
        comma = "," if i < len(cols) - 1 else ""
        lines.append(f"  {c:<24} STRING{comma}")
    return "\n".join(lines) + ");"


def ddl_for_source(dataset: str, source: Source, root: str) -> str:
    """Silver DDL: typed columns per the clean recipe (or SCD-2 audit columns)."""
    silver = source.silver_table or source.name
    cols = _silver_columns(source, root)
    lines = [f"CREATE TABLE IF NOT EXISTS {dataset}.{silver} ("]
    for i, c in enumerate(cols):
        comma = "," if i < len(cols) - 1 else ""
        lines.append(f"  {c:<24} {_bq_type_for(source, c):<10}{comma}")
    tail = ""
    if source.scd_type == 2:
        pk = source.primary_key
        tail = f"\nCLUSTER BY {pk}"
    return "\n".join(lines) + ")" + tail + ";"


def silver_sql_for_source(dataset: str, source: Source, root: str) -> Optional[str]:
    """Express the clean recipe as BigQuery SQL for the reviewer.

    Only emitted for non-SCD-2 sources; SCD-2 is better done with
    MERGE / snapshot logic in the DAG, so we just emit the DDL for it.
    The SELECT is built column-by-column from the *same* list the DDL uses,
    so the two can never drift apart.
    """
    if source.scd_type == 2:
        return None
    clean = source.clean or {}
    if not clean:
        return None
    silver = source.silver_table or source.name
    bronze = bronze_table(dataset, source)
    computed = {c.get("name"): c for c in (clean.get("computed") or [])}

    cols = _silver_columns(source, root)
    int_cols = clean.get("int_columns") or []
    num_cols = clean.get("numeric_columns") or []
    date_cols = clean.get("date_columns") or []
    exprs: List[str] = []
    for col in cols:
        if col in int_cols:
            exprs.append(f"CAST(b.{col} AS INT64)")
        elif col in num_cols:
            exprs.append(f"CAST(b.{col} AS FLOAT64)")
        elif col in date_cols:
            exprs.append(f"DATE(b.{col})")
        elif col == clean.get("status_column"):
            exprs.append(f"UPPER(TRIM(COALESCE(b.{col}, ''))) AS {col}")
        elif col in computed:
            rnd = computed[col].get("round", 2)
            exprs.append(f"ROUND(({computed[col]['expr']}), {rnd}) AS {col}")
        else:
            exprs.append(f"b.{col}")

    mins = clean.get("min_values") or {}
    where = " AND ".join(
        f"COALESCE(CAST(b.{col} AS FLOAT64), 0) >= {val}" for col, val in mins.items()
    )

    sql = f"INSERT INTO {dataset}.{silver}\nSELECT {exprs[0]}"
    for e in exprs[1:]:
        sql += f",\n       {e}"
    sql += f"\nFROM {bronze} AS b"
    if where:
        sql += f"\nWHERE {where}"
    sql += ";"
    return sql


def generate_dml(meta: Metadata, dataset: str, root: str) -> str:
    out: List[str] = []
    out.append("-- dataset scaffold")
    out.append(f"CREATE SCHEMA IF NOT EXISTS {dataset};")
    out.append(f"CREATE SCHEMA IF NOT EXISTS {dataset}.bronze;")
    out.append("")
    for s in meta.active_files():
        out.append(f"-- Bronze: raw mirror of {s.name}")
        out.append(bronze_ddl(dataset, s, root))
        out.append("")
        out.append(f"-- Silver: {s.silver_table}")
        out.append(ddl_for_source(dataset, s, root))
        dml = silver_sql_for_source(dataset, s, root)
        if dml:
            out.append(dml)
        out.append("")
    for g in meta.golds:
        cfg = g.config
        out.append(f"-- Gold: {g.name} (kind={g.kind})")
        rev = cfg.get("revenue_column", "extended_amount")
        statuses = ",".join(f"'{s}'" for s in (cfg.get("status_whitelist") or ["SHIPPED", "DELIVERED"]))
        if g.kind == "temporal_revenue":
            order_t = cfg.get("order_table")
            cust_t = cfg.get("customer_table")
            out.append(f"""CREATE TABLE IF NOT EXISTS {dataset}.{g.name} AS
SELECT c.country AS country,
       ROUND(SUM(o.{rev}), 2) AS revenue
FROM {dataset}.{order_t} o
JOIN {dataset}.{cust_t} c
  ON o.cust_id = c.cust_id
 AND o.order_date BETWEEN c.valid_from AND c.valid_to
WHERE o.status IN ({statuses})
GROUP BY c.country
ORDER BY revenue DESC;""")
        elif g.kind == "category_summary":
            order_t = cfg.get("order_table")
            cat_t = cfg.get("category_table")
            out.append(f"""CREATE TABLE IF NOT EXISTS {dataset}.{g.name} AS
SELECT p.category AS category,
       ROUND(SUM(o.{rev}), 2) AS revenue,
       COUNT(*) AS orders
FROM {dataset}.{order_t} o
JOIN {dataset}.{cat_t} p ON o.product_id = p.product_id
WHERE o.status IN ({statuses})
GROUP BY p.category
ORDER BY revenue DESC;""")
        out.append("")
    return "\n".join(out).rstrip() + "\n"


def main(argv: List[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--meta", default="metadata/tables.yml")
    ap.add_argument("--dataset", default="etl_demo",
                    help="BigQuery dataset name to target")
    ap.add_argument("--out", default=None, help="optional directory to write sql/schema.sql into")
    args = ap.parse_args(argv)

    root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    meta_path = args.meta if os.path.isabs(args.meta) else os.path.join(root, args.meta)
    meta = load(meta_path)
    text = generate_dml(meta, args.dataset, root)
    print(text)
    if args.out:
        out_dir = args.out if os.path.isabs(args.out) else os.path.join(root, args.out)
        os.makedirs(out_dir, exist_ok=True)
        target = os.path.join(out_dir, "schema.sql")
        with open(target, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(text)
        print(f"(wrote {os.path.relpath(target, root)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

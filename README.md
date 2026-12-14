# gcp-metadata-etl — a metadata-driven medallion ETL for GCP

A medium-difficulty learning project in Python that builds a **metadata-driven
data pipeline**: one YAML file is the single source of truth, and from it we
*generate* the Airflow DAGs, the BigQuery DDL, and the automated data-quality
gate — then run the whole medallion flow (Bronze → Silver → Gold) locally with
**zero** GCP account and **zero** cost, with an optional free-tier GCP deploy.

Everything below runs on plain Python 3.13 + PyYAML. No Airflow, no BigQuery
client, no cloud credentials are required for the local demo.

---

## Why this project (and why it's relevant to you)

This is built around the themes that show up in a senior data-engineer profile:

| Production theme | Where it lives in this repo |
|---|---|
| Metadata-driven DAG generation | `src/etl/dag_generator.py` — add a row to the YAML, a DAG appears |
| Medallion architecture (Bronze/Silver/Gold) | `src/pipeline.py` — `Warehouse` layers |
| SCD Type 1 & 2 | `scd_type: 2` in the YAML → `build_scd2` produces versioned rows |
| Automated failure detection | `run_validation` + the `checks:` block — a bad run turns the pipeline *and* CI red |
| CI/CD for data | `.github/workflows/ci.yml` — one green badge covers pipeline + schema + tests |
| Cloud-platform deployment | `deploy/cloudrun/` — the same engine lifted onto GCP's free tier |

If you're onboarding a new source in a real warehouse, you edit **one file**
(`metadata/tables.yml`), not a pile of hand-written DAGs and DDL. That's the
single most important idea here.

---

## How it works, in one picture

```
            +----------------------------+
   you edit |  metadata/tables.yml       |   single source of truth
            +----------------------------+
                     |
      +--------------+-------------------+
      |              |                   |
      v              v                   v
 dag_generator  bq_schema          pipeline engine
 (dags/*.py)   (sql/schema.sql)   (Bronze->Silver->Gold->Validate)
                                    |
                       in-memory `Warehouse`
                       (stands in for a BQ dataset)
                                    |
                       +------------+------------+
                       |            |            |
                  checks pass?  gold tables   run report
                       |
              exit 2 (red) if any check fails  <-- the failure-detection gate
```

The **local pipeline** and the **generated DAG** are two views of the same
metadata. The DAG's tasks each call `python -m src.pipeline <stage>`; state
between stages is a JSON file in `out/` that plays the role GCS/BigQuery
would play in the hosted version.

---

## Repo layout

```
gcp-metadata-etl/
├─ metadata/
│  └─ tables.yml            # THE single source of truth
├─ data/                   # checked-in demo data (the "bronze" inputs)
│  ├─ customers.csv         # SCD-2 snapshot #1 (as_of 2026-09-01)
│  ├─ customers_v2.csv      # SCD-2 snapshot #2 (as_of 2026-12-01)
│  ├─ products.csv
│  └─ orders.csv
├─ src/
│  ├─ metadata.py          # loads + validates the YAML into dataclasses
│  ├─ pipeline.py          # Bronze/Silver/Gold engine + validation + staged runs
│  └─ etl/
│     ├─ dag_generator.py  # YAML -> Airflow DAG (.py text)
│     └─ bq_schema.py      # YAML -> BigQuery DDL/DML (.sql text)
├─ dags/                   # (generated) Airflow DAGs
├─ sql/                    # (generated) BigQuery schema.sql
├─ tests/
│  └─ test_pipeline.py     # end-to-end assertions, plain-python runner
├─ .github/workflows/ci.yml
├─ Makefile
├─ requirements.txt
└─ deploy/cloudrun/        # optional free-tier GCP deploy
```

Generated artifacts (`dags/`, `sql/`) are produced by the generators; they are
committed so a reviewer can read them, and they regenerate deterministically.

---

## Quick start (local, no GCP, no cost)

```bash
pip install -r requirements.txt

# run the whole medallion pipeline + validation gate
python -m src.pipeline

# regenerate the derived artifacts
python -m src.etl.dag_generator
python -m src.etl.bq_schema --out sql

# run the tests (pytest not required)
python tests/test_pipeline.py
```

The pipeline prints a report: bronze loads, the warehouse table sizes, every
validation check with PASS/FAIL, and the two gold tables. If any check fails it
exits with status `2` — the same "release gate" behaviour a real CI uses.

Or use the Makefile: `make run`, `make dags`, `make schema`, `make test`,
`make check` (everything CI does), or `make staged` (simulate the DAG, one
process per task).

---

## The medallion layers, concretely

### Bronze — raw ingestion
`load_bronze` reads each enabled **file** source from `data/` into an in-memory
table named `bronze.<source>`. In GCP this step is a `bq load` from GCS; here
it's a CSV read. Nothing is transformed — this is a faithful mirror.

### Silver — clean + slowly-changing dimension
`build_silver` dispatches per source:

- **SCD-2 sources** (`scd_type: 2`) → `build_scd2`. For the `customers`
  source we give it two snapshots (Nov 1 and Dec 1 states). It walks the
  snapshots in time order and, for every primary key, opens a new version when
  any attribute changes, closing the old one (`valid_to = as_of − 1 day`,
  `is_active = 0`). The result:

  | cust_id | country | version | valid_from | valid_to | is_active |
  |---|---|---|---|---|---|
  | C101 | India | 1 | 2026-09-01 | 9999-12-31 | 1 |
  | C102 | India | 1 | 2026-09-01 | 9999-12-31 | 1 |
  | C103 | Ireland | 1 | 2026-09-01 | 2026-11-30 | 0 |
  | C103 | Germany | 2 | 2026-12-01 | 9999-12-31 | 1 |
  | C104 | China | 1 | 2026-09-01 | 9999-12-31 | 1 |
  | C105 | Brazil | 1 | 2026-12-01 | 9999-12-31 | 1 |

  Note C103: their country changed Ireland→Germany between snapshots, so they
  get **two** versions. C105 only appears in the later snapshot, so it starts
  at version 1 on that date. This is exactly the "one active version per key,
  unbroken chain" shape that the `scd2_integrity` check enforces.

- **cleaned sources** → `clean_source`. For `orders` and `products` it applies
  the recipe in the YAML: coerce `numeric_columns`/`int_columns`/`date_columns`,
  trim+upper the `status_column`, drop rows that violate `min_values`
  (e.g. `quantity >= 1`), and compute derived columns (`extended_amount =
  quantity * unit_price`). The computed expressions are evaluated through a
  restricted evaluator (no builtins) so the YAML can't inject code.

### Gold — reporting aggregates
`build_gold` builds the two tables named in the YAML:

- `revenue_by_country_month` (**temporal join**): for each order, find the
  customer's SCD-2 version that was **active on the order date**, sum
  `extended_amount` grouped by that version's `country`, keeping only
  `status_whitelist` statuses. Because it's temporal, an order placed while C103
  was in Ireland counts toward Ireland; one placed after the move counts toward
  Germany.
- `orders_by_category` (**category summary**): sum `extended_amount` and count
  orders by product category.

### Validation — the failure-detection gate
`run_validation` runs every `checks:` entry. Supported check types:
`row_count_positive`, `no_nulls`, `value_range`, `referential_integrity`, and
`scd2_integrity`. An unknown check type is treated as a failure (fail-closed).
Any failure → `report["ok"]` is `False` → `python -m src.pipeline` exits `2`,
and the GitHub Action goes red.

---

## The metadata file, line by line (the part you'd actually change)

`metadata/tables.yml` has four top-level blocks:

- **`sources:`** — each has a `name`, `type` (`file` or `api`), where it lives
  (`path` or `api_url`), an optional `clean:` recipe, `scd_type`,
  `primary_key`, and `silver_table`. The `exoplanets` source shows a free
  public API (NASA Exoplanet Archive, no key) included but `enabled: false` so
  the offline demo stays deterministic — flip it to `true` and it joins the
  pipeline like any other source.
- **`golds:`** — named aggregates with a `kind` (`temporal_revenue` or
  `category_summary`) and the `config` that points at which silver tables to
  read, which revenue column, and the status whitelist.
- **`checks:`** — a table-name → list-of-checks map that defines the
  data-quality gate.
- **`version:`** — schema versioning for the metadata itself.

Adding a new source is: add a `sources:` entry, add any `checks:`, then
`make dags` and `make schema`. No hand-edited DAG code, no hand-written DDL.

---

## What the generators emit

### `dags/gcp_metadata_etl.py`
A real Airflow 2 DAG (`PythonOperator` chain, `@daily`, retries) whose task
list is **derived from the metadata**: `bronze_load`, then one `silver_*` task
per source, one `gold_<name>` task per gold, and a terminal
`validate_and_report`. Each task shells out to
`python -m src.pipeline <stage>`. The generator imports no Airflow here, so it
runs anywhere; only the *output* imports Airflow.

### `sql/schema.sql`
The BigQuery scaffold you'd run once against a real project:
`CREATE SCHEMA`, Bronze tables (all-STRING mirrors), typed Silver tables
(with the clean-recipe types and `CLUSTER BY` on the SCD-2 key), the
`INSERT … SELECT` that expresses each clean recipe, and the two `CREATE TABLE
… AS` gold queries. DDL and DML are built from the *same* column list so they
can't drift.

---

## Tests

`tests/test_pipeline.py` asserts the non-obvious invariants:

- SCD-2 row counts and the exact C103 two-version chain (Ireland closed
  2026-11-30, Germany open).
- Temporal revenue by country matches a hand-computed map, and that the
  cancelled order never leaks into any total.
- Category summary numbers.
- Status normalization (lowercase + padded inputs come out clean).
- Computed-column arithmetic.
- A rejected row (quantity below the minimum) is dropped in Silver.
- **Failure detection works**: inject an orphan FK + a null key, and the
  validator must go red on the right check.

Run with `pytest tests/ -q` (if you have pytest) or, always, with
`python tests/test_pipeline.py`.

---

## Optional: lift it onto GCP's free tier

The local demo needs no cloud account. When you're ready to say "my pipeline
runs on GCP", `deploy/cloudrun/` has a Dockerfile + steps to build to
Artifact Registry and deploy to Cloud Run (both free-tier) and hit it with a
`curl`. The same report, now enforced by a hosted service. Airflow/Composer is
the heavier sibling; the generated DAG already points at
`python -m src.pipeline <stage>`, so swapping the runner is trivial.

---

## Design notes & things to try next

- **Extending the clean recipe**: add a `type` to a column and it flows
  through `_bq_type_for` / `clean_source` / the DAG automatically.
- **A new check type**: add a branch in `_run_single_check`; because unknown
  types fail closed, you won't silently lose a check.
- **Real SCD-2 on GCP**: replace `build_scd2`'s in-memory loop with a
  `MERGE`/snapshot SQL; the DDL generator already emits the `CLUSTER BY`.
- **Live API source**: enable the NASA exoplanets source and wire an HTTP
  fetch in place of the CSV read — the rest of the pipeline is unchanged.
- **Databricks / S3 variant**: the engine is storage-agnostic; point `path` at
  an S3/GCS object and swap the reader for `pandas.read_csv`/`bqstorage`.

The whole point: **change the metadata, regenerate, ship.** That's the
metadata-driven workflow, and it's the one a reviewer should be able to trace
end to end in this repo.

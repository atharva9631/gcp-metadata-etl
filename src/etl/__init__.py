"""Metadata-driven code generators: Airflow DAGs and BigQuery DDL.

Both generators read the same `metadata/tables.yml` the pipeline uses, so the
DAG graph and the warehouse schema never drift from the source of truth.
Neither generator imports Airflow or google-cloud — they emit *text* — which
means you can run and read them anywhere.
"""

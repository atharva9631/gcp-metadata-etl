"""gcp-metadata-etl: a metadata-driven ETL engine for GCP/BigQuery.

This package holds the whole pipeline as plain, dependency-free Python so the
demo runs anywhere with zero cloud account and zero cost. The GCP/BigQuery
specifics live in generated artifacts (DAGs, DDL) rather than here, so the
core stays testable offline.
"""

__version__ = "0.1.0"

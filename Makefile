# Convenience targets. Everything else works with plain `python -m ...` calls.

PYTHON ?= python

.PHONY: install run dags schema test check staged

install:
	$(PYTHON) -m pip install -r requirements.txt

run: ## run the whole medallion pipeline locally (no GCP needed)
	$(PYTHON) -m src.pipeline

dags: ## regenerate Airflow DAGs from metadata/tables.yml
	$(PYTHON) -m src.etl.dag_generator

schema: ## regenerate BigQuery DDL/DML from metadata/tables.yml
	$(PYTHON) -m src.etl.bq_schema --out sql

test: ## run the test suite (plain python, no pytest needed)
	$(PYTHON) tests/test_pipeline.py

check: ## everything CI runs: generate + pipeline + tests
	$(PYTHON) -m src.etl.dag_generator
	$(PYTHON) -m src.etl.bq_schema --out sql
	$(PYTHON) -m src.pipeline
	$(PYTHON) tests/test_pipeline.py

staged: ## simulate the Airflow DAG: run each task stage in a fresh process
	rm -rf out
	@for s in bronze_load silver_scd2_customers silver_clean_orders silver_clean_products gold_revenue_by_country_month gold_orders_by_category validate_and_report; do \
		echo "-> stage $$s"; \
		$(PYTHON) -m src.pipeline $$s || exit 1; \
	done

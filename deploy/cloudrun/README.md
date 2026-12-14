# Optional free-tier GCP deploy (Cloud Run)

Everything in this repo runs locally with **zero** GCP account. This folder
is the optional step that lifts it onto GCP's free tier so you can say "my
pipelines deploy to GCP".

## What it costs

- Cloud Run **free tier**: 2 services, ~180,000 vCPU-s / month, first 2 GB
  egress — more than enough for a demo that runs a handful of times.
- BigQuery: 1 TB of queries/month free.
- You never pay for the local demo; these steps only run when you opt in.

## Steps (about 10 minutes)

```bash
# 0. Prereqs: gcloud CLI installed + `gcloud auth login`, a GCP project
#    with billing enabled (free tier covers this project's usage).
gcloud config set project <your-project-id>

# 1. Build + push the container to Artifact Registry (free tier: 5 GB)
gcloud artifacts repositories create etl-images --repository-format=DOCKER
gcloud builds submit --region us-central1 --timeout 10m . \
  --substitutions _IMAGE=us-central1-docker.pkg.dev/$PROJECT/etl-images/gcp-metadata-etl

# 2. Deploy to Cloud Run (free-tier service)
gcloud run deploy gcp-metadata-etl \
  --image us-central1-docker.pkg.dev/$PROJECT/etl-images/gcp-metadata-etl \
  --region us-central1 \
  --allow-unauthenticated \
  --memory 512Mi

# 3. Run it (URL is printed by `gcloud run deploy`; substitute it here)
curl -s https://gcp-metadata-etl-<random-suffix>.a.run.app
```

The function runs `python -m src.pipeline full` in-process and prints the
same report you see locally. A data-quality failure exits non-zero, which
Cloud Run reports as an error — the same failure-detection contract, now
enforced by a hosted service.

> Airflow on GCP is the "heavy" sibling: you can point the generated
> `dags/gcp_metadata_etl.py` at Composer (free tier available) or Cloud
> Functions scheduled jobs. The DAG's tasks already shell out to
> `python -m src.pipeline <stage>`, so swapping the runner is a one-line
> change.

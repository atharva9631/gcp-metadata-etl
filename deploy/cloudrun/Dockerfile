# Runs the pipeline on GCP Cloud Run (free tier: 2nd service is free; each
# invocation is billed at the free-tier rate — effectively $0 for a demo).
# The local `out/` state handoff becomes a Cloud Run + GCS handoff in a
# production version; here the function is self-contained.
FROM python:3.13-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/
COPY metadata/ metadata/
COPY data/ data/

CMD ["python", "-m", "src.pipeline", "full"]

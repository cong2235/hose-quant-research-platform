FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 \
    PYTHONPATH=/app:/app/scheduler:/app/model:/app/ingestion

# libgomp1: OpenMP runtime bat buoc cho LightGBM (khong co san tren python:slim)
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*

COPY model/requirements.txt ./model/requirements.txt
COPY ingestion/requirements.txt ./ingestion/requirements.txt
RUN pip install --no-cache-dir -r model/requirements.txt -r ingestion/requirements.txt

COPY streaming ./streaming
COPY model ./model
COPY ingestion ./ingestion
COPY scheduler ./scheduler

WORKDIR /app/scheduler
ENTRYPOINT ["python", "scheduler.py"]

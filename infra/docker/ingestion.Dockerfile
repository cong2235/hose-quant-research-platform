FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 PYTHONPATH=/app:/app/ingestion

COPY ingestion/requirements.txt ./ingestion/requirements.txt
RUN pip install --no-cache-dir -r ingestion/requirements.txt

COPY streaming ./streaming
COPY ingestion ./ingestion

WORKDIR /app/ingestion
ENTRYPOINT ["python", "main.py"]
CMD ["replay"]

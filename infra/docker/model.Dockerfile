FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8 PYTHONPATH=/app:/app/model

# libgomp1: OpenMP runtime bat buoc cho LightGBM (khong co san tren python:slim)
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*

COPY model/requirements.txt ./model/requirements.txt
RUN pip install --no-cache-dir -r model/requirements.txt

COPY streaming ./streaming
COPY model ./model

WORKDIR /app/model
ENTRYPOINT ["python", "-m"]
CMD ["inference.service"]

FROM python:3.11.14-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY schemas ./schemas
COPY scripts ./scripts
ENV PYTHONUNBUFFERED=1

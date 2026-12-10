FROM python:3.11.14-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
RUN mkdir /jars \
    && curl -fsSL https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar -o /jars/iceberg-spark-runtime-3.5_2.12-1.10.1.jar \
    && curl -fsSL https://repo.maven.apache.org/maven2/org/xerial/sqlite-jdbc/3.50.3.0/sqlite-jdbc-3.50.3.0.jar -o /jars/sqlite-jdbc-3.50.3.0.jar

COPY scripts/warehouse.py scripts/pipeline.py scripts/checks.py scripts/gold.sql ./
ENTRYPOINT ["python", "-u", "/app/pipeline.py", "--root", "/lake", "--jars", "/jars"]

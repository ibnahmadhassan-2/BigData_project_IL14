FROM python:3.11-slim-bookworm AS producer
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
RUN pip install --no-cache-dir "requests>=2.32,<3" "python-dotenv>=1,<2" \
    "kafka-python>=2.2,<3" "jsonschema[format]>=4.23,<5"
COPY kafka_ingestion kafka_ingestion
COPY simulator simulator
COPY contracts contracts

FROM python:3.11-slim-bookworm AS spark
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 SPARK_LOCAL_IP=127.0.0.1 \
    PYSPARK_SUBMIT_ARGS="--driver-memory 1g --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=8 pyspark-shell"
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir "pyspark==3.5.9" "jsonschema[format]>=4.23,<5" "psycopg2-binary>=2.9,<3"
COPY deploy/vps/spark-jars.sha256 /tmp/spark-jars.sha256
RUN set -eu; spark_jars=$(python -c 'from pathlib import Path; import pyspark; print(Path(pyspark.__file__).parent / "jars")'); \
    while read -r checksum artifact; do \
        jar="$spark_jars/${artifact##*/}"; \
        if ! curl -fsSL --connect-timeout 15 "https://repo.maven.apache.org/maven2/$artifact" -o "$jar.part"; then \
            echo "Maven Central download failed for ${artifact##*/}; trying the mirror"; \
            curl -fsSL --connect-timeout 15 --retry 3 \
                "https://maven-central.storage-download.googleapis.com/maven2/$artifact" -o "$jar.part"; \
        fi; \
        printf '%s  %s\n' "$checksum" "$jar.part" | sha256sum --check; \
        mv "$jar.part" "$jar"; \
    done < /tmp/spark-jars.sha256; \
    rm /tmp/spark-jars.sha256
COPY contracts contracts
COPY spark spark
COPY grafana/refresh_serving.py grafana/serving.py grafana/
COPY ml ml
COPY deploy/vps/refresh.sh /app/refresh.sh
# The serving refresh imports ml.common, which loads PySpark MLlib.
RUN pip install --no-cache-dir "numpy>=1.26,<2"

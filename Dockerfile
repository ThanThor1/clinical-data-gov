# Ảnh dùng chung cho governance-api, dashboard, pipeline (driver Spark), Spark master / worker.
# Dùng MỘT ảnh cho cả cụm để phiên bản Spark, Delta Lake, Python giống hệt nhau trên mọi node.
# Dữ liệu (data/) KHÔNG nằm trong ảnh mà được gắn vào lúc chạy (xem docker-compose.yml).
FROM python:3.12.13-slim-bookworm

ARG CODE_VERSION=dev

# Spark cần Java 17+; procps cho các script của Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Khóa bí mật, khóa chạy và sự kiện OpenLineage dự phòng nằm trong /app/state (volume riêng, không nằm trong ảnh).
# CLINICAL_GOV_DB mặc định là SQLite trong /app/state; docker-compose đặt PostgreSQL (metadata-db) cho governance-api.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    CODE_VERSION=${CODE_VERSION} \
    CLINICAL_GOV_DB=/app/state/metadata.db \
    PATIENT_HASH_KEY_FILE=/app/state/secrets/patient_hash.key \
    AUDIT_LOG_KEY_FILE=/app/state/secrets/audit_log.key \
    GOVERNANCE_API_KEY_FILE=/app/state/secrets/api_session.key \
    OPENLINEAGE_DIR=/app/state/.lineage \
    PIPELINE_LOCK_FILE=/app/state/pipeline.lock \
    SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark \
    PATH=/usr/local/lib/python3.12/site-packages/pyspark/bin:$PATH

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Chạy bằng người dùng thường, không chạy bằng root
RUN useradd --create-home --uid 1000 app \
    && mkdir -p /app/state /app/data /app/credentials \
    && chown -R app:app /app
USER app

# Tải sẵn jar Delta Lake + hadoop-aws (client S3 để Spark đọc / ghi MinIO) + OpenLineage (lineage tự động,
# io.openlineage:openlineage-spark_2.13, xem pipeline/spark_session.py) vào ảnh (~/.ivy2.5.2), lúc chạy không cần
# mạng. LAKE_URI chỉ đặt cho lệnh này để bật nhánh S3; không cần MinIO đang chạy. OPENLINEAGE_DIR tạm cho lệnh này.
RUN SPARK_UI=0 LAKE_URI=s3://lakehouse OPENLINEAGE_ENABLED=1 OPENLINEAGE_DIR=/tmp/ol-tai-jar \
    python -c "from pipeline.spark_session import get_spark; get_spark('tai-jar').stop()" \
    && ls ~/.ivy2.5.2/jars | grep -q openlineage-spark && rm -rf /tmp/ol-tai-jar

# 8000 governance-api | 8501 dashboard | 4040 giao diện Spark của driver | 7077, 8080 Spark master | 8081 Spark worker
EXPOSE 8000 8501 4040 7077 8080 8081
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8501/_stcore/health')"

CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]

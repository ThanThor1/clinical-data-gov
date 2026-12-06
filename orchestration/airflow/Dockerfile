# Ảnh Airflow của hệ sinh thái dữ liệu: Airflow chính thức + Java 21 (Spark 4 chạy được Java 17 và 21; Debian 13 của
# ảnh Airflow không còn Java 17) + mã pipeline trong một môi trường
# Python RIÊNG (/opt/pipeline-venv) để thư viện của pipeline (pyspark, delta, pandas...) không đụng thư viện của Airflow.
# DAG gọi: cd /opt/clinical-data-gov && /opt/pipeline-venv/bin/python -m pipeline.tung_buoc <bước>
# Build từ gốc repo:  docker compose --profile airflow build airflow
FROM apache/airflow:3.4.0-python3.12

USER root
# Ảnh Airflow (bản hardened) chỉ có một tệp gộp /etc/ssl/certs/ca-certificates.crt (không có từng tệp chứng chỉ, không
# có lệnh `which`), nên ca-certificates-java không dựng được kho chứng chỉ của Java -> Spark không tải được jar qua
# HTTPS. Tự dựng kho: tách tệp gộp thành từng chứng chỉ rồi nạp bằng keytool, dạng JKS (PKCS12 do keytool tạo
# mã hóa chứng chỉ bằng mật khẩu, Java mở kho tin cậy không mật khẩu nên đọc ra rỗng).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless procps \
    && mkdir -p /tmp/ca /etc/ssl/certs/java \
    && awk '/BEGIN CERTIFICATE/{n++} n{print > ("/tmp/ca/" n ".pem")}' /etc/ssl/certs/ca-certificates.crt \
    && for f in /tmp/ca/*.pem; do \
         keytool -importcert -noprompt -storetype JKS -keystore /etc/ssl/certs/java/cacerts -storepass changeit \
                 -alias "ca-$(basename "$f" .pem)" -file "$f" >/dev/null || exit 1; \
       done \
    && rm -rf /tmp/ca \
    && ln -sf /etc/ssl/certs/java/cacerts "$(dirname "$(readlink -f "$(command -v java)")")/../lib/security/cacerts" \
    && rm -rf /var/lib/apt/lists/* \
    && python -m venv /opt/pipeline-venv \
    && chown -R airflow:root /opt/pipeline-venv

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN /opt/pipeline-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

ARG CODE_VERSION=dev
ENV CLINICAL_GOV_REPO=/opt/clinical-data-gov \
    CLINICAL_GOV_PYTHON=/opt/pipeline-venv/bin/python \
    CODE_VERSION=${CODE_VERSION}
COPY --chown=airflow:root . /opt/clinical-data-gov

# Tải sẵn jar Delta Lake + hadoop-aws + OpenLineage vào ảnh (như Dockerfile chính), lúc chạy không cần mạng
RUN cd /opt/clinical-data-gov && SPARK_UI=0 LAKE_URI=s3://lakehouse OPENLINEAGE_ENABLED=1 OPENLINEAGE_DIR=/tmp/ol-tai-jar \
    /opt/pipeline-venv/bin/python -c "from pipeline.spark_session import get_spark; get_spark('tai-jar').stop()" \
    && rm -rf /tmp/ol-tai-jar \
    && chmod -R g+rwX /home/airflow/.ivy2.5.2

# docker-compose chạy container bằng uid 1000 (nhóm 0) - cùng uid với các container pipeline - để đọc chung khóa
# giả danh bệnh nhân trong volume "state"; ảnh Airflow hỗ trợ uid tùy ý thuộc nhóm 0. HOME cố định để Spark tìm
# thấy kho jar đã tải sẵn (~/.ivy2.5.2).
ENV HOME=/home/airflow

# DAG nằm trong repo
ENV AIRFLOW__CORE__DAGS_FOLDER=/opt/clinical-data-gov/orchestration/airflow

# Điểm gắn volume "state" (khóa giả danh, khóa chạy): volume mới tạo nhận chủ sở hữu của thư mục này
USER root
RUN mkdir -p /app/state && chown 1000:0 /app/state && chmod 770 /app/state
USER airflow

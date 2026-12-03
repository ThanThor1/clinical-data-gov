"""
SparkSession dùng chung cho pipeline: Apache Spark + Delta Lake.

Cấu hình bằng biến môi trường:
    SPARK_MASTER              local[*] (mặc định: chạy trên một máy, dùng mọi core)
                              spark://spark-master:7077 (cụm Spark trong docker-compose)
    SPARK_DRIVER_MEMORY       bộ nhớ của driver, mặc định 2g
    SPARK_EXECUTOR_MEMORY     bộ nhớ mỗi executor khi chạy trên cụm, mặc định 1g
    SPARK_SHUFFLE_PARTITIONS  số phân vùng khi shuffle (groupBy / join), mặc định 8.
                              Mặc định 200 của Spark sinh quá nhiều tác vụ rỗng với dữ liệu cỡ vài triệu dòng.
    SPARK_UI                  1 (mặc định) -> giao diện theo dõi job ở http://localhost:4040 khi đang chạy
    SPARK_DRIVER_HOST         địa chỉ của driver mà executor gọi ngược lại (chỉ cần khi chạy trên cụm);
                              "auto" -> lấy địa chỉ IP của máy / container đang chạy driver.
                              Không đặt và chạy local -> 127.0.0.1 (không phụ thuộc mạng)

Lần chạy đầu tiên Spark tải jar Delta Lake từ Maven (khoảng 90 MB, lưu ở ~/.ivy2.5.2), các lần sau dùng lại.
Cần Java 17 trở lên.
"""

import os
import sys
import warnings

# Pipeline không chuyển dữ liệu qua lại giữa pandas và Spark (không dùng toPandas / pandas-on-Spark)
warnings.filterwarnings("ignore", message="PySpark does not yet fully support pandas")

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

# Kết nối MinIO qua giao thức S3 (s3a://). hadoop-aws chỉ là thư viện client, KHÔNG có cụm Hadoop / HDFS nào.
# Số hiệu phải khớp bản Hadoop đi kèm pyspark (hadoop-client-api-3.5.0.jar). Bỏ gói "bundle" của AWS SDK (686 MB)
# và chỉ lấy các module hadoop-aws cần (vài chục MB).
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.5.0"
AWS_SDK = "2.35.4"
AWS_SDK_MODULES = ["s3", "s3-transfer-manager", "sts"]


def get_spark(app_name: str = "clinical-data-gov"):
    """SparkSession đang chạy, hoặc tạo mới theo cấu hình ở đầu file."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    # Tiến trình Python của executor phải cùng phiên bản với driver; không đặt thì Spark gọi `python3` của hệ thống
    # (có thể là bản khác venv, ví dụ 3.14 so với 3.13 -> PYTHON_VERSION_MISMATCH)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.executor.memory", os.environ.get("SPARK_EXECUTOR_MEMORY", "1g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.enabled", "true" if os.environ.get("SPARK_UI", "1") == "1" else "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        # Delta: không cho tự gộp file nhỏ / tối ưu ngầm để số file, số phiên bản dễ theo dõi trong provenance
        .config("spark.databricks.delta.autoCompact.enabled", "false")
    )
    from lake import is_remote, lake_root, s3_credentials, s3_endpoint

    goi_them = []
    if is_remote(lake_root()):
        khoa, bi_mat = s3_credentials()
        goi_them = [HADOOP_AWS] + [f"software.amazon.awssdk:{m}:{AWS_SDK}" for m in AWS_SDK_MODULES]
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", s3_endpoint())
            .config("spark.hadoop.fs.s3a.access.key", khoa)
            .config("spark.hadoop.fs.s3a.secret.key", bi_mat)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")  # MinIO dùng /bucket/khóa, không dùng bucket.host
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true" if s3_endpoint().startswith("https") else "false")
            .config("spark.jars.excludes", "software.amazon.awssdk:bundle")
        )
    driver_host = os.environ.get("SPARK_DRIVER_HOST")
    if driver_host:
        if driver_host == "auto":
            import socket
            driver_host = socket.gethostbyname(socket.gethostname())
        builder = (builder.config("spark.driver.host", driver_host)
                   .config("spark.driver.bindAddress", "0.0.0.0"))
    elif os.environ.get("SPARK_MASTER", "local[*]").startswith("local"):
        # Chạy một máy: ghim vào 127.0.0.1. Không ghim thì Spark lấy IP của card mạng; đổi wifi / VPN giữa lần chạy
        # làm IP đó biến mất -> "NoRouteToHostException" khi đọc kết quả shuffle.
        builder = (builder.config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.bindAddress", "127.0.0.1"))
    spark = configure_spark_with_delta_pip(builder, extra_packages=goi_them or None).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def stop_spark() -> None:
    """Dừng SparkSession đang chạy (nếu có), ví dụ để chạy lại với số core khác khi đo hiệu năng."""
    from pyspark.sql import SparkSession

    phien = SparkSession.getActiveSession()
    if phien is not None:
        phien.stop()


def spark_available() -> bool:
    """Có chạy được Spark không (đã cài pyspark + delta-spark và có Java)."""
    import shutil
    try:
        import delta  # noqa: F401
        import pyspark  # noqa: F401
    except ImportError:
        return False
    return bool(os.environ.get("JAVA_HOME") or shutil.which("java"))

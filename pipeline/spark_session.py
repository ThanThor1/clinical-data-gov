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
    OPENLINEAGE_ENABLED       1 (mặc định) -> gắn listener OpenLineage: mỗi lệnh ghi bảng, Spark tự sinh lineage mức cột
                              từ kế hoạch thực thi, gửi tới governance-api (http, khi có GOVERNANCE_API_URL) hoặc
                              ghi thành tệp JSON rồi pipeline chuyển tiếp lên API (governance_client/openlineage.py).
                              0 -> tắt: pipeline dùng danh sách lineage viết tay (governance/lineage.py) và cảnh báo.
    OPENLINEAGE_DIR           thư mục nhận sự kiện OpenLineage (chế độ file), mặc định .lineage/ ở gốc repo

Lần chạy đầu tiên Spark tải jar Delta Lake từ Maven (khoảng 90 MB, lưu ở ~/.ivy2.5.2), các lần sau dùng lại.
Cần Java 17 trở lên.
"""

import os
import sys
import warnings
from typing import Optional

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

# OpenLineage cho Spark: listener đọc kế hoạch thực thi của mỗi lệnh ghi, sinh lineage mức cột (facet columnLineage).
# Ghim 1.55.0: bản mới nhất trên Maven Central (10/2026). Spark 4.2 được hỗ trợ từ 1.53.0 (release notes: "Add Spark 4.2
# support", "Support Spark 4.2 CatalogManager compatibility"); 1.55.0 sửa thêm column lineage cho DataFrame đã cache()
# - pipeline cache bảng trước khi lập hồ sơ rồi ghi. Artifact _2.13 vì Spark 4 chỉ build cho Scala 2.13.
OPENLINEAGE_SPARK = "io.openlineage:openlineage-spark_2.13:1.55.0"
OPENLINEAGE_LISTENER = "io.openlineage.spark.agent.OpenLineageSparkListener"
OPENLINEAGE_NAMESPACE = "clinical-data-gov"
# Lý do OpenLineage không chạy trong SparkSession tạo gần nhất (None = đang chạy); governance/openlineage_ingest.py đọc
OPENLINEAGE_LY_DO_TAT: Optional[str] = None


def openlineage_enabled() -> bool:
    """Biến môi trường OPENLINEAGE_ENABLED (mặc định 1)."""
    return os.environ.get("OPENLINEAGE_ENABLED", "1").strip().lower() not in ("0", "false", "no", "off", "")


def openlineage_dir() -> str:
    """Thư mục gốc chứa tệp sự kiện OpenLineage (chế độ file): OPENLINEAGE_DIR, mặc định .lineage/ ở gốc repo."""
    if os.environ.get("OPENLINEAGE_DIR"):
        return os.path.abspath(os.environ["OPENLINEAGE_DIR"])
    return os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".lineage")


def _cau_hinh_openlineage(builder, thu_muc_nhan: str):
    """
    Nơi listener gửi sự kiện:
      - có GOVERNANCE_API_URL: http transport, gửi thẳng tới governance-api POST /api/v1/lineage (như gửi tới Marquez),
        xác thực bằng token dịch vụ GOVERNANCE_SERVICE_TOKEN (che trong Spark UI nhờ spark.redaction.regex);
      - không có: ghi mỗi sự kiện thành một dòng JSON trong `thu_muc_nhan` (file transport); pipeline đọc rồi chuyển
        tiếp lên API (governance_client/openlineage.py).
    Tắt các facet chép kế hoạch truy vấn (spark.logicalPlan, spark_unknown, debug): chỉ cần columnLineage, và kế hoạch
    có thể chứa hằng số (danh sách mã viện, ngưỡng) không cần gửi đi.
    """
    builder = (builder.config("spark.extraListeners", OPENLINEAGE_LISTENER)
               # OpenLineage dùng reflection vào java.security để nạp lớp mở rộng; Java 17 chặn và in cảnh báo dài
               .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.security=ALL-UNNAMED"))
    url = os.environ.get("GOVERNANCE_API_URL", "").rstrip("/")
    if url:
        builder = (builder.config("spark.openlineage.transport.type", "http")
                   .config("spark.openlineage.transport.url", url)
                   .config("spark.openlineage.transport.endpoint", "/api/v1/lineage")
                   .config("spark.openlineage.transport.auth.type", "api_key")
                   .config("spark.openlineage.transport.auth.apiKey", os.environ.get("GOVERNANCE_SERVICE_TOKEN", ""))
                   .config("spark.redaction.regex", "(?i)secret|password|token|access[.]key|apikey"))
    else:
        builder = (builder.config("spark.openlineage.transport.type", "file")
                   .config("spark.openlineage.transport.location", os.path.join(thu_muc_nhan, "su_kien"))
                   .config("spark.openlineage.transport.append", "false"))
    return (builder.config("spark.openlineage.namespace", OPENLINEAGE_NAMESPACE)
            .config("spark.openlineage.columnLineage.datasetLineageEnabled", "false")
            .config("spark.openlineage.facets.spark.logicalPlan.disabled", "true")
            .config("spark.openlineage.facets.spark_unknown.disabled", "true")
            .config("spark.openlineage.facets.debug.disabled", "true"))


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
    global OPENLINEAGE_LY_DO_TAT
    spark = None
    if SparkSession.getActiveSession() is not None:
        pass                                            # phiên đang chạy: getOrCreate trả lại nó, giữ nguyên listener
    elif openlineage_enabled():
        thu_muc_nhan = _thu_muc_nhan_moi()
        try:
            spark = configure_spark_with_delta_pip(_cau_hinh_openlineage(builder, thu_muc_nhan),
                                                   extra_packages=goi_them + [OPENLINEAGE_SPARK]).getOrCreate()
            OPENLINEAGE_LY_DO_TAT = None
        except Exception as loi:                        # thường gặp: không có mạng, chưa tải jar OpenLineage về
            OPENLINEAGE_LY_DO_TAT = f"không khởi động được Spark kèm OpenLineage ({type(loi).__name__}: {loi})"
            print(f"CẢNH BÁO: {OPENLINEAGE_LY_DO_TAT[:300]}. Chạy tiếp KHÔNG có OpenLineage: lineage giữa các tầng "
                  "dùng danh sách viết tay (governance/lineage.py), có thể lệch với code biến đổi.", file=sys.stderr)
            builder = builder.config("spark.extraListeners", "")
    else:
        OPENLINEAGE_LY_DO_TAT = "OPENLINEAGE_ENABLED=0"
    if spark is None:
        spark = configure_spark_with_delta_pip(builder, extra_packages=goi_them or None).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    _tat_log_openlineage(spark)
    return spark


def _thu_muc_nhan_moi() -> str:
    """
    Thư mục nhận sự kiện của phiên Spark sắp tạo: .lineage/_nhan/<thời điểm>_<pid>/ (nơi ghi sự kiện cố định lúc tạo
    phiên, nên mỗi phiên một thư mục). Dọn thư mục của các phiên mà tiến trình đã kết thúc: sự kiện cần giữ đã được
    đã được chuyển lên governance-api.
    """
    import shutil
    import time

    goc = os.path.join(openlineage_dir(), "_nhan")
    os.makedirs(goc, exist_ok=True)
    for ten in os.listdir(goc):
        pid = ten.rsplit("_", 1)[-1]
        if pid.isdigit() and int(pid) != os.getpid():
            try:
                os.kill(int(pid), 0)
            except ProcessLookupError:
                shutil.rmtree(os.path.join(goc, ten), ignore_errors=True)
            except OSError:
                pass
    thu_muc = os.path.join(goc, f"{time.strftime('%Y%m%d_%H%M%S')}_{os.getpid()}")
    os.makedirs(thu_muc, exist_ok=True)
    return thu_muc


def _tat_log_openlineage(spark) -> None:
    """
    OpenLineage ghi log mức ERROR cho các lệnh nội bộ của Delta không có kế hoạch truy vấn ("Query execution is null")
    - không phải lỗi của pipeline. Tắt log của gói io.openlineage: sự kiện thiếu đã được openlineage_ingest phát hiện
    (hết giờ chờ -> cảnh báo LINEAGE_FALLBACK), không cần dựa vào log.
    """
    try:
        jvm = spark.sparkContext._jvm
        jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
            "io.openlineage", jvm.org.apache.logging.log4j.Level.OFF)
    except Exception:
        pass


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

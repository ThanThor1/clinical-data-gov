"""
DAG Airflow chạy pipeline quản trị dữ liệu lâm sàng định kỳ (thay cho cron / pipeline/lich_chay.py khi đã có Airflow).

    kiem_tra_co_viec  ->  chay_pipeline  ->  tom_tat_vi_pham

  kiem_tra_co_viec : python -m pipeline.run_pipeline --chi-kiem-tra. Mã thoát 99 = không có file raw mới, code / cấu
                     hình không đổi -> task "skipped", hai task sau cũng bỏ qua (không tốn tài nguyên Spark).
  chay_pipeline    : raw -> standardized -> AI-ready trong một lần chạy (gate1 / gate2 / drift / gate3, provenance,
                     audit). Mã thoát 1 (bảng bị chặn hoàn toàn) hoặc 2 (lỗi) -> task failed -> Airflow báo / thử lại.
  tom_tat_vi_pham  : in thống kê vi phạm vào log của task (python -m governance.violation_engine).

Cài đặt: chép (hoặc symlink) file này vào thư mục dags/ của Airflow, rồi đặt biến môi trường cho worker:
    CLINICAL_GOV_REPO   : thư mục repo (mặc định /opt/clinical-data-gov)
    CLINICAL_GOV_PYTHON : python có cài requirements.txt của repo (mặc định <repo>/.venv/bin/python)
    + các biến của pipeline nếu cần: LAKE_URI, S3_ENDPOINT, CLINICAL_GOV_DB, SPARK_MASTER, ... (README mục 6.1)
Lịch mặc định: 30 phút một lần (CLINICAL_GOV_SCHEDULE, cú pháp cron), không chạy bù (catchup=False), tối đa một
lần chạy cùng lúc (pipeline còn có khóa flock riêng).
"""

import os
from datetime import datetime, timedelta

try:                                                    # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk import DAG
except ImportError:                                     # Airflow 2.x
    from airflow import DAG
    from airflow.operators.bash import BashOperator

REPO = os.environ.get("CLINICAL_GOV_REPO", "/opt/clinical-data-gov")
PYTHON = os.environ.get("CLINICAL_GOV_PYTHON", os.path.join(REPO, ".venv", "bin", "python"))
LENH = f"cd {REPO} && {PYTHON} -m "

with DAG(
    dag_id="clinical_data_gov_pipeline",
    description="Quản trị dữ liệu ICU đa bệnh viện: raw -> standardized -> AI-ready khi có dữ liệu mới",
    schedule=os.environ.get("CLINICAL_GOV_SCHEDULE", "*/30 * * * *"),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "nhom-ky-thuat-du-lieu", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["clinical-data-gov", "governance"],
) as dag:
    kiem_tra = BashOperator(
        task_id="kiem_tra_co_viec",
        bash_command=LENH + "pipeline.run_pipeline --chi-kiem-tra",
        skip_on_exit_code=99,
        retries=0,
    )
    chay = BashOperator(
        task_id="chay_pipeline",
        bash_command=LENH + 'pipeline.run_pipeline --ghi-chu "Airflow {{ run_id }}"',
        execution_timeout=timedelta(hours=1),
        skip_on_exit_code=None,             # mã 1 / 2 = bị chặn / lỗi -> failed (không bỏ qua)
    )
    tom_tat = BashOperator(
        task_id="tom_tat_vi_pham",
        bash_command=LENH + "governance.violation_engine",
        retries=0,
        skip_on_exit_code=None,
    )
    kiem_tra >> chay >> tom_tat

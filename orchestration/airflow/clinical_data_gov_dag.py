"""
DAG Airflow vận hành pipeline định kỳ, MỖI BƯỚC MỘT TASK, chung một lần chạy (run_id) trên governance-api:

    kiem_tra_co_viec ─► bat_dau_lan_chay ─► chuyen_doi_nguon ─► raw_sang_standardized ─► standardized_sang_ai_ready
                                                                                                     │
                                          tom_tat_vi_pham ◄── ket_thuc_lan_chay ◄── hoan_tat ◄────────┘
                                                               (chạy cả khi bước trước lỗi)

  kiem_tra_co_viec           cảm biến: run_pipeline --chi-kiem-tra. Mã 99 = không có đợt raw mới / bị sửa, không
                             có tệp gốc chờ chuyển đổi, code / cấu hình không đổi -> "skipped", cả DAG bỏ qua (không khởi động Spark).
  bat_dau_lan_chay           mở lần chạy trên governance-api (ghi lý do chạy), run_id -> XCom.
  chuyen_doi_nguon           tệp gốc của nguồn khác định dạng trong vùng landing -> raw theo lược đồ chuẩn (không cần
                             Spark). Đợt hỏng được đánh dấu FAILED, không làm DAG đỏ.
  raw_sang_standardized      Spark: gate1 + gate2 trên từng lô; lô lỗi bị chặn, lô còn lại được chuẩn hóa.
  standardized_sang_ai_ready Spark: kiểm tra nguồn gốc đầu vào, gate3, ghi bảng AI-ready.
  hoan_tat                   tra bảng AI-ready bị ảnh hưởng cho vi phạm của lần chạy, đối chiếu catalog với kho.
  ket_thuc_lan_chay          đóng lần chạy (SUCCESS / PARTIAL / BLOCKED tính từ đầu ra và vi phạm). Lô / bảng bị chặn
                             là việc của governance, không làm DAG đỏ; chỉ FAILED (lỗi vận hành) mới đỏ.
  tom_tat_vi_pham            thống kê vi phạm (qua governance-api) vào log của task.

Mọi task là lệnh python của repo (pipeline/tung_buoc.py) chạy bằng môi trường Python riêng của pipeline
(CLINICAL_GOV_PYTHON), nói chuyện với nền tảng qua governance-api (GOVERNANCE_API_URL + GOVERNANCE_SERVICE_TOKEN),
đọc / ghi kho MinIO (LAKE_URI, S3_*). Một bước lỗi (kể cả quá giờ) -> lần chạy đóng FAILED ngay.

Biến môi trường của worker:
    CLINICAL_GOV_REPO     thư mục repo (mặc định /opt/clinical-data-gov)
    CLINICAL_GOV_PYTHON   python có cài requirements.txt (mặc định <repo>/.venv/bin/python)
    CLINICAL_GOV_SCHEDULE lịch (cron), mặc định 10 phút một lần
Trong docker-compose: dịch vụ airflow (profile "airflow"), giao diện http://localhost:8088.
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
RUN_ID = "{{ ti.xcom_pull(task_ids='bat_dau_lan_chay') }}"
MA_BO_QUA = 99


def buoc(task_id: str, ten: str, gio: float = 1, **kw) -> BashOperator:
    """Task chạy một bước của lần chạy (pipeline/tung_buoc.py)."""
    return BashOperator(task_id=task_id, bash_command=LENH + f'pipeline.tung_buoc {ten} --run-id "{RUN_ID}"',
                        execution_timeout=timedelta(hours=gio), retries=0, **kw)


with DAG(
    dag_id="clinical_data_gov_pipeline",
    description="Quản trị dữ liệu ICU đa bệnh viện: raw -> standardized -> AI-ready khi bệnh viện gửi đợt mới",
    schedule=os.environ.get("CLINICAL_GOV_SCHEDULE", "*/10 * * * *"),
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "nhom-ky-thuat-du-lieu", "retries": 0},
    tags=["clinical-data-gov", "governance"],
) as dag:
    kiem_tra = BashOperator(
        task_id="kiem_tra_co_viec",
        bash_command=LENH + "pipeline.run_pipeline --chi-kiem-tra",
        skip_on_exit_code=MA_BO_QUA,
        execution_timeout=timedelta(minutes=15),
    )
    bat_dau = BashOperator(
        task_id="bat_dau_lan_chay",
        # Lý do chạy (dòng cuối của cảm biến) đi qua biến môi trường: khỏi lo dấu nháy trong lệnh shell
        bash_command=LENH + 'pipeline.tung_buoc bat-dau --ghi-chu "$GHI_CHU"',
        env={"GHI_CHU": "Airflow {{ run_id }}: {{ ti.xcom_pull(task_ids='kiem_tra_co_viec') }}"},
        append_env=True,
        skip_on_exit_code=MA_BO_QUA,          # lần chạy khác đang dở
    )
    chuyen_doi = buoc("chuyen_doi_nguon", "chuyen-doi", gio=0.5)
    standardize = buoc("raw_sang_standardized", "standardize")
    ai_ready = buoc("standardized_sang_ai_ready", "ai-ready")
    hoan_tat = buoc("hoan_tat", "hoan-tat", gio=0.5)
    ket_thuc = buoc("ket_thuc_lan_chay", "ket-thuc", gio=0.25, trigger_rule="all_done",
                    skip_on_exit_code=MA_BO_QUA)
    tom_tat = BashOperator(task_id="tom_tat_vi_pham", bash_command=LENH + "pipeline.tung_buoc tom-tat",
                           execution_timeout=timedelta(minutes=10))

    kiem_tra >> bat_dau >> chuyen_doi >> standardize >> ai_ready >> hoan_tat >> ket_thuc >> tom_tat

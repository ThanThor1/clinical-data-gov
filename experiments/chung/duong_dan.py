"""Đường dẫn và hằng số chung của harness. KHÔNG import pipeline / governance ở đây (biến môi trường phải đặt trước)."""

import os

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
THU_MUC = os.path.join(ROOT, "experiments")
KET_QUA = os.path.join(THU_MUC, "ket_qua")
THU_NHANH = os.path.join(KET_QUA, "_thu_nhanh")
LAM_VIEC = os.path.join(THU_MUC, "_lam_viec")       # DB SQLite, khóa, sự kiện OpenLineage, staging nhân bản (không commit)
STAGING = os.path.join(ROOT, "data", "02_staging")
LANDING = os.path.join(ROOT, "data", "01_landing")

CAC_TN = ("D", "E1", "E2", "E3", "E4", "E5", "E6")
TAG = "thuc-nghiem-v1"

S3_ENDPOINT = os.environ.get("TN_S3_ENDPOINT", "http://localhost:9100")
S3_ACCESS_KEY = os.environ.get("TN_S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.environ.get("TN_S3_SECRET_KEY", "minioadmin")
BUCKET = os.environ.get("TN_BUCKET", "cdg-thuc-nghiem")
PG_URL = os.environ.get("TN_PG_URL", "postgresql://gov:gov@localhost:55432/postgres")

DIA_TRONG_TOI_THIEU_GB = 20


def thu_muc_ket_qua(tn: str, thu_nhanh: bool = False) -> str:
    return os.path.join(THU_NHANH if thu_nhanh else KET_QUA, tn)


def dia_trong_gb(duong_dan: str = ROOT) -> float:
    import shutil

    return shutil.disk_usage(duong_dan).free / 1024 ** 3

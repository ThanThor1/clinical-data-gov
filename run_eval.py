"""
Đánh giá hệ thống governance trên dữ liệu thật eICU demo (186 bệnh viện, khoảng 2 triệu dòng) - số liệu
cho phần thực nghiệm của báo cáo. Pipeline chạy bằng Spark (SPARK_MASTER, mặc định local[*]).

Chạy trong một thư mục tạm (bản sao tầng raw + metadata.db riêng + khóa tạm), KHÔNG đụng
data/raw, data/standardized, data/ai_ready hay metadata.db thật. Đây là bộ đo phía NỀN TẢNG: pipeline vẫn đi qua
governance-api, nhưng API chạy trong tiến trình trên DB tạm (để can thiệp sổ audit trên bản sao DB, bật / tắt bộ
phát hiện lệch) - vì vậy không chạy khi đặt GOVERNANCE_API_URL:

    python run_eval.py                    # đầy đủ (khoảng 10-15 phút)
    python run_eval.py --nhanh            # bỏ phép đo theo số core / số viện (khoảng 4 phút)
    python run_eval.py --out ket_qua_eval  # ghi thêm các bảng ra file CSV + tong_hop.json
    python run_eval.py --api-rieng postgresql://gov:gov@localhost:5432/postgres --out ket_qua_eval
        # governance-api chạy THÀNH TIẾN TRÌNH RIÊNG (python -m governance_api) trên một database PostgreSQL mới tạo
        # cho lần đánh giá (xóa khi xong); pipeline gọi API qua HTTP, OpenLineage gửi sự kiện qua http transport tới
        # POST /api/v1/lineage. E5 can thiệp sổ audit trên bản sao bảng audit_log trong PostgreSQL. Mỗi môi trường mới
        # (E3) có database + tiến trình API riêng.

Các phép đo:
  E1. Dữ liệu thật: bao nhiêu lô qua cổng / bị chặn, vì lỗi gì; số giá trị được làm sạch; thời gian.
  E2. 6 loại lỗi của inject_errors, mỗi loại chạy 2 cách (glucose_mmol: giá trị vẫn hợp lệ từng dòng nên lô qua
      gate1 / gate2; chỉ gate3 bắt được, bằng cách chặn bảng AI-ready thay vì chặn lô):
        - CÓ governance  : phát hiện đúng loại lỗi? đúng lô? chặn lô? chỉ ra bảng AI-ready bị ảnh hưởng?
        - KHÔNG governance: cùng các bước biến đổi nhưng đọc một lần mọi file CSV bằng Spark (khớp cột theo
          vị trí), không cổng, không làm sạch -> lỗi lọt vào AI-ready hay pipeline sập?
      Mỗi cách được so với CHÍNH NÓ khi dữ liệu sạch: "dòng nhiễm bẩn" = dòng AI-ready có giá trị khác
      lần chạy sạch (không tính ô trống), "dòng mất giá trị" = ô có giá trị lúc sạch nhưng trống khi có lỗi.
  E3. Hiệu năng, MỖI phép đo chạy LAN_DO (3) lần, báo cả 3 số và trung vị:
      (a) lập hồ sơ mọi lô bằng pandas (từng file) so với Spark (mỗi loại một job, không dùng hồ sơ đã lưu);
      (b) chạy đầy đủ lần đầu: mỗi lần một môi trường MỚI (raw mới, metadata DB mới, chưa có bảng nào);
      (c) chạy lại khi không có gì đổi; (d) chạy lại khi chỉ 1 bệnh viện có lô mới (chỉ dựng lại phân vùng của
      viện đó bằng Delta replaceWhere); (e) chạy đầy đủ lần đầu với local[1] / [2] / [4] / [8];
      (f) chạy đầy đủ lần đầu có / không có OpenLineage. (--theo-so-vien: thêm phép đo theo số bệnh viện.)
  E4. Phân quyền: 5 vai trò x 6 thao tác (đọc / ghi ở tầng raw, standardized, ai_ready) = 30 tình huống so với kỳ
      vọng viết tay; tài khoản benh_vien_<A> gửi dữ liệu của viện B (phải bị từ chối, có dòng audit DENIED);
      ẩn cột nhạy cảm.
  E5. Sổ audit: 4 kiểu can thiệp trên bản sao DB (sửa, xóa giữa, chèn dòng giả, xóa dòng cuối); với --api-rieng
      bản sao là một schema PostgreSQL.
  E6. Provenance: checksum mọi lô nguồn; truy một dòng AI-ready về lô gốc; bảng standardized bị ghi ngoài
      pipeline; kiểm tra lại phiên bản cũ bằng Delta time travel; file raw bị sửa sau khi nạp.
  E7. Lỗi do PIPELINE đổi code (inject_errors.LOI_PIPELINE: dữ liệu đúng hợp đồng nhưng sai nghĩa - cân nặng sang
      pound, đảo trạng thái ra viện của ai_ready_encounters), chạy có / không có bộ phát hiện lệch đầu
      ra: phát hiện? loại vi phạm, mức độ? hợp đồng có bắt được không? bao nhiêu dòng AI-ready bị ảnh hưởng? sửa code
      thì tầng AI-ready có trở về như lúc sạch không?
  E8. Lineage tự cập nhật (OpenLineage, governance/openlineage_ingest.py): (a) độ phủ - cạnh thu tự động từ Spark so
      với danh sách viết tay cũ (thiếu / thừa cạnh nào); (b) đổi một công thức (inject_errors.DOI_CONG_THUC, bật bằng
      PIPELINE_LOI_GIA_LAP): bản đồ lineage có đổi theo không, có vi phạm LINEAGE_CHANGED không, bộ phát hiện lệch đầu
      ra có bắt được không; sửa code thì bản đồ có trở về như cũ không.
E1 có thêm số viện theo hệ thống nguồn (sources/*.yaml) và cảnh báo nguồn định nghĩa cột khác hợp đồng.
"""

import argparse
import contextlib
import io
import json
import os
import secrets
import shutil
import socket
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

# Khóa tạm cho riêng lần đánh giá (không đọc / tạo file .secrets/ của repo)
os.environ.setdefault("PATIENT_HASH_SECRET", secrets.token_hex(16))
os.environ.setdefault("AUDIT_LOG_SECRET", secrets.token_hex(16))
os.environ.setdefault("GOVERNANCE_API_SECRET", secrets.token_hex(16))      # ký token người dùng (E4: tài khoản viện)

import lake  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from catalog_access import (AccessDenied, evaluate_access, init_database, read_table,  # noqa: E402
                            verify_audit_chain)
from catalog_access.audit import compute_row_hash  # noqa: E402
from catalog_access.init_db import backup_database, get_db_connection  # noqa: E402
from governance import openlineage_ingest, pipeline_drift, provenance  # noqa: E402
from governance.contracts import find_contract  # noqa: E402
from governance.profiling import profile_pandas  # noqa: E402
from governance.readiness import get_readiness_reports  # noqa: E402
from governance.sources import load_sources, source_of_hospital  # noqa: E402
from governance.lineage import get_lineage_edges  # noqa: E402
from governance.violation_engine import get_violations  # noqa: E402
from pipeline import build_ai_ready, inject_errors, run_pipeline, source_adapters, split_hospitals, standardize  # noqa: E402
from pipeline.ingest_raw import FILE_THEO_LOAI, register_raw_tables  # noqa: E402
from pipeline.spark_session import get_spark, stop_spark  # noqa: E402
from pipeline.split_snapshots import STAGING_DIR, danh_sach_vien, split_into_timestamps  # noqa: E402

ENC, VIT, LAB = "ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs"
BANG_AI = (ENC, VIT, LAB)
AI = ENC              # bảng AI-ready dùng cho E4 (phân quyền) và E6 (truy một dòng về lô gốc)
BANG_STD = ("standardized_patients", "standardized_labs", "standardized_vitals")
LAN_DO = 3            # E3: số lần đo mỗi phép đo (báo trung vị)
# E2 so từng bảng gold với chính nó lúc sạch, ghép theo khóa (bảng sự kiện có thể trùng khóa: gộp trung bình)
KHOA_BANG = {ENC: ["patient_hash"], VIT: ["patient_hash", "observation_offset"],
             LAB: ["patient_hash", "lab_offset", "lab_name"]}
KHOA_GOLD = {"encounters": ENC, "vitals": VIT, "labs": LAB}
# Loại bảng raw bị lỗi -> bảng AI-ready phải được chỉ ra là bị ảnh hưởng
BANG_AI_THEO_LOAI = {"patient": ENC, "vital": VIT, "lab": LAB}

# Loại lỗi -> (loại bảng bị lỗi, loại vi phạm phải phát hiện)
KY_VONG_LOI = {
    "doi_ten": ("patient", "SCHEMA_COLUMN_RENAMED"),
    "doi_kieu": ("patient", "SCHEMA_TYPE_CHANGED"),
    "xoa_cot": ("patient", "SCHEMA_COLUMN_REMOVED"),
    "nhip_tim_500": ("vital", "PLAUSIBILITY"),
    "thieu_can_nang": ("patient", "COMPLETENESS"),
    "glucose_mmol": ("lab", "DISTRIBUTION_INCONSISTENCY"),       # gate3, ghi vào standardized_labs
}
LOI_GATE3 = {"DISTRIBUTION_INCONSISTENCY"}
LOI_GATE3_TAT_CA = {"DISTRIBUTION_INCONSISTENCY", "LABEL_INTEGRITY", "DUPLICATE_RECORD"}   # các lỗi BREAKING của gate3

# Kỳ vọng phân quyền viết TAY (không đọc từ policies.yaml) -> kiểm tra cấu hình có đúng thiết kế không
KY_VONG_QUYEN = {
    # vai trò: {tầng: (được đọc, được ghi)}
    "data_engineer": {"raw": (True, True), "standardized": (True, True), "ai_ready": (True, True)},
    "analyst": {"raw": (False, False), "standardized": (True, False), "ai_ready": (True, False)},
    "researcher": {"raw": (False, False), "standardized": (False, False), "ai_ready": (True, False)},
    "guest": {"raw": (False, False), "standardized": (False, False), "ai_ready": (False, False)},
    # chỉ GHI tầng raw của CHÍNH viện mình (bảng raw dùng để thử là bảng của đúng viện của tài khoản)
    "hospital_submitter": {"raw": (False, True), "standardized": (False, False), "ai_ready": (False, False)},
}
# Tài khoản đại diện cho từng vai trò (quyền được tra theo tài khoản, không theo tên vai trò);
# hospital_submitter: benh_vien_<mã viện của bảng raw đem thử>
TAI_KHOAN_THEO_VAI_TRO = {"data_engineer": "engineer_alice", "analyst": "analyst_dave",
                          "researcher": "researcher_bob", "guest": "guest_charlie",
                          "hospital_submitter": "benh_vien_{vien}"}


def tieu_de(chu):
    print("\n" + "=" * 78 + f"\n{chu}\n" + "=" * 78, flush=True)


@contextlib.contextmanager
def im_lang():
    """Ẩn bớt chữ in ra của pipeline khi đo (kết quả đã có trong DB)."""
    with contextlib.redirect_stdout(io.StringIO()):
        yield


def _dem_dong(duong_dan):
    with lake.open(duong_dan, "rb") as f:
        return max(sum(1 for _ in f) - 1, 0)


def _chuyen(nguon, dich):
    """Chuyển cả một thư mục / tiền tố (local hoặc MinIO) sang chỗ khác."""
    if not lake.is_remote(nguon):
        shutil.move(nguon, dich)
        return
    for tuong_doi in lake.walk_files(nguon):
        lake.copy(lake.join(nguon, tuong_doi), lake.join(dich, tuong_doi))
    lake.rmtree(nguon)


def xep_hang_staging():
    """Mã các viện trong data/02_staging, đông bệnh nhân trước."""
    so_bn = {v: _dem_dong(os.path.join(STAGING_DIR, f"hospital_{v}", "patient.csv")) for v in danh_sach_vien(STAGING_DIR)}
    return sorted(so_bn, key=lambda v: (-so_bn[v], int(v) if v.isdigit() else 0, v))


class ApiRieng:
    """
    governance-api chạy thành TIẾN TRÌNH RIÊNG (python -m governance_api) trên một database PostgreSQL mới tạo từ
    `pg_goc` (postgresql://user:mk@host:cổng/postgres). Pipeline trong tiến trình này gọi API qua HTTP; SparkSession
    tạo sau kich_hoat() gửi sự kiện OpenLineage qua http transport tới chính API này.
    """

    def __init__(self, pg_goc, tep_nhat_ky):
        import psycopg

        self.pg_goc = pg_goc
        self.ten_db = f"cdg_danh_gia_{time.strftime('%H%M%S')}_{secrets.token_hex(3)}"
        with psycopg.connect(pg_goc, autocommit=True) as kn:
            kn.execute(f"CREATE DATABASE {self.ten_db}")
        goc, _, truy_van = pg_goc.partition("?")
        self.url_db = goc.rsplit("/", 1)[0] + "/" + self.ten_db + (f"?{truy_van}" if truy_van else "")
        self.token = secrets.token_hex(16)
        with socket.socket() as so:
            so.bind(("127.0.0.1", 0))
            self.cong = so.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.cong}"
        self.tep_nhat_ky = tep_nhat_ky
        self.tien_trinh = None
        self.khoi_dong()

    def khoi_dong(self, **them_env):
        """Chạy (lại) tiến trình API; them_env: biến môi trường riêng (vd. PIPELINE_DRIFT_CHECK=0)."""
        import httpx

        self.dung()
        env = {k: v for k, v in os.environ.items() if k not in ("GOVERNANCE_API_URL", "PIPELINE_DRIFT_CHECK")}
        env.update(CLINICAL_GOV_DB=self.url_db, GOVERNANCE_SERVICE_TOKEN=self.token, **them_env)
        self.tien_trinh = subprocess.Popen(
            [sys.executable, "-m", "governance_api", "--host", "127.0.0.1", "--port", str(self.cong)],
            cwd=ROOT, env=env, stdout=open(self.tep_nhat_ky, "a"), stderr=subprocess.STDOUT)
        for _ in range(600):
            if self.tien_trinh.poll() is not None:
                raise RuntimeError(f"governance-api dừng khi khởi động, xem {self.tep_nhat_ky}")
            try:
                if httpx.get(f"{self.url}/api/v1/health", timeout=1).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            time.sleep(0.1)
        raise RuntimeError("governance-api không lên sau 60 giây")

    def kich_hoat(self):
        os.environ["GOVERNANCE_API_URL"] = self.url
        os.environ["GOVERNANCE_SERVICE_TOKEN"] = self.token

    def dung(self):
        if self.tien_trinh is not None and self.tien_trinh.poll() is None:
            self.tien_trinh.terminate()
            try:
                self.tien_trinh.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.tien_trinh.kill()
        self.tien_trinh = None

    def xoa(self):
        import psycopg

        self.dung()
        with psycopg.connect(self.pg_goc, autocommit=True) as kn:
            kn.execute(f"DROP DATABASE IF EXISTS {self.ten_db} WITH (FORCE)")


class MoiTruong:
    """Thư mục tạm chứa tầng raw / standardized / ai_ready và metadata DB riêng (với --api-rieng: database
    PostgreSQL riêng + tiến trình governance-api riêng)."""

    def __init__(self, thu_muc, cac_vien=None, pg_goc=None):
        self.thu_muc = thu_muc
        # Các tầng dữ liệu nằm trên kho (MinIO mặc định: tiền tố riêng danh_gia/<mã> trong bucket; LAKE_URI=local:
        # thư mục tạm); metadata DB, log vẫn ở thư mục tạm local
        if lake.lake_uri():
            import uuid

            self.kho = lake.join(lake.lake_root(), "danh_gia", uuid.uuid4().hex[:12])
            lake.ensure_bucket(self.kho)
        else:
            self.kho = thu_muc
        self.raw = lake.join(self.kho, "raw")
        self.std = lake.join(self.kho, "standardized")
        self.ai = lake.join(self.kho, "ai_ready")
        self.backup = lake.join(self.kho, "backup")
        self.api = None
        if pg_goc:
            self.api = ApiRieng(pg_goc, os.path.join(thu_muc, "governance_api.log"))
            self.db = self.api.url_db
            self.api.kich_hoat()
        else:
            self.db = os.path.join(thu_muc, "metadata.db")
            init_database(self.db, seed_sample_data=False)
        staging = STAGING_DIR
        if cac_vien is not None:
            # Chỉ một số viện (đo theo lượng dữ liệu): chép phần staging của các viện đó
            staging = os.path.join(thu_muc, "staging")
            for vien in cac_vien:
                shutil.copytree(os.path.join(STAGING_DIR, f"hospital_{vien}"), os.path.join(staging, f"hospital_{vien}"))
        with im_lang():
            split_into_timestamps(staging, self.raw)
            register_raw_tables(self.db, self.raw)

    def kich_hoat(self):
        """Lời gọi governance-api từ đây trở đi đi tới API của môi trường này."""
        if self.api is not None:
            self.api.kich_hoat()

    def don_dep(self):
        if self.api is not None:
            self.api.xoa()
        if lake.is_remote(self.kho):
            lake.rmtree(self.kho)

    def chay(self, spark, ghi_chu):
        """
        Một lần chạy pipeline có governance. Trả về (kq standardize, gold, run_id, giây); gold = {"encounters": DataFrame
        pandas, "vitals": số dòng, "labs": số dòng}, bảng bị chặn / thiếu đầu vào -> None.
        """
        bat_dau = time.perf_counter()
        with im_lang():
            kq = run_pipeline.chay_mot_lan(spark, self.db, self.raw, self.std, self.ai, ghi_chu)
        return kq["standardize"], kq["ai_gold"], kq["run_id"], time.perf_counter() - bat_dau

    def xoa_ho_so_da_luu(self):
        """Bỏ hồ sơ đã lưu để lần chạy sau phải tính lại hồ sơ mọi lô."""
        conn = get_db_connection(self.db)
        conn.execute("DELETE FROM batch_profiles")
        conn.commit()
        conn.close()


def ai_ready_khong_governance(spark, raw_dir):
    """
    Cùng các phép biến đổi nhưng không có governance: đọc một lần MỌI file CSV của từng loại bằng Spark
    (tiêu đề của một file, khớp cột theo vị trí), không cổng kiểm tra, không làm sạch giá trị.
    Chỉ đọc các viện eICU (cùng schema): đọc lẫn cả nguồn khác schema (Challenge 2012) thì mọi dòng lệch cột ngay
    cả khi dữ liệu sạch, không còn so được ảnh hưởng của từng lỗi giả lập.
    Trả về {tên bảng gold: DataFrame pandas}.
    """
    from pyspark.sql import functions as F

    cac_vien = [v for v in danh_sach_vien(raw_dir) if source_of_hospital(v)["hospitals"] == "default"]

    def _doc(loai):
        cac_mau = [lake.spark_uri(lake.join(raw_dir, f"hospital_{v}", "*", FILE_THEO_LOAI[loai])) for v in cac_vien]
        return spark.read.option("header", True).csv(cac_mau).withColumn("_file", F.col("_metadata.file_path"))

    khong_gioi_han = {"min": None, "max": None}
    raw_khong_lam_sach = {"columns": {"admissionweight": khong_gioi_han, "heartrate": khong_gioi_han}}
    std_khong_lam_sach = {"columns": {c: khong_gioi_han for c in ("height_cm", "gcs", "systemicmean", "sao2",
                                                                   "respiration", "temperature")}}
    benh_nhan = standardize.chuan_hoa_benh_nhan(_doc("patient"), raw_khong_lam_sach, std_khong_lam_sach)
    benh_nhan = benh_nhan.join(standardize.gcs_theo_benh_nhan(_doc("apache"), std_khong_lam_sach), "patient_id", "left")
    sinh_hieu = standardize.chuan_hoa_sinh_hieu(_doc("vital"), raw_khong_lam_sach, std_khong_lam_sach)
    xet_nghiem = standardize.chuan_hoa_xet_nghiem(_doc("lab"))
    return {ENC: build_ai_ready.build_encounters(benh_nhan).toPandas(),
            VIT: build_ai_ready.build_vitals(sinh_hieu, benh_nhan).toPandas(),
            LAB: build_ai_ready.build_labs(xet_nghiem, benh_nhan).toPandas()}


def anh_ai_ready(mt, gold):
    """Ba bảng gold trên đĩa sau một lần chạy; bảng bị chặn ở lần chạy này (gold[...] None) -> None."""
    return {b: (_ai_tren_dia(mt, b) if gold.get(k) is not None else None) for k, b in KHOA_GOLD.items()}


def _gom_theo_khoa(df, khoa):
    """(giá trị, số ô có giá trị) theo khóa; khóa trùng (bảng sự kiện) -> trung bình các cột số."""
    cot = [c for c in df.columns if c not in khoa]
    if not df.duplicated(khoa).any():
        bang = df.set_index(khoa)[cot]
        return bang, bang.notna().astype(int)
    nhom = df.groupby(khoa, dropna=False)[cot]
    return nhom.mean(), nhom.count()


def so_sanh_bang(goc, moi, khoa):
    """
    So một bảng gold với chính nó lúc sạch, ghép theo khóa. Trả về (nhiễm bẩn, mất giá trị, bị loại):
      - nhiễm bẩn : số khóa có ít nhất một ô KHÁC lúc sạch (ô trống không tính)
      - mất giá trị: số khóa có ít nhất một ô lúc sạch có giá trị nhưng giờ trống
      - bị loại   : số khóa có lúc sạch nhưng không còn (ví dụ lô bị chặn)
    """
    gia_tri_a, dem_a = _gom_theo_khoa(goc, khoa)
    gia_tri_b, dem_b = _gom_theo_khoa(moi, khoa)
    chung = gia_tri_a.index.intersection(gia_tri_b.index)
    nhiem = pd.Series(False, index=chung)
    mat = pd.Series(False, index=chung)
    for cot in gia_tri_a.columns:
        if cot not in gia_tri_b.columns:
            mat |= dem_a.loc[chung, cot] > 0
            continue
        a, b = gia_tri_a.loc[chung, cot], gia_tri_b.loc[chung, cot]
        if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
            khac = ~pd.Series(np.isclose(a.astype(float), b.astype(float), equal_nan=True), index=chung)
        else:
            khac = ~((a.astype(object) == b.astype(object)) | (a.isna() & b.isna()))
        nhiem |= khac & b.notna()
        mat |= dem_a.loc[chung, cot] > dem_b.loc[chung, cot]
    return int(nhiem.sum()), int(mat.sum()), int(len(gia_tri_a.index.difference(gia_tri_b.index)))


def so_sanh(goc, moi):
    """So từng bảng gold (bảng None: không so). Trả về {bảng: {"nhiem_ban", "mat_gia_tri", "bi_loai"}}."""
    kq = {}
    for bang, khoa in KHOA_BANG.items():
        if goc.get(bang) is None or moi.get(bang) is None:
            kq[bang] = None
            continue
        nhiem, mat, loai = so_sanh_bang(goc[bang], moi[bang], khoa)
        kq[bang] = {"nhiem_ban": nhiem, "mat_gia_tri": mat, "bi_loai": loai}
    return kq


def _tong(kq, khoa):
    return sum(v[khoa] for v in kq.values() if v is not None)


# ---------------------------------------------------------------------------
# E1 + E2
# ---------------------------------------------------------------------------

def tom_tat_gate3(mt, run_id):
    """Kết quả gate3 của từng bảng AI-ready trong lần chạy run_id: đạt?, số chặn / cảnh báo, các mục không PASS."""
    kq = {}
    for r in get_readiness_reports(limit=50, db_path=mt.db):
        bc = r["report"]
        if bc.get("run_id") != run_id or r["table_name"] in kq:
            continue
        kq[r["table_name"]] = {
            "dat": bc["dat"], "so_dong": bc["so_dong"], "so_chan": bc["so_chan"], "so_canh_bao": bc["so_canh_bao"],
            "lo_lech_bi_chan": sum(c["muc"] == "BREAKING" for c in bc["nhat_quan"]),
            "lo_lech_canh_bao": sum(c["muc"] == "WARNING" for c in bc["nhat_quan"]),
            "khong_pass": [f"{k['ten']}: {k['ket_qua']}" for k in bc["kiem_tra"] if k["ket_qua"] != "PASS"],
        }
    return kq


def danh_gia_du_lieu_that(spark, mt):
    from catalog_access import get_dataset

    tieu_de("E1. Dữ liệu thật của mọi bệnh viện")
    kq, gold, run_id, giay = mt.chay(spark, "đánh giá: dữ liệu thật")
    sach = anh_ai_ready(mt, gold)
    cua_lan = get_violations(mt.db, run_id=run_id)
    breaking = [v for v in cua_lan if v["severity"] == "BREAKING"]
    lo = provenance.get_batches(run_id, mt.db)
    tu_dong = get_lineage_edges(mt.db, origin="openlineage")
    e1 = {
        "so_vien": len(danh_sach_vien(mt.raw)),
        "so_vien_theo_nguon": pd.Series([source_of_hospital(v)["name"] for v in danh_sach_vien(mt.raw)],
                                        dtype=object).value_counts().to_dict(),
        "so_dot_gui": kq["so_dot"],
        "tong_so_lo": len(lo),
        "lo_theo_ket_qua": kq["trang_thai_lo"],
        "lo_qua_cong_1_2": sum(b["status"] == "ACCEPTED" for b in lo),
        "breaking_theo_loai": pd.Series([v["error_type"] for v in breaking], dtype=object).value_counts().to_dict(),
        "lo_bi_chan": sorted(kq["bi_chan"]),
        # lý do chặn từng lô: (lô, bảng, loại vi phạm, cột)
        "ly_do_chan": sorted({(v["batch"] or "", v["affected_table"], v["error_type"], v.get("column") or "")
                              for v in breaking if v["affected_table"].startswith("raw_")}),
        "warning": len([v for v in cua_lan if v["severity"] == "WARNING"]),
        "warning_theo_loai": pd.Series([v["error_type"] for v in cua_lan if v["severity"] == "WARNING"],
                                       dtype=object).value_counts().to_dict(),
        "canh_bao_ngu_nghia": [v["affected_table"] for v in cua_lan if v["error_type"] == "SEMANTIC_MISMATCH"],
        # đối chiếu danh mục với kho (bước 4 của lần chạy)
        "canh_bao_doi_chieu_danh_muc": pd.Series(
            [v["error_type"] for v in cua_lan if v["error_type"] in ("UNREGISTERED_DATASET", "MISSING_DATASET",
                                                                       "CATALOG_MISMATCH")],
            dtype=object).value_counts().to_dict(),
        "lam_sach": kq["lam_sach"],
        "so_dong_standardized": {b: (get_dataset(b, mt.db) or {}).get("row_count") for b in BANG_STD},
        "so_dong_ai_ready": {b: (None if df is None else len(df)) for b, df in sach.items()},
        "gate3": tom_tat_gate3(mt, run_id),
        "canh_lineage_tu_dong": len(tu_dong),
        "canh_lineage_tu_dong_theo_bang_dich": pd.Series([c["target_table"] for c in tu_dong],
                                                         dtype=object).value_counts().to_dict(),
        "canh_lineage_viet_tay_trong_db": len(get_lineage_edges(mt.db, origin="manual")),
        "lan_dung_du_phong_LINEAGE_FALLBACK": sum(v["error_type"] == "LINEAGE_FALLBACK" for v in cua_lan),
        "thoi_gian_giay": round(giay, 1),
    }
    for khoa, gia_tri in e1.items():
        print(f"  {khoa:<18}: {gia_tri}")
    return e1, sach


def danh_gia_loi(spark, mt, sach):
    tieu_de(f"E2. {len(KY_VONG_LOI)} loại lỗi: có governance vs không governance")
    sach_khong_gov = ai_ready_khong_governance(spark, mt.raw)
    dong = []
    for loai_loi, (loai_bang, loi_ky_vong) in KY_VONG_LOI.items():
        with im_lang():
            vien = inject_errors.gay_loi(loai_loi, mt.raw, mt.backup, db_path=mt.db)
        bang_raw = f"raw_{loai_bang}_hospital_{vien}"
        gate3 = loi_ky_vong in LOI_GATE3
        # gate1 / gate2: vi phạm ghi vào bảng raw của đúng lô; gate3: ghi vào bảng standardized, mô tả nêu đúng lô
        bang_loi = f"standardized_{loai_bang}s" if gate3 else bang_raw

        kq, gold, run_id, giay = mt.chay(spark, f"đánh giá: lỗi {loai_loi}")
        bang_ai = BANG_AI_THEO_LOAI[loai_bang]
        vp = [v for v in get_violations(mt.db, run_id=run_id) if v["severity"] in ("BREAKING", "CRITICAL")]
        dung = [v for v in vp if v["error_type"] == loi_ky_vong and v["affected_table"] == bang_loi
                and (not gate3 or f"hospital_{vien}/" in v["details"])]
        lo_loi = [b for b in provenance.get_batches(run_id, mt.db)
                  if b["table_name"] == bang_raw and b["batch"].endswith("20-00-00")]
        co_gov = so_sanh(sach, anh_ai_ready(mt, gold))

        try:
            khong_gov = so_sanh(sach_khong_gov, ai_ready_khong_governance(spark, mt.raw))
            nhiem_kg, mat_kg = _tong(khong_gov, "nhiem_ban"), _tong(khong_gov, "mat_gia_tri")
            ket_qua_kg = (f"lọt {nhiem_kg} dòng nhiễm bẩn, {mat_kg} dòng mất giá trị" if nhiem_kg or mat_kg
                          else "không ảnh hưởng")
        except Exception as loi:
            khong_gov, nhiem_kg, mat_kg = None, None, None
            ket_qua_kg = f"pipeline sập ({type(loi).__name__}: {str(loi).splitlines()[0][:80]})"

        dong.append({
            "loi": loai_loi,
            "vien": vien,
            "bang_ai_ky_vong": bang_ai,
            "phat_hien_dung_loai": bool(dung),
            "dung_lo": bool(dung) and all((f"hospital_{vien}/" in v["details"] and "20-00-00" in v["details"]) if gate3
                                          else (v["batch"].startswith(f"hospital_{vien}/")
                                                and v["batch"].endswith("20-00-00")) for v in dung),
            # gate1 / gate2: lô lỗi bị chặn; gate3: lô qua cổng nhưng bảng AI-ready bị ảnh hưởng không được ghi
            "lo_bi_chan": (gold.get("labs" if bang_ai == LAB else "vitals" if bang_ai == VIT else "encounters") is None)
                          if gate3 else (bool(lo_loi) and lo_loi[0]["status"] == "BLOCKED"),
            "chi_ra_bang_ai": bool(dung) and all(bang_ai in v["affected_ai_table"].split(",") for v in dung),
            "so_dong_ai_ready": json.dumps({b: (None if v is None else (len(v) if hasattr(v, "columns") else int(v)))
                                            for b, v in zip(KHOA_GOLD.values(), (gold.get(k) for k in KHOA_GOLD))}),
            "nhiem_ban_co_gov": _tong(co_gov, "nhiem_ban"),
            "mat_gia_tri_co_gov": _tong(co_gov, "mat_gia_tri"),
            "bi_loai_co_gov": _tong(co_gov, "bi_loai"),
            "chi_tiet_co_gov": json.dumps(co_gov),
            "khong_governance": ket_qua_kg,
            "nhiem_ban_khong_gov": nhiem_kg,
            "mat_gia_tri_khong_gov": mat_kg,
            "chi_tiet_khong_gov": json.dumps(khong_gov),
            "thoi_gian_giay": round(giay, 1),
        })
        with im_lang():
            inject_errors.sua_lai(vien, mt.raw, mt.backup, db_path=mt.db)

    bang = pd.DataFrame(dong)
    print(bang.drop(columns=["khong_governance", "chi_tiet_co_gov", "chi_tiet_khong_gov"]).to_string(index=False))
    print("\nKhông có governance (đọc CSV theo vị trí, không cổng, không làm sạch):")
    for d in dong:
        print(f"  - {d['loi']:<15}: {d['khong_governance']}")
    tom_tat = {
        "phat_hien": f"{int(bang['phat_hien_dung_loai'].sum())}/{len(bang)}",
        "chan_dung_lo": f"{int(bang['lo_bi_chan'].sum())}/{len(bang)}",
        "dong_nhiem_ban_co_governance": int(bang["nhiem_ban_co_gov"].fillna(0).sum()),
        "loi_anh_huong_khi_khong_governance": int(sum(
            1 for d in dong if d["nhiem_ban_khong_gov"] is None or d["nhiem_ban_khong_gov"] or d["mat_gia_tri_khong_gov"])),
    }
    print("\nTóm tắt:", tom_tat)
    return bang, tom_tat


# ---------------------------------------------------------------------------
# E7
# ---------------------------------------------------------------------------

def _ai_tren_dia(mt, bang=AI):
    import lake
    return lake.delta_table(lake.join(mt.ai, bang)).to_pandas()


def so_dong_khac(goc, moi, khoa="patient_hash"):
    """Số dòng (ghép theo `khoa`) có ít nhất một cột khác giữa hai bản của cùng một bảng AI-ready."""
    ghep = goc.merge(moi, on=khoa, how="inner", suffixes=("_goc", ""))
    khac = pd.Series(False, index=ghep.index)
    for cot in goc.columns:
        if cot == khoa or cot not in moi.columns:
            continue
        a, b = ghep[f"{cot}_goc"], ghep[cot]
        if pd.api.types.is_numeric_dtype(a) and pd.api.types.is_numeric_dtype(b):
            giong = pd.Series(np.isclose(a.astype(float), b.astype(float), equal_nan=True), index=ghep.index)
        else:
            giong = (a.astype(object) == b.astype(object)) | (a.isna() & b.isna())
        khac |= ~giong
    return int(khac.sum())


# Lỗi pipeline -> các bảng AI-ready bị sai (đếm dòng bị ảnh hưởng trên các bảng này)
BANG_DO_LOI_PIPELINE = {"can_nang_pound": (ENC,), "dao_nhan_ra_vien": (ENC,)}


def _so_dong_se_bi_dao(loi, sach):
    """Số dòng mà phép biến đổi lỗi chắc chắn đổi giá trị, tính đúng trên bảng sạch (không ước lượng)."""
    if loi == "dao_nhan_ra_vien":            # Expired <-> Alive, trống giữ trống
        return {ENC: int(sach[ENC]["hospitaldischargestatus"].isin(["Alive", "Expired"]).sum())}
    if loi == "can_nang_pound":              # cân nặng nhân 2,20462: mọi dòng có cân nặng
        return {ENC: int(sach[ENC]["weight_kg"].notna().sum())}
    return {}


def _bat_tat_bo_phat_hien(mt, bat):
    """Bật / tắt bộ phát hiện lệch đầu ra: API trong tiến trình -> gán biến; API riêng -> khởi động lại API."""
    if mt.api is None:
        pipeline_drift.BAT_KIEM_TRA = bat
    else:
        mt.api.khoi_dong(**({} if bat else {"PIPELINE_DRIFT_CHECK": "0"}))


def danh_gia_loi_pipeline(spark, mt):
    tieu_de("E7. Lỗi do pipeline đổi code: có / không có bộ phát hiện lệch đầu ra")
    dong = []
    for loi, (bang, mo_ta) in inject_errors.LOI_PIPELINE.items():
        bang_do = BANG_DO_LOI_PIPELINE[loi]
        sach = {b: _ai_tren_dia(mt, b) for b in bang_do}
        with inject_errors.gay_loi_pipeline(loi):
            kq, _, run_id, giay = mt.chay(spark, f"đánh giá: lỗi pipeline {loi}")
        cua_lan = get_violations(mt.db, run_id=run_id)
        breaking = [v for v in cua_lan if v["severity"] in ("BREAKING", "CRITICAL")]
        lech = [v for v in breaking if v["error_type"] == "PIPELINE_OUTPUT_DRIFT" and v["affected_table"] == bang]
        lien_quan = [v for v in cua_lan if v["affected_table"] == bang or v["affected_table"] in bang_do
                     or any(b in (v["affected_ai_table"] or "").split(",") for b in bang_do)]
        nhiem = {b: so_dong_khac(sach[b], _ai_tren_dia(mt, b)) for b in bang_do}

        # Cùng lỗi nhưng tắt bộ phát hiện: chỉ còn cổng hợp đồng + gate3
        _bat_tat_bo_phat_hien(mt, False)
        try:
            with inject_errors.gay_loi_pipeline(loi):
                _, _, run_kg, _ = mt.chay(spark, f"đánh giá: lỗi pipeline {loi}, không có bộ phát hiện")
        finally:
            _bat_tat_bo_phat_hien(mt, True)
        nhiem_kg = {b: so_dong_khac(sach[b], _ai_tren_dia(mt, b)) for b in bang_do}
        cua_lan_kg = get_violations(mt.db, run_id=run_kg)
        gate3_kg = sorted({f"{v['error_type']}/{v['severity']}@{v['affected_table']}" for v in cua_lan_kg
                           if v["severity"] == "BREAKING" and v["error_type"] in LOI_GATE3_TAT_CA})
        # Sửa code (tắt lỗi) chạy lại: tầng AI-ready trở về như lúc sạch
        mt.chay(spark, f"đánh giá: sửa code sau lỗi pipeline {loi}")
        khoi_phuc = {b: so_dong_khac(sach[b], _ai_tren_dia(mt, b)) for b in bang_do}
        dong.append({
            "loi": loi,
            "bang_bi_sua_code": bang,
            "mo_ta": mo_ta,
            "bang_ai_do": ",".join(bang_do),
            "so_dong_bi_bien_doi_sai": json.dumps(_so_dong_se_bi_dao(loi, sach)),
            "phat_hien": bool(breaking) and any(v in breaking for v in lien_quan),
            "vi_pham_co_bo_phat_hien": "; ".join(sorted({f"{v['error_type']}/{v['severity']}@{v['affected_table']}"
                                                          for v in lien_quan})) or "-",
            "phat_hien_boi_bo_phat_hien_lech": bool(lech),
            "hop_dong_bat_duoc": any(v["affected_table"] == bang and v not in lech
                                     and v["error_type"] not in LOI_GATE3_TAT_CA for v in breaking),
            "chi_ra_bang_ai": bool(lech) and all(any(b in v["affected_ai_table"].split(",") for b in bang_do)
                                                 for v in lech),
            "nhiem_ban_co_bo_phat_hien": json.dumps(nhiem),
            "vi_pham_khong_co_bo_phat_hien": "; ".join(sorted({f"{v['error_type']}/{v['severity']}@{v['affected_table']}"
                                                                for v in cua_lan_kg if v["severity"] != "INFO"
                                                                and (v["affected_table"] in bang_do
                                                                     or v["affected_table"] == bang)})) or "-",
            "nhiem_ban_khong_co": json.dumps(nhiem_kg),
            "gate3_chan_khi_khong_co": ",".join(gate3_kg) or "-",
            "khoi_phuc_sach": all(x == 0 for x in khoi_phuc.values()),
            "thoi_gian_giay": round(giay, 1),
        })
    bang = pd.DataFrame(dong)
    print(bang.drop(columns=["mo_ta"]).to_string(index=False))
    tong = lambda cot: sum(sum(json.loads(x).values()) for x in bang[cot])  # noqa: E731
    tom_tat = {
        "phat_hien": f"{int(bang['phat_hien'].sum())}/{len(bang)}",
        "phat_hien_boi_bo_phat_hien_lech": f"{int(bang['phat_hien_boi_bo_phat_hien_lech'].sum())}/{len(bang)}",
        "hop_dong_bat_duoc": f"{int(bang['hop_dong_bat_duoc'].sum())}/{len(bang)}",
        "dong_nhiem_ban_co_bo_phat_hien": tong("nhiem_ban_co_bo_phat_hien"),
        "dong_nhiem_ban_khong_co_bo_phat_hien": tong("nhiem_ban_khong_co"),
        "gate3_chan_khi_khong_co_bo_phat_hien": f"{int((bang['gate3_chan_khi_khong_co'] != '-').sum())}/{len(bang)}",
        "khoi_phuc_sach": bool(bang["khoi_phuc_sach"].all()),
        "chi_tiet": bang.drop(columns=["mo_ta"]).to_dict("records"),
    }
    print("\nTóm tắt:", {k: v for k, v in tom_tat.items() if k != "chi_tiet"})
    return bang, tom_tat


# ---------------------------------------------------------------------------
# E8
# ---------------------------------------------------------------------------

def _canh_tu_dong(db, bang):
    return {(c["source_table"], c["source_column"], c["target_column"], c["kind"])
            for c in get_lineage_edges(db, target_table=bang, origin="openlineage")}


def danh_gia_lineage_tu_dong(spark, mt):
    tieu_de("E8. Lineage tự cập nhật (OpenLineage)")
    ly_do = openlineage_ingest.ly_do_tat(spark)
    if ly_do is not None:
        print(f"Bỏ qua: OpenLineage không chạy ({ly_do})")
        return pd.DataFrame(), pd.DataFrame(), {"openlineage": False, "ly_do": ly_do}

    # (a) Độ phủ, trên lần chạy sạch gần nhất
    tat_ca = get_lineage_edges(mt.db)
    tu_dong = [c for c in tat_ca if c["origin"] == "openlineage"]
    ss = openlineage_ingest.so_sanh_voi_viet_tay(mt.db, danh_sach_vien(mt.raw))
    khac = pd.DataFrame([{"loai": "thiếu (viết tay có, tự động không)", "nguon": n, "cot_nguon": cn, "bang_dich": bd,
                          "cot_dich": cd} for n, cn, bd, cd in ss["thieu"]]
                        + [{"loai": "thừa (tự động có, viết tay không)", "nguon": n, "cot_nguon": cn, "bang_dich": bd,
                            "cot_dich": cd} for n, cn, bd, cd in ss["thua"]])
    du_phong = [v for v in get_violations(mt.db) if v["error_type"] == "LINEAGE_FALLBACK"]
    print(f"Cạnh trong DB: {len(tat_ca)} ({len(tu_dong)} tự động: "
          f"{sum(c['kind'] == 'direct' for c in tu_dong)} trực tiếp, {sum(c['kind'] == 'indirect' for c in tu_dong)} "
          f"gián tiếp); gộp viện: tự động {len(ss['tu_dong'])}, viết tay {len(ss['viet_tay'])}, chung {len(ss['chung'])}"
          f" -> độ phủ {ss['do_phu']:.1%}; thiếu {len(ss['thieu'])}, thừa {len(ss['thua'])}; "
          f"lần dùng phương án dự phòng: {len(du_phong)}")
    for d in ss["thieu"]:
        print("  thiếu:", d)

    # (b) Đổi công thức
    dong = []
    for loai, (bang, mo_ta) in inject_errors.DOI_CONG_THUC.items():
        truoc = _canh_tu_dong(mt.db, bang)
        with inject_errors.gay_loi_pipeline(loai):
            _, _, run_id, giay = mt.chay(spark, f"đánh giá: đổi công thức {loai}")
        sau = _canh_tu_dong(mt.db, bang)
        cua_lan = get_violations(mt.db, run_id=run_id)
        doi = [v for v in cua_lan if v["error_type"] == "LINEAGE_CHANGED" and v["affected_table"] == bang]
        lech = [v for v in cua_lan if v["error_type"] == "PIPELINE_OUTPUT_DRIFT" and v["affected_table"] == bang]
        _, _, run_sua, _ = mt.chay(spark, f"đánh giá: sửa code sau đổi công thức {loai}")
        doi_sua = [v for v in get_violations(mt.db, run_id=run_sua)
                   if v["error_type"] == "LINEAGE_CHANGED" and v["affected_table"] == bang]
        dong.append({
            "doi_cong_thuc": loai,
            "mo_ta": mo_ta,
            "so_canh_truoc": len(truoc), "so_canh_sau_doi": len(sau),
            "mat_canh_height_cm_bmi": ("standardized_patients", "height_cm", "bmi", "direct") in truoc - sau,
            "lineage_changed_chi_tiet": " | ".join(f"{v['severity']}: {v['details']}" for v in doi) or "-",
            "bo_phat_hien_lech_chi_tiet": " | ".join(f"{v['severity']}: {v['details']}" for v in lech) or "-",
            "lineage_changed_khi_sua_code": " | ".join(f"{v['severity']}: {v['details']}" for v in doi_sua) or "-",
            "so_canh_sau_sua": len(_canh_tu_dong(mt.db, bang)),
            "canh_bot": "; ".join(f"{n}.{cn} -> {cd} ({k})" for n, cn, cd, k in sorted(truoc - sau)) or "-",
            "canh_them": "; ".join(f"{n}.{cn} -> {cd} ({k})" for n, cn, cd, k in sorted(sau - truoc)) or "-",
            "lineage_changed": bool(doi),
            "bo_phat_hien_lech_bat_duoc": ",".join(sorted({v["severity"] for v in lech})) or "-",
            "sua_code_ban_do_tro_ve": _canh_tu_dong(mt.db, bang) == truoc
                                      and any(v["error_type"] == "LINEAGE_CHANGED"
                                              for v in get_violations(mt.db, run_id=run_sua)),
            "thoi_gian_giay": round(giay, 1),
        })
    bang_doi = pd.DataFrame(dong)
    print(bang_doi.drop(columns=["mo_ta"]).to_string(index=False))
    tom_tat = {
        "openlineage": True,
        "canh_trong_db": len(tat_ca),
        "canh_tu_dong": len(tu_dong),
        "canh_tu_dong_truc_tiep": sum(c["kind"] == "direct" for c in tu_dong),
        "canh_tu_dong_gian_tiep": sum(c["kind"] == "indirect" for c in tu_dong),
        "gop_vien_tu_dong": len(ss["tu_dong"]),
        "gop_vien_viet_tay": len(ss["viet_tay"]),
        "gop_vien_chung": len(ss["chung"]),
        "do_phu_so_voi_viet_tay": ss["do_phu"],
        "canh_thieu": len(ss["thieu"]),
        "canh_thua": len(ss["thua"]),
        "lan_dung_du_phong": len(du_phong),
        "doi_cong_thuc_phat_hien": f"{int(bang_doi['lineage_changed'].sum())}/{len(bang_doi)}",
        "sua_code_ban_do_tro_ve": bool(bang_doi["sua_code_ban_do_tro_ve"].all()),
        "vi_du_chung": [list(x) for x in sorted(ss["chung"])[:5]],
        "vi_du_thieu": [list(x) for x in sorted(ss["thieu"])[:10]],
        "vi_du_thua": [list(x) for x in sorted(ss["thua"])[:10]],
        "doi_cong_thuc": bang_doi.drop(columns=["mo_ta"]).to_dict("records"),
    }
    print("\nTóm tắt:", {k: v for k, v in tom_tat.items() if k != "doi_cong_thuc"})
    return khac, bang_doi, tom_tat


# ---------------------------------------------------------------------------
# E3
# ---------------------------------------------------------------------------

def _trung_vi(cac_lan):
    return {"cac_lan_giay": [round(x, 1) for x in cac_lan], "trung_vi_giay": round(statistics.median(cac_lan), 1)}


def chay_moi_truong_moi(mt_chinh, pg_goc, ghi_chu, master=None, openlineage=True):
    """
    Một lần chạy ĐẦY ĐỦ LẦN ĐẦU: môi trường mới (raw mới, metadata DB mới, chưa có bảng standardized / AI-ready),
    SparkSession mới với `master` và OpenLineage bật / tắt. Chỉ tính giờ lần chạy pipeline (không tính dựng môi
    trường, khởi động Spark). Trả về (giây, số lô ACCEPTED, số cạnh tự động, số lần LINEAGE_FALLBACK).
    """
    stop_spark()
    cu = {k: os.environ.get(k) for k in ("SPARK_MASTER", "OPENLINEAGE_ENABLED")}
    if master:
        os.environ["SPARK_MASTER"] = master
    os.environ["OPENLINEAGE_ENABLED"] = "1" if openlineage else "0"
    tam = tempfile.mkdtemp(prefix="danh_gia_moi_")
    nho = None
    try:
        nho = MoiTruong(tam, pg_goc=pg_goc)
        phien = get_spark("danh-gia-moi")
        kq, _, run_id, giay = nho.chay(phien, ghi_chu)
        ket_qua = (giay, kq["trang_thai_lo"].get("patient:ACCEPTED", 0) + kq["trang_thai_lo"].get("lab:ACCEPTED", 0)
                   + kq["trang_thai_lo"].get("vital:ACCEPTED", 0) + kq["trang_thai_lo"].get("apache:ACCEPTED", 0),
                   len(get_lineage_edges(nho.db, origin="openlineage")),
                   sum(v["error_type"] == "LINEAGE_FALLBACK" for v in get_violations(nho.db, run_id=run_id)))
    finally:
        stop_spark()
        if nho is not None:
            nho.don_dep()
        shutil.rmtree(tam, ignore_errors=True)
        for k, v in cu.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        mt_chinh.kich_hoat()
    print(f"      {ghi_chu}: {ket_qua[0]:.1f}s (lô ACCEPTED {ket_qua[1]}, cạnh tự động {ket_qua[2]}, "
          f"LINEAGE_FALLBACK {ket_qua[3]})", flush=True)
    return ket_qua


def danh_gia_hieu_nang(spark, mt, nhanh, pg_goc=None, theo_so_vien=False):
    tieu_de(f"E3. Hiệu năng (mỗi phép đo {LAN_DO} lần, báo trung vị)")
    ket_qua = {"so_lan_do": LAN_DO, "so_core_may": os.cpu_count()}

    # (a) Lập hồ sơ mọi lô: pandas từng file vs Spark mỗi loại một job, KHÔNG dùng hồ sơ đã lưu
    cac_file = standardize.tim_file_gui(mt.raw, mt.db)
    t_pandas, t_spark = [], []
    for lan in range(LAN_DO):
        bat_dau = time.perf_counter()
        for f in cac_file:
            with lake.open(f.duong_dan, "rb") as tep:
                profile_pandas(pd.read_csv(tep), find_contract(f.bang))
        t_pandas.append(time.perf_counter() - bat_dau)
        if mt.api is None:
            db_tam = init_database(os.path.join(mt.thu_muc, f"ho_so_tam_{lan}.db"), seed_sample_data=False)
        else:                               # API riêng: hồ sơ lưu ở DB của API -> xóa hồ sơ đã lưu trước mỗi lần
            mt.xoa_ho_so_da_luu()
            db_tam = mt.db
        bat_dau = time.perf_counter()
        so_tinh = 0
        for loai in FILE_THEO_LOAI:
            _, moi = standardize.lap_ho_so(spark, [f for f in cac_file if f.loai == loai],
                                           find_contract(f"raw_{loai}_hospital_x"), db_tam)
            so_tinh += moi
        t_spark.append(time.perf_counter() - bat_dau)
        assert so_tinh == len(cac_file), f"Spark chỉ tính {so_tinh}/{len(cac_file)} hồ sơ (dùng lại hồ sơ đã lưu)"
        print(f"  (a) lần {lan + 1}: pandas từng file {t_pandas[-1]:.1f}s | Spark {t_spark[-1]:.1f}s", flush=True)
    ket_qua["lap_ho_so"] = {"so_file": len(cac_file), "pandas_tung_file": _trung_vi(t_pandas),
                            "spark": _trung_vi(t_spark)}

    # (c) Chạy lại khi không có gì đổi (lần chạy làm nóng trước: hồ sơ có thể vừa bị xóa ở (a))
    mt.chay(spark, "đánh giá: làm nóng trước khi đo chạy lại")
    t_lai, dung_lai = [], []
    for lan in range(LAN_DO):
        kq, _, _, giay = mt.chay(spark, f"đánh giá: chạy lại, không có gì đổi ({lan + 1})")
        t_lai.append(giay)
        dung_lai.append(kq.get("dung_lai"))
        print(f"  (c) lần {lan + 1}: chạy lại khi không có gì đổi {giay:.1f}s (dựng lại: {kq.get('dung_lai')})",
              flush=True)
    ket_qua["chay_lai_khong_doi"] = {**_trung_vi(t_lai), "vien_dung_lai": dung_lai}

    # (d) Chỉ 1 bệnh viện có lô mới: bỏ đợt 3 của viện đó ra (chạy, không tính giờ) rồi gửi lại (chạy, tính giờ)
    vien = inject_errors.xep_hang_vien(mt.raw)[1]
    dot3 = inject_errors.get_batch_3_dir(vien, mt.raw)
    cho_tam = lake.join(mt.kho, "dot_tam_ngoai")
    t_mot, pham_vi = [], []
    for lan in range(LAN_DO):
        _chuyen(dot3, cho_tam)
        mt.chay(spark, f"đánh giá: viện {vien} chưa gửi đợt 3 ({lan + 1})")
        _chuyen(cho_tam, dot3)
        kq, _, _, giay = mt.chay(spark, f"đánh giá: chỉ viện {vien} có lô mới ({lan + 1})")
        t_mot.append(giay)
        pham_vi.append(kq.get("dung_lai"))
        print(f"  (d) lần {lan + 1}: chỉ viện {vien} có lô mới {giay:.1f}s (dựng lại: {kq.get('dung_lai')})",
              flush=True)
    ket_qua["mot_vien_co_lo_moi"] = {"vien": vien, "dot": os.path.basename(dot3), **_trung_vi(t_mot),
                                     "vien_dung_lai": pham_vi}

    # (b) + (f có OpenLineage): chạy đầy đủ lần đầu, local[*] mặc định, OpenLineage bật
    print("  (b) chạy đầy đủ lần đầu (môi trường mới mỗi lần), có OpenLineage:", flush=True)
    co_ol = [chay_moi_truong_moi(mt, pg_goc, f"lần đầu, có OpenLineage ({lan + 1})") for lan in range(LAN_DO)]
    ket_qua["lan_dau_day_du"] = {**_trung_vi([x[0] for x in co_ol]), "lo_accepted": [x[1] for x in co_ol],
                                 "canh_tu_dong": [x[2] for x in co_ol], "lineage_fallback": [x[3] for x in co_ol]}
    if nhanh:
        return ket_qua, pd.DataFrame(), pd.DataFrame()

    # (f) không có OpenLineage
    print("  (f) chạy đầy đủ lần đầu, KHÔNG có OpenLineage:", flush=True)
    khong_ol = [chay_moi_truong_moi(mt, pg_goc, f"lần đầu, không OpenLineage ({lan + 1})", openlineage=False)
                for lan in range(LAN_DO)]
    ket_qua["openlineage"] = {
        "co": ket_qua["lan_dau_day_du"],
        "khong": {**_trung_vi([x[0] for x in khong_ol]), "canh_tu_dong": [x[2] for x in khong_ol],
                  "lineage_fallback": [x[3] for x in khong_ol]},
    }

    # (e) Theo số core: chạy đầy đủ lần đầu với local[n]
    dong_core = []
    for so_core in (1, 2, 4, 8):
        if so_core > (os.cpu_count() or 1):
            continue
        print(f"  (e) local[{so_core}]:", flush=True)
        cac_lan = [chay_moi_truong_moi(mt, pg_goc, f"local[{so_core}] ({lan + 1})", master=f"local[{so_core}]")[0]
                   for lan in range(LAN_DO)]
        dong_core.append({"so_core": so_core, **_trung_vi(cac_lan)})
    bang_core = pd.DataFrame(dong_core)
    bang_core["tang_toc_theo_trung_vi"] = (bang_core["trung_vi_giay"].iloc[0] / bang_core["trung_vi_giay"]).round(2)
    print(bang_core.to_string(index=False))

    # (g) Theo số bệnh viện (tùy chọn --theo-so-vien), mỗi lần một môi trường mới, đo một lần
    dong_vien = []
    if theo_so_vien:
        tat_ca = xep_hang_staging()
        for so_vien in sorted({min(k, len(tat_ca)) for k in (25, 50, 100, len(tat_ca))}):
            tam = tempfile.mkdtemp(prefix="danh_gia_so_vien_")
            try:
                nho = MoiTruong(tam, cac_vien=tat_ca[:so_vien], pg_goc=pg_goc)
                so_dong = sum(_dem_dong(f.duong_dan) for f in standardize.tim_file_gui(nho.raw, nho.db))
                stop_spark()
                _, _, _, giay = nho.chay(get_spark("danh-gia-so-vien"), f"đánh giá: {so_vien} viện")
                nho.don_dep()
            finally:
                stop_spark()
                shutil.rmtree(tam, ignore_errors=True)
                mt.kich_hoat()
            dong_vien.append({"so_vien": so_vien, "so_dong_raw": so_dong, "giay": round(giay, 1),
                              "dong_moi_giay": int(so_dong / giay)})
            print(f"  (g) {so_vien} viện, {so_dong} dòng raw: {giay:.1f}s")
    return ket_qua, bang_core, pd.DataFrame(dong_vien)


# ---------------------------------------------------------------------------
# E4
# ---------------------------------------------------------------------------

def _vien_ghi_ho_vien_khac(mt, vien_a, vien_b):
    """Tài khoản benh_vien_<A> gửi một đợt mang dữ liệu của viện B (gui_dot của bộ giả lập bệnh viện)."""
    from catalog_access import get_audit_logs
    from governance_api.xac_thuc import tao_token
    from governance_client import ket_noi
    from governance_client.tiep_nhan import gui_dot

    tai_khoan, dot = f"benh_vien_{vien_a}", "2099-01-01_00-00-00"
    bn = pd.read_csv(os.path.join(STAGING_DIR, f"hospital_{vien_b}", "patient.csv"), nrows=5)
    try:
        with ket_noi.voi_token(tao_token(tai_khoan)):
            gui_dot(vien_b, dot, {"patient.csv": bn}, raw_dir=mt.raw)
        bi_tu_choi, ly_do = False, "được ghi"
    except AccessDenied as loi:
        bi_tu_choi, ly_do = True, getattr(loi, "reason", str(loi))
    nhat_ky = [d for d in get_audit_logs(limit=50, db_path=mt.db)
               if d["ai"] == tai_khoan and d["bang_nao"] == f"raw_patient_hospital_{vien_b}"]
    return {"tai_khoan": tai_khoan, "ghi_vao_vien": vien_b, "bi_tu_choi": bi_tu_choi, "ly_do": ly_do,
            "khong_tao_thu_muc_dot": not lake.exists(lake.join(mt.raw, f"hospital_{vien_b}", dot)),
            "dong_audit": [f"{d['thoi_gian']} | {d['ai']} | {d['lam_gi']} | {d['bang_nao']} | {d['ket_qua']}"
                           for d in nhat_ky],
            "co_dong_audit_DENIED": any(d["ket_qua"] == "DENIED" for d in nhat_ky)}


def danh_gia_phan_quyen(mt, vien):
    tieu_de("E4. Phân quyền: 5 vai trò x 6 thao tác so với kỳ vọng")
    bang_theo_tang = {"raw": f"raw_patient_hospital_{vien}", "standardized": "standardized_patients",
                      "ai_ready": AI}
    dong, dung = [], 0
    for vai_tro, theo_tang in KY_VONG_QUYEN.items():
        tai_khoan = TAI_KHOAN_THEO_VAI_TRO[vai_tro].format(vien=vien)
        for tang, ky_vong in theo_tang.items():
            bang = bang_theo_tang[tang]
            for thao_tac, mong_doi in zip(("read", "write"), ky_vong):
                thuc_te = evaluate_access(tai_khoan, bang, thao_tac, db_path=mt.db)["allowed"]
                dung += thuc_te == mong_doi
                dong.append({"vai_tro": vai_tro, "tai_khoan": tai_khoan, "thao_tac": f"{thao_tac} {tang}",
                             "bang": bang, "mong_doi": "cho phép" if mong_doi else "từ chối",
                             "thuc_te": "cho phép" if thuc_te else "từ chối", "dung_ky_vong": thuc_te == mong_doi})
    bang = pd.DataFrame(dong)
    print(bang.to_string(index=False))

    nguoi_la = evaluate_access("nguoi_khong_co_trong_danh_sach", AI, "read", db_path=mt.db)["allowed"]
    # Gõ tên vai trò thay cho tài khoản không được nhận quyền của vai trò đó
    ten_vai_tro = any(evaluate_access(ten, bang_theo_tang["raw"], "read", db_path=mt.db)["allowed"]
                      for ten in ("data_engineer", "Kỹ sư dữ liệu"))
    try:
        read_table("researcher_bob", f"raw_patient_hospital_{vien}", db_path=mt.db)
        tu_choi_that = False
    except AccessDenied:
        tu_choi_that = True
    cot_analyst = list(read_table("analyst_dave", "standardized_patients", db_path=mt.db).columns)
    cot_ky_su = list(read_table("engineer_alice", "standardized_patients", db_path=mt.db).columns)
    cac_vien = inject_errors.xep_hang_vien(mt.raw)
    cheo = _vien_ghi_ho_vien_khac(mt, cac_vien[0], cac_vien[1])
    print("\nTài khoản viện ghi dữ liệu viện khác:", cheo)
    tom_tat = {
        "so_tinh_huong": len(bang),
        "dung_ky_vong": f"{dung}/{len(bang)}",
        "sai_ky_vong": bang[~bang["dung_ky_vong"]].to_dict("records"),
        "vien_ghi_vien_khac_bi_tu_choi": cheo["bi_tu_choi"] and cheo["co_dong_audit_DENIED"],
        "vien_ghi_vien_khac": cheo,
        "nguoi_la_bi_tu_choi": not nguoi_la,
        "ten_vai_tro_bi_tu_choi": not ten_vai_tro,
        "read_table_nem_AccessDenied": tu_choi_that,
        "an_patient_id_voi_analyst": "patient_id" not in cot_analyst,
        "ky_su_thay_patient_id": "patient_id" in cot_ky_su,
    }
    print("\nTóm tắt:", {k: v for k, v in tom_tat.items() if k != "vien_ghi_vien_khac"})
    return bang, tom_tat


# ---------------------------------------------------------------------------
# E5
# ---------------------------------------------------------------------------

def _chen_dong_gia(conn):
    """Kẻ gian có quyền ghi DB, biết thuật toán nhưng KHÔNG có khóa audit: tự tính băm bằng khóa đoán."""
    cuoi = conn.execute("SELECT id, row_hash FROM audit_log ORDER BY id DESC LIMIT 1").fetchone()
    ma = cuoi[0] + 1
    gia = ("2026-10-29 03:00:00", "researcher_bob", "read:raw", "raw_patient_hospital_123", "ALLOWED", "")
    row_hash = compute_row_hash(cuoi[1], ma, *gia, khoa=b"khoa-doan-mo-khong-dung")
    conn.execute("INSERT INTO audit_log (id, thoi_gian, ai, lam_gi, bang_nao, ket_qua, run_id, prev_hash, "
                 "row_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", (ma, *gia, cuoi[1], row_hash))


def _ban_sao_audit(mt, thu_muc, so):
    """Bản sao sổ audit để can thiệp: SQLite -> file sao lưu; PostgreSQL -> schema riêng (bảng audit_log + sequence)."""
    if mt.api is None:
        return backup_database(os.path.join(thu_muc, f"ban_sao_{so}.db"), mt.db)
    import psycopg

    schema = f"ban_sao_audit_{so}"
    with psycopg.connect(mt.db, autocommit=True) as kn:
        kn.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        kn.execute(f"CREATE SCHEMA {schema}")
        kn.execute(f"CREATE TABLE {schema}.audit_log AS SELECT * FROM public.audit_log")
        gia_tri, da_goi = kn.execute("SELECT last_value, is_called FROM public.audit_log_id_seq").fetchone()
        kn.execute(f"CREATE SEQUENCE {schema}.audit_log_id_seq")
        kn.execute(f"SELECT setval('{schema}.audit_log_id_seq', %s, %s)", (gia_tri, da_goi))
    return f"{mt.db}{'&' if '?' in mt.db else '?'}options=-csearch_path%3D{schema}"


def danh_gia_audit(mt):
    tieu_de("E5. Sổ audit chống sửa: 4 kiểu can thiệp trên bản sao DB")
    goc = verify_audit_chain(mt.db)
    print(f"Sổ gốc ({'PostgreSQL' if mt.api else 'SQLite'}): {goc['ly_do']} ({goc['so_dong']} dòng)")
    giua = goc["so_dong"] // 2
    cac_kieu = {
        "sửa 1 dòng DENIED thành ALLOWED":
            lambda c: c.execute("UPDATE audit_log SET ket_qua = 'ALLOWED' WHERE id = "
                                "(SELECT MIN(id) FROM audit_log WHERE ket_qua = 'DENIED')"),
        "xóa 1 dòng ở giữa":
            lambda c: c.execute("DELETE FROM audit_log WHERE id = ?", (giua,)),
        "chèn dòng giả cuối sổ (không có khóa)": _chen_dong_gia,
        "xóa 5 dòng cuối sổ":
            lambda c: c.execute("DELETE FROM audit_log WHERE id > (SELECT MAX(id) - 5 FROM audit_log)"),
    }
    dong = []
    with tempfile.TemporaryDirectory() as tam:
        for so, (ten, lenh) in enumerate(cac_kieu.items()):
            ban_sao = _ban_sao_audit(mt, tam, so)
            conn = get_db_connection(ban_sao) if mt.api else sqlite3.connect(ban_sao)
            lenh(conn)
            conn.commit()
            conn.close()
            truoc_khi_sua_ok = goc["ok"]
            kq = verify_audit_chain(ban_sao)
            dong.append({"kieu_can_thiep": ten, "csdl": "PostgreSQL" if mt.api else "SQLite",
                         "so_goc_toan_ven": truoc_khi_sua_ok, "phat_hien": not kq["ok"], "dong_loi": kq["dong_loi"],
                         "chi_tiet": kq["ly_do"]})
            if mt.api is None:
                os.remove(ban_sao)
    bang = pd.DataFrame(dong)
    print(bang.to_string(index=False))
    return bang, {"csdl": "PostgreSQL" if mt.api else "SQLite", "so_goc_toan_ven": goc["ok"],
                  "so_dong": goc["so_dong"], "phat_hien": f"{int(bang['phat_hien'].sum())}/{len(bang)}",
                  "chi_tiet": bang.to_dict("records")}


# ---------------------------------------------------------------------------
# E6
# ---------------------------------------------------------------------------

def danh_gia_provenance(spark, mt):
    from pyspark.sql import functions as F

    import lake
    from governance_client import provenance as pv_khach
    from governance_client.gia_danh import pseudonymize_series

    tieu_de("E6. Provenance")
    mt.chay(spark, "đánh giá: chạy lại sau khi sửa hết lỗi")
    # Cả tầng AI-ready = hợp các lô nguồn của ba bảng gold (một lô patient đi vào cả ba bảng: đếm một lần)
    cac_phien_ban = {b: provenance.get_latest_version(b, mt.db) for b in BANG_AI}
    lo_theo_bang = {b: provenance.source_batches(pb["id"], mt.db) for b, pb in cac_phien_ban.items()}
    kiem_theo_bang = {b: provenance.verify_version(pb["id"], mt.db) for b, pb in cac_phien_ban.items()}
    lo_nguon = sorted({lo["id"]: lo for ds in lo_theo_bang.values() for lo in ds}.values(), key=lambda lo: lo["id"])
    pb_enc, lo_enc, kiem_enc = cac_phien_ban[ENC], lo_theo_bang[ENC], kiem_theo_bang[ENC]
    phien_ban = pb_enc

    # Truy MỘT dòng AI-ready về lô gốc: patient_hash -> (bên giữ khóa giả danh) standardized_patients.source_batch ->
    # lô raw_patient trong provenance của chính phiên bản ai_ready_encounters đó, checksum lô khớp
    enc = lake.delta_table(lake.join(mt.ai, ENC)).to_pandas()
    dong_ai = enc.sort_values("patient_hash").iloc[len(enc) // 2]
    std = lake.delta_table(lake.join(mt.std, "standardized_patients")).to_pandas(
        columns=["patient_id", "source_hospital", "source_batch"])
    std["patient_hash"] = pseudonymize_series(std["patient_id"])
    khop = std[std["patient_hash"] == dong_ai["patient_hash"]]
    lo_goc = khop["source_batch"].iloc[0] if len(khop) == 1 else None
    lo_khop = [b for b in lo_enc if b["batch"] == lo_goc and b["table_name"].startswith("raw_patient_hospital_")]
    truy_dong = {
        "patient_hash": dong_ai["patient_hash"][:16] + "...",
        "so_dong_standardized_khop": int(len(khop)),
        "vien": khop["source_hospital"].iloc[0] if len(khop) == 1 else None,
        "lo_goc": lo_goc,
        "file_goc": lo_khop[0]["source_file"] if lo_khop else None,
        "checksum_lo": (lo_khop[0].get("checksum") or "")[:16] + "..." if lo_khop else None,
        "lo_nam_trong_provenance_cua_phien_ban": bool(lo_khop),
        "checksum_phien_ban_khop": kiem_enc["ok"],
    }
    print("Truy một dòng AI-ready về lô gốc:", truy_dong)

    # Ghi đè bảng standardized bằng một job Spark ngoài pipeline rồi tạo lại AI-ready
    duong_dan = lake.spark_uri(lake.join(mt.std, "standardized_patients"))
    goc = spark.read.format("delta").load(duong_dan)
    ma_dau = goc.select(F.min("patient_id")).first()[0]
    (goc.withColumn("weight_kg", F.when(F.col("patient_id") == ma_dau, F.lit(999.0)).otherwise(F.col("weight_kg")))
     .write.format("delta").mode("overwrite").save(duong_dan))
    with im_lang(), pv_khach.pipeline_run("pipeline_service", "đánh giá: bảng bị ghi ngoài pipeline", mt.db) as run_id:
        ai_df = build_ai_ready.main(mt.db, mt.std, mt.ai, spark)
    chan_ghi_ngoai = ai_df is None and any(v["error_type"] == "PROVENANCE_UNVERIFIED"
                                           for v in get_violations(mt.db, run_id=run_id))

    # Chạy lại pipeline -> phiên bản mới; phiên bản cũ vẫn kiểm tra được nhờ time travel
    mt.chay(spark, "đánh giá: khôi phục")
    time_travel = provenance.verify_version(phien_ban["id"], mt.db)["ok"]

    # Sửa một file raw SAU khi đã nạp -> verify_version phải chỉ ra đúng file đó
    lo = lo_enc[0]
    file_raw = provenance.from_catalog_path(lo["source_file"])
    with lake.open(file_raw, "rb") as f:
        noi_dung = f.read()
    with lake.open(file_raw, "wb") as f:
        f.write(noi_dung + b"\n")
    kiem_tra_sau = provenance.verify_version(phien_ban["id"], mt.db)
    chi_ra_file = any(lo["source_file"] in v for v in kiem_tra_sau["van_de"])

    tom_tat = {
        "so_lo_nguon_cua_ai_ready": len(lo_nguon),
        "so_vien_nguon": len({b["hospital"] for b in lo_nguon}),
        "checksum_khop_het": all(k["ok"] for k in kiem_theo_bang.values()),
        "theo_bang": {b: {"so_lo_nguon": len(lo_theo_bang[b]),
                          "so_vien_nguon": len({x["hospital"] for x in lo_theo_bang[b]}),
                          "so_ma_kiem_tra_da_kiem": kiem_theo_bang[b]["da_kiem"],
                          "checksum_khop_het": kiem_theo_bang[b]["ok"]} for b in BANG_AI},
        "truy_mot_dong_ve_lo_goc": truy_dong,
        "truy_duoc_dong_ve_lo_goc": bool(lo_khop) and kiem_enc["ok"],
        "chan_bang_ghi_ngoai_pipeline": chan_ghi_ngoai,
        "kiem_tra_phien_ban_cu_bang_time_travel": time_travel,
        "phat_hien_file_raw_bi_sua_sau_khi_nap": chi_ra_file,
    }
    print(pd.Series(tom_tat).to_string())
    return tom_tat


def main(argv=None):
    parser = argparse.ArgumentParser(description="Đánh giá hệ thống governance trên dữ liệu thật")
    parser.add_argument("--out", help="thư mục ghi kết quả (CSV + tong_hop.json)")
    parser.add_argument("--nhanh", action="store_true", help="bỏ phép đo theo số core, có / không OpenLineage")
    parser.add_argument("--theo-so-vien", action="store_true", help="thêm phép đo theo số bệnh viện (E3)")
    parser.add_argument("--api-rieng", metavar="PG_URL",
                        help="governance-api chạy thành tiến trình riêng trên database PostgreSQL mới tạo từ PG_URL "
                             "(vd. postgresql://gov:gov@localhost:5432/postgres); OpenLineage gửi qua http")
    args = parser.parse_args(argv)

    if os.environ.get("GOVERNANCE_API_URL") and not args.api_rieng:
        print("run_eval.py tự dựng governance-api trên DB tạm (trong tiến trình, hoặc tiến trình riêng với --api-rieng);"
              " bỏ GOVERNANCE_API_URL rồi chạy lại.")
        return 2
    if not danh_sach_vien(STAGING_DIR):
        tieu_de("Chưa có data/02_staging -> tách mọi bệnh viện từ data/01_landing")
        split_hospitals.main()
    if any(not os.path.isdir(os.path.join(STAGING_DIR, f"hospital_{ma}"))
           for nguon in load_sources() if nguon["hospitals"] != "default" for ma in nguon["hospitals"]):
        tieu_de("Chuyển các nguồn khác chuẩn về schema chuẩn (pipeline/source_adapters.py)")
        source_adapters.main()

    # Sự kiện OpenLineage của lần đánh giá ghi vào thư mục tạm (không vào .lineage/ cạnh metadata.db thật)
    thu_muc_ol = None
    if not os.environ.get("OPENLINEAGE_DIR"):
        thu_muc_ol = tempfile.mkdtemp(prefix="danh_gia_openlineage_")
        os.environ["OPENLINEAGE_DIR"] = thu_muc_ol
    bat_dau_tat_ca = time.perf_counter()
    with tempfile.TemporaryDirectory(prefix="danh_gia_governance_") as tam:
        mt = MoiTruong(tam, pg_goc=args.api_rieng)      # với --api-rieng: đặt GOVERNANCE_API_URL trước khi tạo Spark
        try:
            spark = get_spark("danh-gia")
            che_do = {"api": f"tiến trình riêng ({mt.api.url}), PostgreSQL" if mt.api else "trong tiến trình, SQLite",
                      "openlineage_transport": spark.sparkContext.getConf().get("spark.openlineage.transport.type",
                                                                                "tắt"),
                      "spark_master": spark.sparkContext.master}
            print("Chế độ:", che_do)
            e1, sach = danh_gia_du_lieu_that(spark, mt)
            bang_loi, tom_tat_loi = danh_gia_loi(spark, mt, sach)
            bang_loi_pipeline, tom_tat_loi_pipeline = danh_gia_loi_pipeline(spark, mt)
            bang_lineage, bang_doi_cong_thuc, tom_tat_lineage = danh_gia_lineage_tu_dong(spark, mt)
            e3, bang_core, bang_vien = danh_gia_hieu_nang(spark, mt, args.nhanh, args.api_rieng, args.theo_so_vien)
            spark = get_spark("danh-gia")
            bang_quyen, tom_tat_quyen = danh_gia_phan_quyen(mt, inject_errors.xep_hang_vien(mt.raw)[1])
            bang_audit, tom_tat_audit = danh_gia_audit(mt)
            tom_tat_prov = danh_gia_provenance(spark, mt)
        finally:
            stop_spark()
            mt.don_dep()
    che_do["tong_thoi_gian_danh_gia_giay"] = round(time.perf_counter() - bat_dau_tat_ca, 1)

    if thu_muc_ol:
        shutil.rmtree(thu_muc_ol, ignore_errors=True)
        os.environ.pop("OPENLINEAGE_DIR", None)

    tong_hop = {"che_do": che_do, "E1_du_lieu_that": e1, "E2_loi": {**tom_tat_loi,
                                                                      "chi_tiet": bang_loi.to_dict("records")},
                "E3_hieu_nang": {**e3, "theo_so_core": bang_core.to_dict("records"),
                                 "theo_so_vien": bang_vien.to_dict("records")},
                "E4_phan_quyen": {**tom_tat_quyen, "ma_tran": bang_quyen.to_dict("records")}, "E5_audit": tom_tat_audit, "E6_provenance": tom_tat_prov,
                "E7_loi_pipeline": tom_tat_loi_pipeline, "E8_lineage_tu_dong": tom_tat_lineage}
    tieu_de("TỔNG HỢP")
    print(json.dumps(tong_hop, ensure_ascii=False, indent=2, default=str))

    if args.out:
        os.makedirs(args.out, exist_ok=True)
        bang_loi.to_csv(os.path.join(args.out, "e2_loi.csv"), index=False)
        bang_loi_pipeline.to_csv(os.path.join(args.out, "e7_loi_pipeline.csv"), index=False)
        if not bang_doi_cong_thuc.empty:
            bang_lineage.to_csv(os.path.join(args.out, "e8_lineage_so_voi_viet_tay.csv"), index=False)
            bang_doi_cong_thuc.to_csv(os.path.join(args.out, "e8_doi_cong_thuc.csv"), index=False)
        if not bang_core.empty:
            bang_core.to_csv(os.path.join(args.out, "e3_theo_so_core.csv"), index=False)
            bang_vien.to_csv(os.path.join(args.out, "e3_theo_so_vien.csv"), index=False)
        bang_quyen.to_csv(os.path.join(args.out, "e4_phan_quyen.csv"), index=False)
        bang_audit.to_csv(os.path.join(args.out, "e5_audit.csv"), index=False)
        with open(os.path.join(args.out, "tong_hop.json"), "w", encoding="utf-8") as f:
            json.dump(tong_hop, f, ensure_ascii=False, indent=2, default=str)
        print(f"\nĐã ghi kết quả vào {os.path.abspath(args.out)}")

    so_o_quyen = len(bang_quyen)
    dat = (tom_tat_loi["phat_hien"] == f"{len(KY_VONG_LOI)}/{len(KY_VONG_LOI)}"
           and tom_tat_loi["chan_dung_lo"] == f"{len(KY_VONG_LOI)}/{len(KY_VONG_LOI)}"
           and tom_tat_loi["dong_nhiem_ban_co_governance"] == 0
           and tom_tat_quyen["dung_ky_vong"] == f"{so_o_quyen}/{so_o_quyen}"
           and all(tom_tat_quyen[k] for k in ("vien_ghi_vien_khac_bi_tu_choi", "nguoi_la_bi_tu_choi",
                                              "ten_vai_tro_bi_tu_choi", "read_table_nem_AccessDenied",
                                              "an_patient_id_voi_analyst", "ky_su_thay_patient_id"))
           and tom_tat_audit["phat_hien"] == f"{len(bang_audit)}/{len(bang_audit)}"
           and tom_tat_loi_pipeline["phat_hien"] == f"{len(inject_errors.LOI_PIPELINE)}/{len(inject_errors.LOI_PIPELINE)}"
           and tom_tat_loi_pipeline["dong_nhiem_ban_co_bo_phat_hien"] == 0 and tom_tat_loi_pipeline["khoi_phuc_sach"]
           and (not tom_tat_lineage["openlineage"]
                or (tom_tat_lineage["doi_cong_thuc_phat_hien"]
                    == f"{len(inject_errors.DOI_CONG_THUC)}/{len(inject_errors.DOI_CONG_THUC)}"
                    and tom_tat_lineage["sua_code_ban_do_tro_ve"] and tom_tat_lineage["lan_dung_du_phong"] == 0))
           and all(tom_tat_prov[k] for k in ("checksum_khop_het", "chan_bang_ghi_ngoai_pipeline",
                                            "kiem_tra_phien_ban_cu_bang_time_travel",
                                            "phat_hien_file_raw_bi_sua_sau_khi_nap")))
    print("\n" + ("✅ ĐÁNH GIÁ ĐẠT mọi kỳ vọng" if dat else "❌ CÓ KỲ VỌNG CHƯA ĐẠT, xem các bảng ở trên"))
    return 0 if dat else 1


if __name__ == "__main__":
    sys.exit(main())

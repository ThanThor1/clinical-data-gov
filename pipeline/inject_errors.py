"""
Gây lỗi giả lập cho đợt 3 (thư mục thời điểm *20-00-00) của một bệnh viện, để thử hệ thống governance.

Mỗi loại lỗi mặc định gây cho viện theo THỨ HẠNG số bệnh nhân (hạng 1 = đông nhất):
    doi_ten        : hạng 2  - đổi tên cột admissionweight -> weight
    doi_kieu       : hạng 1  - cân nặng thành chuỗi có đơn vị ("70.5 kg")
    xoa_cot        : hạng 3  - xóa cột gender
    nhip_tim_500   : hạng 1  - 5% dòng sinh hiệu có nhịp tim = 500
    thieu_can_nang : hạng 2  - xóa trắng 50% cân nặng
    glucose_mmol   : hạng 1  - glucose gửi theo mmol/L thay vì mg/dL (chia 18): giá trị vẫn hợp lệ từng dòng nên
                               gate1 / gate2 cho qua, chỉ gate3 (AI readiness, so phân phối giữa các lô) chặn
Với eICU demo: hạng 1, 2, 3 là viện 146, 123, 157 (157 và 171 cùng 25 bệnh nhân, mã nhỏ xếp trước);
với dữ liệu giả: A, B, C.

Chạy:
    python -m pipeline.inject_errors --loi doi_ten                # viện hạng 2
    python -m pipeline.inject_errors --loi doi_ten --vien 264     # chỉ định viện
    python -m pipeline.inject_errors --loi glucose_mmol           # sai đơn vị đo, chỉ gate3 bắt được
    python -m pipeline.inject_errors --sua-lai --vien 123         # khôi phục đợt 3 từ bản sao lưu

Lỗi do PIPELINE (code biến đổi sai, dữ liệu nguồn vẫn đúng) - bật bằng biến môi trường cho một lần chạy:
    PIPELINE_LOI_GIA_LAP=can_nang_pound   python -m pipeline.standardize
    PIPELINE_LOI_GIA_LAP=dao_nhan_ra_vien python -m pipeline.build_ai_ready
Phiên bản code của lần chạy có thêm '+loi.<tên>' (governance/provenance.get_code_version).
"""

import os
import argparse
import sys
from contextlib import contextmanager

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import lake  # noqa: E402

RAW_DIR = lake.tier_dir("raw")                              # trên MinIO (mặc định)
BACKUP_DIR = lake.join(lake.lake_root(), "_backup_inject")


def doc_csv(duong_dan, **kwargs):
    """Đọc file CSV ở đường dẫn local hoặc s3://."""
    with lake.open(duong_dan, "rb") as f:
        return pd.read_csv(f, **kwargs)


def ghi_csv(df, duong_dan):
    """Ghi DataFrame ra file CSV ở đường dẫn local hoặc s3:// (ghi đè)."""
    with lake.open(duong_dan, "w", newline="", encoding="utf-8") as f:
        df.to_csv(f, index=False)

# Cố định hạt giống ngẫu nhiên: chạy lại vẫn hỏng đúng những dòng đó (kết quả đánh giá lặp lại được)
HAT_GIONG = 42

# glucose_mmol: các tên xét nghiệm glucose của eICU và hệ số đổi mg/dL -> mmol/L
TEN_GLUCOSE = ("glucose", "bedside glucose")
MG_DL_MOI_MMOL_L = 18.016

# Lỗi pipeline giả lập: cả hai đều cho ra dữ liệu ĐÚNG hợp đồng nhưng SAI nghĩa (cổng hợp đồng không bắt được)
BIEN_LOI_PIPELINE = "PIPELINE_LOI_GIA_LAP"
LOI_PIPELINE = {
    "can_nang_pound": ("standardized_patients", "standardize đổi cân nặng sang pound (x2,20462) mà vẫn ghi vào weight_kg"),
    "dao_nhan_ra_vien": ("ai_ready_encounters",
                         "build_encounters đảo trạng thái ra viện: Expired <-> Alive (cột hospitaldischargestatus)"),
}
# Đổi CÔNG THỨC (cũng bật bằng PIPELINE_LOI_GIA_LAP) nhưng số liệu vẫn trông bình thường: bộ phát hiện lệch đầu ra
# (governance/pipeline_drift.py) khó bắt; lineage tự động (OpenLineage) phải thấy cạnh đổi -> LINEAGE_CHANGED.
# Tách riêng khỏi LOI_PIPELINE vì thực nghiệm E1, E2 đo bộ phát hiện lệch trên LOI_PIPELINE; E3 dùng danh sách này.
DOI_CONG_THUC = {
    "bmi_bo_chieu_cao": ("ai_ready_encounters",
                         "build_ai_ready tính BMI không dùng chiều cao (cân nặng / 1,70^2): cạnh height_cm -> bmi biến mất"),
}


def loi_pipeline() -> str:
    """Lỗi pipeline giả lập đang bật ('' nếu không có)."""
    return os.environ.get(BIEN_LOI_PIPELINE, "")


@contextmanager
def gay_loi_pipeline(loai):
    """Bật lỗi pipeline `loai` (một khóa của LOI_PIPELINE hoặc DOI_CONG_THUC) trong khối with, ra khỏi khối thì tắt."""
    if loai not in LOI_PIPELINE and loai not in DOI_CONG_THUC:
        raise ValueError(f"Lỗi pipeline '{loai}' không hợp lệ, chỉ nhận {sorted({**LOI_PIPELINE, **DOI_CONG_THUC})}")
    cu = os.environ.get(BIEN_LOI_PIPELINE)
    os.environ[BIEN_LOI_PIPELINE] = loai
    try:
        yield
    finally:
        if cu is None:
            os.environ.pop(BIEN_LOI_PIPELINE, None)
        else:
            os.environ[BIEN_LOI_PIPELINE] = cu


def get_batch_3_dir(hospital, raw_dir=None):
    """Tìm thư mục đợt 3 (chứa 20-00-00) của viện"""
    hospital_dir = lake.join(raw_dir or RAW_DIR, f"hospital_{hospital}")
    if not lake.isdir(hospital_dir):
        return None
    for folder in lake.listdir(hospital_dir):
        if "20-00-00" in folder:
            return lake.join(hospital_dir, folder)
    return None


def backup_batch_3(hospital, batch_dir, backup_dir=None):
    """Sao lưu đợt 3 trước khi làm hỏng"""
    backup_hosp_dir = lake.join(backup_dir or BACKUP_DIR, f"hospital_{hospital}")
    lake.makedirs(backup_hosp_dir)

    # Chỉ copy các file .csv
    for file in lake.listdir(batch_dir):
        if file.endswith(".csv"):
            src = lake.join(batch_dir, file)
            dst = lake.join(backup_hosp_dir, file)
            if not lake.exists(dst):  # Chỉ backup 1 lần duy nhất
                lake.copy(src, dst)
                print(f"Đã backup: {file}")


# Lỗi dữ liệu -> tệp bị làm hỏng
TEP_CUA_LOI = {"doi_ten": "patient.csv", "doi_kieu": "patient.csv", "xoa_cot": "patient.csv",
               "nhip_tim_500": "vitalPeriodic.csv", "thieu_can_nang": "patient.csv", "glucose_mmol": "lab.csv"}


def lam_hong(error_type, tep, hat_giong=HAT_GIONG):
    """
    Làm hỏng dữ liệu của MỘT đợt gửi, trên bộ nhớ: `tep` là {tên tệp: DataFrame} (patient.csv, lab.csv,
    vitalPeriodic.csv, ...), sửa tại chỗ. Trả về mô tả lỗi đã gây; None nếu đợt không có tệp / cột để gây lỗi.
    Dùng chung cho inject_errors (đợt 3 trên kho) và bộ giả lập bệnh viện (simulator/benh_vien.py).
    """
    ten_tep = TEP_CUA_LOI.get(error_type)
    if ten_tep is None:
        raise ValueError(f"Lỗi '{error_type}' không hợp lệ, chỉ nhận {sorted(TEP_CUA_LOI)}")
    df = tep.get(ten_tep)
    if df is None or df.empty:
        return None

    if error_type == "doi_ten":
        # admissionweight -> weight
        if "admissionweight" not in df.columns:
            return None
        tep[ten_tep] = df.rename(columns={"admissionweight": "weight"})
        return "Đã đổi tên cột admissionweight -> weight"

    if error_type == "doi_kieu":
        # admissionweight từ số -> chuỗi có đơn vị ("70.5 kg")
        # Lưu ý: chỉ astype(str) là KHÔNG đủ với pandas 3 - ô trống vẫn là NaN, ghi ra CSV
        # vẫn là "70.5" nên đọc lại thành số như cũ, lỗi biến mất.
        if "admissionweight" not in df.columns:
            return None
        df["admissionweight"] = df["admissionweight"].map(lambda x: f"{x} kg" if pd.notna(x) else "")
        return "Đã đổi kiểu cột admissionweight -> chuỗi (ví dụ '70.5 kg')"

    if error_type == "xoa_cot":
        if "gender" not in df.columns:
            return None
        tep[ten_tep] = df.drop(columns=["gender"])
        return "Đã xóa cột gender"

    if error_type == "nhip_tim_500":
        # gán 500 cho 5% số dòng (ít nhất 1 dòng), chọn ngẫu nhiên
        so_dong_hong = max(1, int(len(df) * 0.05))
        df.loc[df.sample(n=so_dong_hong, random_state=hat_giong).index, "heartrate"] = 500
        return f"Đã gán nhịp tim 500 cho {so_dong_hong}/{len(df)} dòng"

    if error_type == "thieu_can_nang":
        # xóa trắng 50% admissionweight
        if "admissionweight" not in df.columns:
            return None
        so_dong_trong = max(1, int(len(df) * 0.5))
        df.loc[df.sample(n=so_dong_trong, random_state=hat_giong).index, "admissionweight"] = pd.NA
        return f"Đã xóa trắng {so_dong_trong}/{len(df)} dòng admissionweight"

    # glucose_mmol: viện đổi máy xét nghiệm, gửi glucose theo mmol/L (mg/dL / 18,016) mà không đổi tên / đơn vị
    la_glucose = df["labname"].astype(str).str.strip().str.lower().isin(TEN_GLUCOSE)
    if not la_glucose.any():
        return None
    df.loc[la_glucose, "labresult"] = (pd.to_numeric(df.loc[la_glucose, "labresult"], errors="coerce")
                                       / MG_DL_MOI_MMOL_L).round(1)
    return f"Đã đổi {int(la_glucose.sum())} kết quả glucose sang mmol/L"


def _bao_gui_lai(hospital, raw_dir, db_path):
    """Viện (giả lập) gửi lại đợt 3: báo nền tảng tệp đã đổi, nếu không pipeline bỏ qua tệp (UNSUBMITTED_RAW_FILE)."""
    from governance_client.tiep_nhan import bao_tep_nen_tang

    bao_tep_nen_tang(raw_dir or RAW_DIR, vien=hospital, db_path=db_path)


def inject_error(error_type, hospital, raw_dir=None, backup_dir=None, db_path=None):
    if error_type not in TEP_CUA_LOI:
        print("Lỗi không hợp lệ!")
        return
    batch_dir = get_batch_3_dir(hospital, raw_dir)
    if not batch_dir:
        print(f"Không tìm thấy đợt 3 của viện {hospital}")
        return

    print(f"--- Gây lỗi '{error_type}' cho viện {hospital} (đợt 3) ---")

    # 1. Backup trước
    backup_batch_3(hospital, batch_dir, backup_dir)

    # 2. Thực hiện lỗi trên tệp tương ứng rồi ghi đè
    ten_tep = TEP_CUA_LOI[error_type]
    duong_dan = lake.join(batch_dir, ten_tep)
    if not lake.exists(duong_dan):
        print(f"Lỗi: Không có file {ten_tep} để gây lỗi '{error_type}'!")
        return
    tep = {ten_tep: doc_csv(duong_dan)}
    mo_ta = lam_hong(error_type, tep)
    if mo_ta is None:
        print(f"Đợt 3 của viện {hospital} không có dữ liệu để gây lỗi '{error_type}'")
        return
    ghi_csv(tep[ten_tep], duong_dan)
    _bao_gui_lai(hospital, raw_dir, db_path)
    print(mo_ta)


def sua_lai(hospital, raw_dir=None, backup_dir=None, db_path=None):
    """Khôi phục đợt 3 từ backup"""
    batch_dir = get_batch_3_dir(hospital, raw_dir)
    backup_hosp_dir = lake.join(backup_dir or BACKUP_DIR, f"hospital_{hospital}")

    if not batch_dir or not lake.isdir(backup_hosp_dir):
        print(f"Không có bản backup hoặc không tìm thấy đợt 3 cho viện {hospital}")
        return

    print(f"--- Khôi phục (sửa lại) đợt 3 cho viện {hospital} ---")
    for file in lake.listdir(backup_hosp_dir):
        if file.endswith(".csv"):
            src = lake.join(backup_hosp_dir, file)
            dst = lake.join(batch_dir, file)
            lake.copy(src, dst)
            print(f"Đã khôi phục: {file}")
    _bao_gui_lai(hospital, raw_dir, db_path)


# Mỗi loại lỗi gây cho viện có thứ hạng (theo số bệnh nhân) cố định
MAPPING_HANG = {
    "doi_ten": 2,
    "doi_kieu": 1,
    "xoa_cot": 3,
    "nhip_tim_500": 1,
    "thieu_can_nang": 2,
    "glucose_mmol": 1,
}


def xep_hang_vien(raw_dir=None):
    """
    Mã các viện của nguồn MẶC ĐỊNH (eICU) trong tầng raw, đông bệnh nhân trước (cùng số bệnh nhân thì mã nhỏ
    trước). Nguồn khác (ví dụ Challenge 2012, 4.000 lượt nằm ICU) không xếp hạng, để lỗi giả lập luôn rơi vào
    đúng các viện eICU như mô tả ở đầu file.
    """
    from governance_client.hop_dong import is_default_source

    so_benh_nhan = {}
    for thu_muc in lake.glob(lake.join(raw_dir or RAW_DIR, "hospital_*")):
        ma = lake.basename(thu_muc)[len("hospital_"):]
        if not is_default_source(ma):
            continue
        so_benh_nhan[ma] = sum(len(doc_csv(f, usecols=[0]))
                               for f in lake.glob(lake.join(thu_muc, "*", "patient.csv")))
    return sorted(so_benh_nhan, key=lambda m: (-so_benh_nhan[m], int(m) if m.isdigit() else 0, m))


def gay_loi(error_type, raw_dir=None, backup_dir=None, vien=None, db_path=None):
    """Gây lỗi `error_type` cho đợt 3 của viện `vien` (mặc định theo MAPPING_HANG). Trả về mã viện."""
    if vien is None:
        vien = xep_hang_vien(raw_dir)[MAPPING_HANG[error_type] - 1]
    inject_error(error_type, vien, raw_dir, backup_dir, db_path)
    return vien


def main(argv=None):
    parser = argparse.ArgumentParser(description="Gây lỗi giả lập cho đợt 3")
    parser.add_argument("--loi", type=str, choices=list(MAPPING_HANG), help="Loại lỗi muốn gây ra")
    parser.add_argument("--sua-lai", action="store_true", help="Khôi phục đợt 3 từ backup")
    parser.add_argument("--vien", type=str, help="Mã viện (ví dụ 123); với --loi thì bỏ trống = theo thứ hạng")

    args = parser.parse_args(argv)

    if args.sua_lai:
        if not args.vien:
            print("Vui lòng nhập --vien <mã viện> khi dùng --sua-lai")
        else:
            sua_lai(args.vien)
    elif args.loi:
        gay_loi(args.loi, vien=args.vien)
    else:
        print("Vui lòng truyền --loi <ten_loi> hoặc --sua-lai --vien <mã viện>")


if __name__ == "__main__":
    main()

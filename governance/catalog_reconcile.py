"""
Đối chiếu danh mục dữ liệu (bảng datasets của metadata.db) với kho lưu trữ thật (đĩa local hoặc bucket MinIO).

Catalog chỉ biết những gì pipeline đăng ký. Dữ liệu được chép thẳng vào kho (bỏ qua pipeline.ingest_raw), hay bảng
do ai đó ghi tay, sẽ nằm ngoài mọi cổng kiểm tra, lineage và phân quyền -> "dữ liệu tối". Nguyên tắc: mọi mục trong kho
không khớp catalog đều bị báo, dù là loại nào; chỉ bỏ qua TEP_HE_THONG và thư mục rỗng. Quét ba tầng:

  raw          : <raw>/hospital_<mã>/<đợt>/<loại>.csv -> bảng raw_<loại>_hospital_<mã> phải có trong catalog. Tệp không
                 theo mẫu này (sai tên, sai cấp, ngoài hospital_*) -> một cảnh báo cho mỗi thư mục ngay dưới tầng
  standardized : mỗi thư mục / tệp ngay dưới <standardized>/ phải có trong catalog (theo đường dẫn hoặc tên + tầng),
                 không phân biệt Delta, Parquet, CSV..., kể cả tên bắt đầu bằng "_" hoặc "."
  ai_ready     : như trên với <ai_ready>/

Thiếu -> vi phạm WARNING UNREGISTERED_DATASET (không chặn: dữ liệu chưa đăng ký thì pipeline không đọc tới).

Chạy: python -m governance.catalog_reconcile
"""

import os
import sys
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lake
from catalog_access.data_access import to_catalog_path
from catalog_access.init_db import get_db_connection
from governance.violation_engine import report_violation

# Tệp không phải dữ liệu, được phép có trong kho:
TEP_HE_THONG = (".gitkeep",      # repo dùng để giữ thư mục tầng rỗng trong git (data/raw, data/standardized, data/ai_ready)
                ".DS_Store")     # macOS tự tạo khi mở thư mục bằng Finder (kho trên đĩa local)


def _da_dang_ky(db_path: Optional[str]) -> tuple[set, set]:
    """(tập (tên, tầng), tập đường dẫn catalog) của mọi bảng đã đăng ký."""
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute("SELECT name, tier, COALESCE(file_path, '') AS file_path FROM datasets").fetchall()
    finally:
        conn.close()
    return {(d["name"], d["tier"]) for d in dong}, {d["file_path"] for d in dong if d["file_path"]}


def _tep_du_lieu(thu_muc: str) -> list:
    """Đường dẫn tương đối của mọi tệp dưới thu_muc, trừ tệp hệ thống (và mục "thư mục rỗng" của S3: tên kết thúc bằng "/")."""
    return [t for t in lake.walk_files(thu_muc) if t.rsplit("/", 1)[-1] not in ("", *TEP_HE_THONG)]


def quet_raw(raw_dir: str) -> dict:
    """
    {tên: (thư mục, số tệp)} của mọi tệp trong tầng raw (không đọc nội dung). Tên là bảng raw_<loại>_hospital_<mã> với tệp
    đúng mẫu hospital_<mã>/<đợt>/<loại>.csv; mọi tệp khác gộp theo thư mục ngay dưới tầng ("raw": tệp nằm thẳng ở tầng).
    """
    from pipeline.ingest_raw import FILE_THEO_LOAI

    loai_theo_file = {ten: loai for loai, ten in FILE_THEO_LOAI.items()}
    tim_thay: dict = {}
    for tep in _tep_du_lieu(raw_dir):
        phan = tep.split("/")
        thu_muc = lake.join(raw_dir, phan[0]) if len(phan) > 1 else raw_dir
        if len(phan) == 3 and phan[0].startswith("hospital_") and phan[2] in loai_theo_file:
            ten = f"raw_{loai_theo_file[phan[2]]}_{phan[0]}"
        else:
            ten = phan[0] if len(phan) > 1 else "raw"
        tim_thay[ten] = (thu_muc, tim_thay.get(ten, (thu_muc, 0))[1] + 1)
    return tim_thay


def find_unregistered(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                      ai_dir: Optional[str] = None) -> list[dict]:
    """Danh sách {tier, table, path, so_file} có trong kho mà không có trong catalog."""
    ten_tang, duong_dan = _da_dang_ky(db_path)
    thieu = [{"tier": "raw", "table": ten, "path": duong, "so_file": so_file}
             for ten, (duong, so_file) in quet_raw(raw_dir or lake.tier_dir("raw")).items() if (ten, "raw") not in ten_tang]
    for tang, thu_muc in (("standardized", std_dir or lake.tier_dir("standardized")),
                          ("ai_ready", ai_dir or lake.tier_dir("ai_ready"))):
        for ten in sorted(lake.listdir(thu_muc)):
            duong = lake.join(thu_muc, ten)
            if ten in TEP_HE_THONG or to_catalog_path(duong) in duong_dan or (ten, tang) in ten_tang:
                continue
            so_file = 1 if lake.isfile(duong) else len(_tep_du_lieu(duong))
            if so_file:                                                # thư mục rỗng: không có dữ liệu để báo
                thieu.append({"tier": tang, "table": ten, "path": duong, "so_file": so_file})
    return thieu


def reconcile_catalog(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                      ai_dir: Optional[str] = None) -> list[dict]:
    """Quét kho, ghi WARNING UNREGISTERED_DATASET cho mỗi mục chưa đăng ký (một lần mỗi lần chạy). Trả về danh sách."""
    thieu = find_unregistered(db_path, raw_dir, std_dir, ai_dir)
    for muc in thieu:
        so_file = f" ({muc['so_file']} file)" if muc["so_file"] else ""
        report_violation("UNREGISTERED_DATASET", "WARNING", muc["table"],
                         f"tầng {muc['tier']}: {to_catalog_path(muc['path'])}{so_file} có trong kho nhưng không có "
                         "trong catalog (không qua pipeline đăng ký, nằm ngoài cổng kiểm tra / lineage / phân quyền)",
                         blocked=False, key=f"chua_dang_ky:{muc['tier']}", mot_lan_moi_lan_chay=True, db_path=db_path)
    return thieu


if __name__ == "__main__":
    ket_qua = reconcile_catalog()
    print(f"{len(ket_qua)} mục trong kho chưa đăng ký catalog")
    for m in ket_qua:
        print(f"  - [{m['tier']}] {m['table']}: {to_catalog_path(m['path'])}")

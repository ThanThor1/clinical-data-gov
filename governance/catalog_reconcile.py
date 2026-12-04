"""
Đối chiếu danh mục dữ liệu (bảng datasets của metadata.db) với kho lưu trữ thật (đĩa local hoặc bucket MinIO).

Catalog chỉ biết những gì pipeline đăng ký. Dữ liệu được chép thẳng vào kho (bỏ qua pipeline.ingest_raw), hay bảng
Delta do ai đó ghi tay, sẽ nằm ngoài mọi cổng kiểm tra, lineage và phân quyền -> "dữ liệu tối". Quét ba tầng:

  raw          : <raw>/hospital_<mã>/<đợt>/<loại>.csv -> bảng raw_<loại>_hospital_<mã> phải có trong catalog
  standardized : mỗi bảng Delta trong <standardized>/ phải có trong catalog (theo đường dẫn hoặc tên + tầng)
  ai_ready     : như trên với <ai_ready>/

Thiếu -> vi phạm WARNING UNREGISTERED_DATASET (không chặn: dữ liệu chưa đăng ký thì pipeline không đọc tới).

Chạy: python -m governance.catalog_reconcile
"""

import os
import sys
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import lake
from catalog_access.data_access import is_delta_table, to_catalog_path
from catalog_access.init_db import get_db_connection
from governance.violation_engine import report_violation


def _da_dang_ky(db_path: Optional[str]) -> tuple[set, set]:
    """(tập (tên, tầng), tập đường dẫn catalog) của mọi bảng đã đăng ký."""
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute("SELECT name, tier, COALESCE(file_path, '') AS file_path FROM datasets").fetchall()
    finally:
        conn.close()
    return {(d["name"], d["tier"]) for d in dong}, {d["file_path"] for d in dong if d["file_path"]}


def quet_raw(raw_dir: str) -> dict:
    """{tên bảng raw: [đường dẫn file]} tìm thấy trong tầng raw (không đọc nội dung file)."""
    from pipeline.ingest_raw import FILE_THEO_LOAI

    loai_theo_file = {ten: loai for loai, ten in FILE_THEO_LOAI.items()}
    tim_thay: dict = {}
    for thu_muc_vien in sorted(lake.listdir(raw_dir)):
        if not thu_muc_vien.startswith("hospital_"):
            continue
        vien = thu_muc_vien[len("hospital_"):]
        for dot in sorted(lake.listdir(lake.join(raw_dir, thu_muc_vien))):
            for ten_file in lake.listdir(lake.join(raw_dir, thu_muc_vien, dot)):
                loai = loai_theo_file.get(ten_file)
                if loai is not None:
                    tim_thay.setdefault(f"raw_{loai}_hospital_{vien}", []).append(
                        lake.join(raw_dir, thu_muc_vien, dot, ten_file))
    return tim_thay


def quet_delta(thu_muc_tang: str) -> dict:
    """{tên thư mục: đường dẫn} của các bảng Delta nằm ngay dưới thư mục tầng."""
    return {ten: lake.join(thu_muc_tang, ten) for ten in sorted(lake.listdir(thu_muc_tang))
            if not ten.startswith((".", "_")) and is_delta_table(lake.join(thu_muc_tang, ten))}


def find_unregistered(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                      ai_dir: Optional[str] = None) -> list[dict]:
    """Danh sách {tier, table, path, so_file} có trong kho mà không có trong catalog."""
    ten_tang, duong_dan = _da_dang_ky(db_path)
    thieu = []
    for ten, cac_file in quet_raw(raw_dir or lake.tier_dir("raw")).items():
        if (ten, "raw") not in ten_tang:
            thieu.append({"tier": "raw", "table": ten, "path": lake.dirname(lake.dirname(cac_file[0])),
                          "so_file": len(cac_file)})
    for tang, thu_muc in (("standardized", std_dir or lake.tier_dir("standardized")),
                          ("ai_ready", ai_dir or lake.tier_dir("ai_ready"))):
        for ten, duong in quet_delta(thu_muc).items():
            if to_catalog_path(duong) not in duong_dan and (ten, tang) not in ten_tang:
                thieu.append({"tier": tang, "table": ten, "path": duong, "so_file": None})
    return thieu


def reconcile_catalog(db_path: Optional[str] = None, raw_dir: Optional[str] = None, std_dir: Optional[str] = None,
                      ai_dir: Optional[str] = None) -> list[dict]:
    """Quét kho, ghi WARNING UNREGISTERED_DATASET cho mỗi bảng chưa đăng ký (một lần mỗi lần chạy). Trả về danh sách."""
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
    print(f"{len(ket_qua)} bảng trong kho chưa đăng ký catalog")
    for m in ket_qua:
        print(f"  - [{m['tier']}] {m['table']}: {to_catalog_path(m['path'])}")

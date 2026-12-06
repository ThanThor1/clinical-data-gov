"""
Bệnh viện gửi một đợt dữ liệu lên tầng raw (phía hệ sinh thái, chạy bằng token của tài khoản benh_vien_<mã>).

    gui_dot("146", "2026-12-06_09-15-00", {"patient.csv": df_bn, "lab.csv": df_xn, "vitalPeriodic.csv": df_sh})

  1. hỏi governance-api có được GHI từng bảng raw_<loại>_hospital_<mã> không (từ chối -> AccessDenied, audit DENIED);
  2. ghi các tệp CSV vào raw/hospital_<mã>/<đợt>/ trên kho (MinIO: tài khoản chỉ được ghi tiền tố raw/);
  3. báo nền tảng danh sách tệp (đường dẫn, số dòng, SHA-256 tính từ đúng các byte đã ghi) -> catalog + audit.
Gửi lại (sửa đợt cũ): cùng `dot`, gui_lai=True - pipeline sẽ thấy checksum đổi (RAW_BATCH_MODIFIED) và kiểm lại lô.
"""

from __future__ import annotations

import hashlib
import io
from typing import Optional

import pandas as pd

import lake
from governance_client import ket_noi
from governance_client.kho import to_catalog_path

# Tên tệp trong thư mục đợt -> loại bảng raw (khớp pipeline/ingest_raw.FILE_THEO_LOAI)
LOAI_THEO_TEP = {"patient.csv": "patient", "lab.csv": "lab", "vitalPeriodic.csv": "vital", "apacheApsVar.csv": "apache"}


def _csv_bytes(df: pd.DataFrame) -> bytes:
    bo_dem = io.StringIO()
    df.to_csv(bo_dem, index=False)
    return bo_dem.getvalue().encode("utf-8")


def gui_dot(ma_vien: str, dot: str, tep: dict[str, pd.DataFrame], raw_dir: Optional[str] = None,
            gui_lai: bool = False) -> dict:
    """Gửi (hoặc gửi lại) đợt `dot` của viện `ma_vien`. Trả về kết quả của nền tảng: {"bang": [...], "so_tep"}."""
    raw_dir = raw_dir or lake.tier_dir("raw")
    ma_vien = str(ma_vien)
    for ten in tep:
        if ten not in LOAI_THEO_TEP:
            raise ValueError(f"Tệp '{ten}' không thuộc loại nào ({', '.join(LOAI_THEO_TEP)})")
        # Hỏi quyền trước khi ghi (danh tính lấy từ token: nền tảng ghi audit đúng tài khoản bệnh viện)
        ket_noi.goi("access.decide", nguoi_dung="", bang=f"raw_{LOAI_THEO_TEP[ten]}_hospital_{ma_vien}",
                    action="write")

    thu_muc = lake.join(raw_dir, f"hospital_{ma_vien}", dot)
    lake.makedirs(thu_muc)
    cac_tep = []
    for ten, df in tep.items():
        du_lieu = _csv_bytes(df)
        duong_dan = lake.join(thu_muc, ten)
        with lake.open(duong_dan, "wb") as f:
            f.write(du_lieu)
        cac_tep.append({"loai": LOAI_THEO_TEP[ten], "duong_dan": to_catalog_path(duong_dan),
                        "mau_file": to_catalog_path(lake.join(raw_dir, f"hospital_{ma_vien}", "*", ten)),
                        "so_dong": int(len(df)), "checksum": hashlib.sha256(du_lieu).hexdigest()})
    return ket_noi.goi("ingest.submit", nguoi_gui="", ma_vien=ma_vien, dot=dot, cac_tep=cac_tep, gui_lai=gui_lai)

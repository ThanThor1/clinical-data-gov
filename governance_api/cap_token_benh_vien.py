"""
Cấp token cho tài khoản các bệnh viện (benh_vien_<mã>, vai trò hospital_submitter) - việc của NỀN TẢNG, chạy nơi có
khóa ký token của governance-api (GOVERNANCE_API_SECRET / GOVERNANCE_API_KEY_FILE).

    python -m governance_api.cap_token_benh_vien --ra /credentials/benh_vien.json              # mọi viện
    python -m governance_api.cap_token_benh_vien --ra benh_vien.json --vien 146 167 --ngay 7

Tệp ra (quyền 600): {"<mã viện>": "<token>"}. Bộ giả lập bệnh viện (simulator/) chỉ được đọc tệp này: token mang
danh tính của từng viện, chỉ ghi được tầng raw / vùng landing của chính viện đó, hết hạn sau --ngay ngày.
Mặc định cấp cho mọi viện trong staging (eICU) và mọi viện sổ nguồn ghi đích danh (nguồn khác định dạng gửi tệp gốc,
không qua staging: c2012).
"""

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from catalog_access.access import TIEN_TO_TAI_KHOAN_VIEN  # noqa: E402
from governance_api.xac_thuc import tao_token  # noqa: E402


def cap_token(cac_vien, so_ngay: float = 30) -> dict:
    return {str(v): tao_token(f"{TIEN_TO_TAI_KHOAN_VIEN}{v}", int(so_ngay * 86400)) for v in cac_vien}


def main(argv=None) -> int:
    from governance.sources import SOURCES_DIR, load_sources
    from pipeline.split_snapshots import STAGING_DIR, danh_sach_vien, sap_xep_vien

    p = argparse.ArgumentParser(description="Cấp token cho tài khoản bệnh viện")
    p.add_argument("--ra", required=True, help="tệp JSON ghi token")
    p.add_argument("--vien", nargs="*", help="mã viện (mặc định: mọi viện trong staging và trong sổ nguồn)")
    p.add_argument("--staging", default=STAGING_DIR, help="thư mục staging để lấy danh sách viện")
    p.add_argument("--ngay", type=float, default=30, help="số ngày token còn hạn")
    a = p.parse_args(argv)

    cac_vien = a.vien
    if not cac_vien and danh_sach_vien(a.staging):
        trong_so = [m for n in load_sources(SOURCES_DIR) if n["hospitals"] != "default" for m in n["hospitals"]]
        cac_vien = sap_xep_vien({*danh_sach_vien(a.staging), *trong_so})
    if not cac_vien:
        print(f"Không có viện nào (staging trống: {a.staging})", file=sys.stderr)
        return 1
    os.makedirs(os.path.dirname(os.path.abspath(a.ra)), exist_ok=True)
    tam = a.ra + ".tam"
    with open(os.open(tam, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
        json.dump(cap_token(cac_vien, a.ngay), f)
    os.replace(tam, a.ra)
    print(f"Đã cấp token cho {len(cac_vien)} bệnh viện ({a.ngay:g} ngày) -> {a.ra}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

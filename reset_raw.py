"""
Đặt lại hệ thống về trạng thái CHỈ CÓ dữ liệu tầng Raw (chưa chạy Standardized / AI-ready),
để mở dashboard (`streamlit run dashboard/app.py`) và bấm "Chạy pipeline" trực tiếp trên UI.

Cách dùng:
    python reset_raw.py            # mặc định 3 bệnh viện đông bệnh nhân nhất + Challenge 2012
    python reset_raw.py --top 5    # chọn số bệnh viện eICU khác
    python reset_raw.py --all      # lấy toàn bộ 186 bệnh viện eICU + Challenge 2012
"""

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import lake  # noqa: E402
from catalog_access.init_db import DEFAULT_DB_PATH, init_database  # noqa: E402
from pipeline import ingest_raw, source_adapters, split_hospitals  # noqa: E402


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Reset hệ thống về trạng thái chỉ có dữ liệu Raw")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--top", type=int, default=3, help="Số bệnh viện eICU đông bệnh nhân nhất (mặc định: 3)")
    group.add_argument("--all", action="store_true", help="Nạp toàn bộ 186 bệnh viện eICU")
    args = parser.parse_args(argv)
    top_k = None if args.all else args.top

    print("1. Xóa metadata.db và dữ liệu các tầng cũ...")
    for suffix in ("", "-wal", "-shm"):
        db_file = DEFAULT_DB_PATH + suffix
        if os.path.exists(db_file):
            os.remove(db_file)

    # 3 tầng + bản sao lưu lỗi giả lập nằm trên kho (MinIO hoặc data/ khi LAKE_URI=local)
    for ten in ("raw", "standardized", "ai_ready", "_backup_inject"):
        thu_muc = lake.join(lake.lake_root(), ten)
        if lake.exists(thu_muc):
            lake.rmtree(thu_muc)
    dashboard_dir = ROOT / ".dashboard"
    if dashboard_dir.exists():
        for item in dashboard_dir.rglob("*"):
            if item.is_file() or item.is_symlink():
                item.unlink()

    print("2. Khởi tạo metadata.db sạch...")
    init_database(seed_sample_data=False)
    lake.ensure_bucket()

    print(f"3. Tách dữ liệu eICU ({'toàn bộ' if top_k is None else f'top {top_k} viện'}) và Challenge 2012...")
    split_hospitals.main(top_k)
    source_adapters.main()

    print("4. Nạp dữ liệu vào tầng Raw...")
    ingest_raw.main()

    print("\nHoàn tất! Dữ liệu chỉ mới có ở tầng Raw (Standardized & AI-ready đang trống).")
    print("Tiếp theo: chạy `streamlit run dashboard/app.py` và bấm 'Chạy pipeline' trên giao diện.")


if __name__ == "__main__":
    main()

"""
Đặt lại hệ thống về trạng thái CHỈ CÓ dữ liệu bệnh viện vừa gửi: eICU ở tầng Raw, tệp gốc Challenge 2012 ở vùng landing
(pipeline chuyển đổi sang Raw ở đầu lần chạy đầu tiên); chưa chạy Standardized / AI-ready,
để mở dashboard (`streamlit run dashboard/app.py`) và bấm "Chạy pipeline" trực tiếp trên UI.

Mặc định dùng kho MinIO (`s3://lakehouse`, cần `docker compose up -d minio minio-init`);
đặt `LAKE_URI=local` nếu muốn chạy trên thư mục `data/` cục bộ mà không cần Docker.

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
from catalog_access.init_db import DEFAULT_DB_PATH, init_database, is_postgres  # noqa: E402
from governance_client import ket_noi  # noqa: E402
from pipeline import ingest_raw, split_hospitals  # noqa: E402
from simulator import tep_goc  # noqa: E402


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Reset hệ thống về trạng thái chỉ có dữ liệu Raw")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--top", type=int, default=3, help="Số bệnh viện eICU đông bệnh nhân nhất (mặc định: 3)")
    group.add_argument("--all", action="store_true", help="Nạp toàn bộ 186 bệnh viện eICU")
    args = parser.parse_args(argv)
    top_k = None if args.all else args.top

    kho_mo_ta = f"MinIO {lake.s3_endpoint()}" if lake.lake_uri() else "đĩa local"
    print(f"Kho dữ liệu: {lake.lake_root()} ({kho_mo_ta})")
    lake.ensure_bucket()

    print("1. Xóa metadata.db và dữ liệu các tầng cũ...")
    if ket_noi.la_tu_xa():
        print("   CẢNH BÁO: đang dùng governance-api ở xa; bỏ qua xóa metadata DB cục bộ.")
    elif not is_postgres():
        for suffix in ("", "-wal", "-shm"):
            db_file = DEFAULT_DB_PATH + suffix
            if os.path.exists(db_file):
                os.remove(db_file)

    # Vùng landing, 3 tầng + bản sao lưu lỗi giả lập nằm trên kho (MinIO hoặc data/ khi LAKE_URI=local). Lúc vận hành
    # không ai xóa tệp trong vùng landing; đây là lệnh đặt lại TOÀN BỘ hệ thống
    lake.rmtree(lake.landing_dir())
    for ten in ("raw", "standardized", "ai_ready", "_backup_inject"):
        thu_muc = lake.join(lake.lake_root(), ten)
        if lake.exists(thu_muc):
            lake.rmtree(thu_muc)
            if not lake.lake_uri() and ten != "_backup_inject":
                os.makedirs(thu_muc, exist_ok=True)
                (Path(thu_muc) / ".gitkeep").touch()

    dashboard_dir = Path(os.environ.get("DASHBOARD_STATE_DIR") or (ROOT / ".dashboard"))
    if dashboard_dir.exists():
        for item in dashboard_dir.rglob("*"):
            if item.is_file() or item.is_symlink():
                item.unlink()

    print("2. Khởi tạo metadata DB sạch...")
    if not ket_noi.la_tu_xa():
        init_database(seed_sample_data=False)
    print(f"   governance-api: {ket_noi.api_url() or 'trong tiến trình'} | metadata DB: {ket_noi.suc_khoe().get('db')}")

    print(f"3. Tách dữ liệu eICU ({'toàn bộ' if top_k is None else f'top {top_k} viện'}) theo bệnh viện...")
    split_hospitals.main(top_k)

    print("4. Nạp dữ liệu vào tầng Raw, gửi tệp gốc Challenge 2012 vào vùng landing...")
    ingest_raw.main()
    tep_goc.nap_demo()

    print("\nHoàn tất! Dữ liệu chỉ mới có ở tầng Raw và vùng landing (Standardized & AI-ready đang trống).")
    print("Tiếp theo: chạy `streamlit run dashboard/app.py` và bấm 'Chạy pipeline' trên giao diện.")


if __name__ == "__main__":
    main()

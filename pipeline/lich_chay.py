"""
Bộ lập lịch gọn (không cần cài thêm gì): cứ N phút kiểm tra một lần, có việc thì chạy pipeline (pipeline/run_pipeline.py).

    python -m pipeline.lich_chay                 # mặc định 15 phút một lần, chạy mãi tới khi Ctrl+C / SIGTERM
    python -m pipeline.lich_chay --moi-phut 5
    python -m pipeline.lich_chay --so-lan 1      # kiểm tra một lần rồi thoát (thử nhanh)

Trong Docker: dịch vụ "scheduler" của docker-compose.yml (profile "scheduler").
Muốn dùng cron hay Airflow thay cho bộ này: xem docs/HUONG_DAN_CHI_TIET.md mục 4.5 "Chạy định kỳ".

Mỗi lần kiểm tra chỉ đọc metadata.db và tính checksum file raw (nhẹ); Spark chỉ khởi động khi có việc và được tắt
ngay sau đó để trả RAM. Lỗi của một lần chạy được ghi lại (lần chạy FAILED trong provenance) và không làm dừng lịch.
"""

import argparse
import signal
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline import run_pipeline  # noqa: E402

_DUNG = False


def _xin_dung(*_):
    global _DUNG
    _DUNG = True
    print("Nhận tín hiệu dừng: kết thúc sau lần kiểm tra hiện tại", flush=True)


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description="Chạy pipeline định kỳ khi có dữ liệu mới")
    p.add_argument("--moi-phut", type=float, default=15, help="khoảng cách giữa hai lần kiểm tra (phút)")
    p.add_argument("--so-lan", type=int, default=0, help="số lần kiểm tra rồi thoát (0 = chạy mãi)")
    a = p.parse_args(argv)
    signal.signal(signal.SIGTERM, _xin_dung)
    signal.signal(signal.SIGINT, _xin_dung)

    lan = 0
    while not _DUNG:
        lan += 1
        print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] Kiểm tra lần {lan}", flush=True)
        try:
            run_pipeline.chay(ghi_chu="chạy theo lịch", chi_khi_co_moi=True)
        except Exception as loi:     # lần chạy đã được ghi FAILED; lịch vẫn tiếp tục
            print(f"Lần chạy lỗi: {type(loi).__name__}: {loi}", file=sys.stderr, flush=True)
        if a.so_lan and lan >= a.so_lan:
            break
        ke_tiep = datetime.now() + timedelta(minutes=a.moi_phut)
        print(f"Lần kiểm tra kế tiếp lúc {ke_tiep:%H:%M:%S}", flush=True)
        while not _DUNG and datetime.now() < ke_tiep:
            time.sleep(1)
    return 0


if __name__ == "__main__":
    sys.exit(main())

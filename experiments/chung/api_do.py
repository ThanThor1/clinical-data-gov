"""
governance-api chạy thành tiến trình riêng cho thực nghiệm: đúng ứng dụng governance_api.app, thêm bộ đo thời gian ghi sổ
kiểm toán (bọc log_event lúc chạy, không sửa mã nguồn) đọc ở GET /_tn/kiem_toan.

    python -m experiments.chung.api_do --port 18100
"""

import argparse
import contextlib
import ctypes
import signal
import sys
import threading
import time


def boc_kiem_toan() -> dict:
    """Thay log_event ở mọi module đã nạp bằng bản có đo giờ. Trả về bộ đếm {"so_lan", "giay"}."""
    import functools

    from catalog_access import audit

    goc, dem, khoa = audit.log_event, {"so_lan": 0, "giay": 0.0}, threading.Lock()

    @functools.wraps(goc)
    def do(*args, **kw):
        dau = time.perf_counter()
        try:
            return goc(*args, **kw)
        finally:
            with khoa:
                dem["so_lan"] += 1
                dem["giay"] += time.perf_counter() - dau

    for mo_dun in list(sys.modules.values()):
        if getattr(mo_dun, "log_event", None) is goc:
            mo_dun.log_event = do
    return dem


def _chet_theo_cha() -> None:
    """Linux: harness chết (kể cả kill -9) thì API nhận SIGTERM, không chạy mồ côi giữ RAM và kết nối DB."""
    with contextlib.suppress(OSError, AttributeError):
        ctypes.CDLL("libc.so.6").prctl(1, signal.SIGTERM)


def main() -> None:
    _chet_theo_cha()
    import uvicorn

    from governance_api.app import create_app

    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, required=True)
    a = p.parse_args()
    dem = boc_kiem_toan()
    app = create_app()

    @app.get("/_tn/kiem_toan")
    def kiem_toan():
        return dict(dem)

    uvicorn.run(app, host="127.0.0.1", port=a.port, log_level="warning")


if __name__ == "__main__":
    main()

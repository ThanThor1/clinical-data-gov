"""
Vận hành từ dashboard: chạy pipeline ở nền, gây / gỡ lỗi giả lập, theo dõi lần chạy đang diễn ra.

Đây là bảng điều khiển demo phía HỆ SINH THÁI dữ liệu (kho + pipeline), không phải phía nền tảng quản trị:
pipeline chạy trong tiến trình con (python -m pipeline.run_pipeline) như khi chạy từ lịch, tự nói chuyện với
governance-api bằng token dịch vụ của nó; dashboard chỉ khởi động và đọc nhật ký. Trạng thái ghi ở thư mục
DASHBOARD_STATE_DIR (mặc định .dashboard/ cạnh metadata DB cục bộ, hoặc ở gốc repo khi dùng API ở xa) để tab khác
cũng thấy tiến độ. Khóa flock của run_pipeline đảm bảo không có hai lần chạy chồng nhau.
"""

import json
import os
import subprocess
import sys
import time
from datetime import datetime
from typing import Optional

import lake
from governance_client import ket_noi
from governance_client.kho import file_checksum
from pipeline import inject_errors

GOC_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Lỗi giả lập -> (tên dễ hiểu, điều xảy ra ở viện, cổng sẽ bắt, nếu không có governance)
TINH_HUONG = {
    "doi_ten": ("Bệnh viện đổi tên cột", "Cột cân nặng `admissionweight` được gửi dưới tên `weight`.", "gate1",
                "Đọc theo tên cột: cân nặng của cả viện thành trống, không ai được báo."),
    "xoa_cot": ("Bệnh viện xóa cột", "Cột giới tính `gender` biến mất khỏi file bệnh nhân.", "gate1",
                "Đọc theo vị trí: các cột phía sau lệch sang trái, tuổi thành cân nặng..."),
    "doi_kieu": ("Sai kiểu dữ liệu", "Cân nặng ghi kèm đơn vị, ví dụ \"70.5 kg\" thay vì 70.5.", "gate1",
                 "Cân nặng không đọc được thành số, thành trống."),
    "nhip_tim_500": ("Giá trị phi lý", "5% số lần đo nhịp tim bằng 500 lần/phút.", "gate2",
                     "Nhịp tim trung bình của bệnh nhân bị kéo lên sai."),
    "thieu_can_nang": ("Thiếu quá nhiều giá trị", "Một nửa số bệnh nhân không có cân nặng.", "gate2",
                       "Mất giá trị cân nặng của nửa viện."),
    "glucose_mmol": ("Sai đơn vị đo", "Glucose gửi theo mmol/L thay vì mg/dL (nhỏ hơn 18 lần). Từng giá trị vẫn "
                     "nằm trong khoảng hợp lệ.", "gate3",
                     "Glucose của cả viện sai 18 lần mà mọi luật kiểm tra từng dòng đều cho qua."),
}
TEN_CONG = {"gate1": "gate1 · cấu trúc lô (schema, hợp đồng)", "gate2": "gate2 · giá trị lô (Kahn)",
            "gate3": "gate3 · AI-ready (riêng tư + cả bộ dữ liệu)"}


# ---------------------------------------------------------------------------
# Tệp trạng thái (cạnh metadata.db đang dùng)
# ---------------------------------------------------------------------------

def _db_cuc_bo() -> Optional[str]:
    """Đường dẫn metadata DB cục bộ khi API chạy trong tiến trình trên một tệp SQLite; còn lại None."""
    if ket_noi.la_tu_xa():
        return None
    import catalog_access.init_db as init_db

    return None if init_db.is_postgres() else init_db.DEFAULT_DB_PATH


def _thu_muc() -> str:
    db = _db_cuc_bo()
    duong_dan = os.environ.get("DASHBOARD_STATE_DIR") or (
        os.path.join(os.path.dirname(os.path.abspath(db)), ".dashboard") if db else os.path.join(GOC_REPO, ".dashboard"))
    os.makedirs(duong_dan, exist_ok=True)
    return duong_dan


def _tep(ten: str) -> str:
    return os.path.join(_thu_muc(), ten)


def _doc_json(ten: str) -> dict:
    try:
        with open(_tep(ten), encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def _ghi_json(ten: str, du_lieu: dict) -> None:
    with open(_tep(ten), "w", encoding="utf-8") as f:
        json.dump(du_lieu, f, ensure_ascii=False)


# ---------------------------------------------------------------------------
# Chạy pipeline ở nền
# ---------------------------------------------------------------------------

_TIEN_TRINH: dict[int, subprocess.Popen] = {}       # tiến trình con do server dashboard này khởi động


def _con_song(pid: int) -> bool:
    tt = _TIEN_TRINH.get(pid)
    if tt is not None:
        return tt.poll() is None
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def chay_pipeline(ghi_chu: str, nguoi: str) -> bool:
    """Khởi động một lần chạy pipeline ở nền. False nếu đang có lần chạy do dashboard khởi động."""
    if dang_chay():
        return False
    log = _tep("pipeline.log")
    moi_truong = {**os.environ, "PYTHONUNBUFFERED": "1"}
    if not ket_noi.la_tu_xa():
        import catalog_access.init_db as init_db

        moi_truong["CLINICAL_GOV_DB"] = init_db.DEFAULT_DB_PATH      # API trong tiến trình con dùng cùng DB
    with open(log, "w", encoding="utf-8") as f:
        tt = subprocess.Popen([sys.executable, "-m", "pipeline.run_pipeline", "--ghi-chu", f"{ghi_chu} ({nguoi})"],
                              cwd=GOC_REPO, stdout=f, stderr=subprocess.STDOUT, env=moi_truong)
    _TIEN_TRINH[tt.pid] = tt
    _ghi_json("pipeline.json", {"pid": tt.pid, "bat_dau": time.time(), "ghi_chu": ghi_chu, "nguoi": nguoi})
    return True


def dang_chay() -> Optional[dict]:
    """Lần chạy do dashboard khởi động còn đang chạy: {'giay': đã chạy bao lâu, 'ghi_chu', 'nguoi'}; không -> None."""
    tt = _doc_json("pipeline.json")
    if not tt or not _con_song(tt["pid"]):
        return None
    return {**tt, "giay": int(time.time() - tt["bat_dau"])}


def nhat_ky(so_dong: int = 12) -> str:
    """Các dòng cuối của nhật ký lần chạy gần nhất do dashboard khởi động (bỏ dòng cảnh báo của Java / Spark)."""
    try:
        with open(_tep("pipeline.log"), encoding="utf-8", errors="replace") as f:
            # Chỉ giữ dòng của pipeline: bỏ log của Spark / Ivy (thụt đầu dòng, bảng '|', '::', '---', WARN, ...)
            dong = [d.rstrip() for d in f if d.strip() and not d[0].isspace()
                    and not d.startswith(("WARNING", "SLF4J", "::", "|", "---", "Using Spark", "To adjust", "Ivy",
                                          "The jars", "Setting default", "26/"))
                    and "WARN" not in d[:40] and "log4j" not in d]
    except OSError:
        return ""
    return "\n".join(dong[-so_dong:])


# ---------------------------------------------------------------------------
# Lỗi giả lập (đợt 3 của một viện eICU)
# Báo gửi lại tệp đã sửa là việc của dịch vụ (ingest.record_platform), người dùng không gọi được -> token dịch vụ, như
# tiến trình con chạy pipeline. Chỉ trang Demo (vai trò có quyền ghi) gọi các hàm này.
# ---------------------------------------------------------------------------

def gay_loi(loai: str, vien: str) -> None:
    with ket_noi.voi_token_dich_vu():
        inject_errors.gay_loi(loai, vien=vien)
    trang_thai = _doc_json("loi_gia_lap.json")
    trang_thai[vien] = {"loai": loai, "luc": datetime.now().strftime("%H:%M:%S")}
    _ghi_json("loi_gia_lap.json", trang_thai)


def go_loi(vien: str) -> None:
    with ket_noi.voi_token_dich_vu():
        inject_errors.sua_lai(vien)
    trang_thai = _doc_json("loi_gia_lap.json")
    trang_thai.pop(vien, None)
    _ghi_json("loi_gia_lap.json", trang_thai)


def loi_dang_gay() -> dict[str, str]:
    """
    Viện đang bị gây lỗi -> loại lỗi ('?' nếu gây bằng dòng lệnh). Dựa vào bản sao lưu của inject_errors: đợt 3
    trên tầng raw khác bản sao lưu nghĩa là đang có lỗi.
    """
    ghi_nho = _doc_json("loi_gia_lap.json")
    ket_qua = {}
    if not lake.isdir(inject_errors.BACKUP_DIR):
        return ket_qua
    for thu_muc in lake.glob(lake.join(inject_errors.BACKUP_DIR, "hospital_*")):
        vien = lake.basename(thu_muc)[len("hospital_"):]
        dot_3 = inject_errors.get_batch_3_dir(vien)
        if not dot_3:
            continue
        for tep in lake.listdir(thu_muc):
            dang_dung = lake.join(dot_3, tep)
            if not lake.exists(dang_dung) or file_checksum(dang_dung) != file_checksum(lake.join(thu_muc, tep)):
                ket_qua[vien] = ghi_nho.get(vien, {}).get("loai", "?")
                break
    return ket_qua


def vien_cho_loi(loai: str) -> Optional[str]:
    """Viện mặc định của một loại lỗi (theo thứ hạng số bệnh nhân, như run_demo / run_eval); None nếu tầng raw trống."""
    hang = inject_errors.xep_hang_vien()
    vi_tri = inject_errors.MAPPING_HANG[loai] - 1
    return hang[vi_tri] if len(hang) > vi_tri else None

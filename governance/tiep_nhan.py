"""
Tiếp nhận các đợt dữ liệu bệnh viện TỰ GỬI lên tầng raw (phía nền tảng).

Bệnh viện ghi tệp vào kho bằng tài khoản riêng (benh_vien_<mã>, vai trò hospital_submitter: chỉ được ghi raw của chính
viện mình), rồi báo nền tảng qua governance-api (ingest.submit) kèm DANH SÁCH TỆP (đường dẫn, số dòng, checksum) - nền
tảng không đọc nội dung tệp. Nền tảng:
  1. kiểm lại quyền ghi của tài khoản trên từng bảng raw (không tin bên gửi);
  2. ghi lại lần gửi (bảng raw_submissions: ai gửi, đợt nào, tệp nào, checksum, gửi lại hay gửi mới);
  3. đăng ký / cập nhật bảng raw trong catalog (người đăng ký = tài khoản bệnh viện);
  4. ghi sổ audit: submit:raw hoặc resubmit:raw trên "hospital_<mã>/<đợt>".
Pipeline sau đó tự phát hiện tệp mới / bị sửa (run_pipeline --chi-kiem-tra) và đưa qua các cổng như mọi lô khác.
"""

from __future__ import annotations

from typing import Optional

from catalog_access.access import AccessDenied, evaluate_access
from catalog_access.audit import log_event
from catalog_access.catalog import register_dataset
from catalog_access.init_db import get_db_connection, now_str

# Loại dữ liệu raw -> bộ phận phụ trách ở bệnh viện (như pipeline/ingest_raw.py)
OWNER_THEO_LOAI = {"patient": "Đội IT", "lab": "Khoa xét nghiệm", "vital": "Đơn vị ICU", "apache": "Khoa hồi sức"}


def _tong_so_dong(conn, ten_bang: str) -> int:
    """Số dòng hiện có của bảng raw = tổng số dòng của bản gửi mới nhất của từng tệp."""
    dong = conn.execute(
        "SELECT s.row_count FROM raw_submissions s JOIN (SELECT file_path, MAX(id) AS id FROM raw_submissions "
        "WHERE table_name = ? GROUP BY file_path) m ON m.id = s.id", (ten_bang,)).fetchall()
    return sum(int(d[0]) for d in dong)


def record_submission(nguoi_gui: str, ma_vien: str, dot: str, cac_tep: list[dict], gui_lai: bool = False,
                      db_path: Optional[str] = None) -> dict:
    """
    cac_tep: [{"loai": patient|lab|vital|apache, "duong_dan": đường dẫn catalog của tệp, "mau_file": mẫu
    raw/hospital_<mã>/*/<tệp> của bảng, "so_dong": int, "checksum": sha256}]. Trả về {"bang": [...], "so_tep"}.
    Tài khoản không được ghi một bảng -> ghi audit DENIED, AccessDenied (không ghi nhận gì).
    """
    from governance.contracts import catalog_metadata
    from governance.sources import source_of_hospital

    ma_vien = str(ma_vien)
    nhan = f"hospital_{ma_vien}/{dot}"
    hanh_dong = "resubmit:raw" if gui_lai else "submit:raw"
    for tep in cac_tep:
        ten_bang = f"raw_{tep['loai']}_hospital_{ma_vien}"
        quyet_dinh = evaluate_access(nguoi_gui, ten_bang, "write", db_path=db_path)
        if not quyet_dinh["allowed"]:
            log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="DENIED", db_path=db_path)
            raise AccessDenied(nguoi_gui, ten_bang, "write", quyet_dinh["reason"])

    nguon = source_of_hospital(ma_vien)
    luc = now_str()
    cac_bang = []
    conn = get_db_connection(db_path)
    try:
        for tep in cac_tep:
            conn.execute("INSERT INTO raw_submissions (hospital, batch, table_name, file_path, row_count, checksum, "
                         "submitted_by, resubmission, submitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         (ma_vien, dot, f"raw_{tep['loai']}_hospital_{ma_vien}", tep["duong_dan"],
                          int(tep["so_dong"]), tep["checksum"], nguoi_gui, int(bool(gui_lai)), luc))
        conn.commit()
        so_dong = {f"raw_{t['loai']}_hospital_{ma_vien}": _tong_so_dong(conn, f"raw_{t['loai']}_hospital_{ma_vien}")
                   for t in cac_tep}
    finally:
        conn.close()

    for tep in cac_tep:
        ten_bang = f"raw_{tep['loai']}_hospital_{ma_vien}"
        register_dataset(ten_bang, hospital=f"Bệnh viện {ma_vien}", tier="raw",
                         owner=f"{OWNER_THEO_LOAI.get(tep['loai'], 'Bệnh viện')} Bệnh viện {ma_vien}",
                         registered_by=nguoi_gui, db_path=db_path, file_path=tep["mau_file"],
                         row_count=so_dong[ten_bang], source_system=nguon["name"], source_format=nguon["format"],
                         **catalog_metadata(ten_bang))
        cac_bang.append(ten_bang)
    log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="SUCCESS", db_path=db_path)
    return {"bang": cac_bang, "so_tep": len(cac_tep)}


def get_submissions(limit: int = 200, hospital: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Các lần gửi gần nhất (mới nhất trước)."""
    cau, tham_so = "SELECT * FROM raw_submissions", []
    if hospital:
        cau += " WHERE hospital = ?"
        tham_so.append(str(hospital))
    conn = get_db_connection(db_path)
    try:
        return [dict(d) for d in conn.execute(cau + " ORDER BY id DESC LIMIT ?", (*tham_so, int(limit))).fetchall()]
    finally:
        conn.close()

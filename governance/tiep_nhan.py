"""
Tiếp nhận các đợt dữ liệu bệnh viện TỰ GỬI lên tầng raw (phía nền tảng).

Bệnh viện ghi tệp vào kho bằng tài khoản riêng (benh_vien_<mã>, vai trò hospital_submitter: chỉ được ghi raw của chính
viện mình), rồi báo nền tảng qua governance-api (ingest.submit) kèm DANH SÁCH TỆP (đường dẫn, số dòng, checksum) - nền
tảng không đọc nội dung tệp. Nền tảng:
  1. kiểm lại quyền ghi của tài khoản trên từng bảng raw (không tin bên gửi); loại tệp phải thuộc
     patient / lab / vital / apache, đợt đúng mẫu YYYY-MM-DD_HH-MM-SS, và đường dẫn tệp bên gửi khai phải trùng đường
     dẫn nền tảng TỰ TÍNH (<raw>/hospital_<mã>/<đợt>/<tên tệp của loại>): viện A không báo được tệp nằm ở hospital_B;
  2. ghi lại lần gửi (bảng raw_submissions: ai gửi, đợt nào, tệp nào, checksum, gửi lại hay gửi mới);
  3. đăng ký / cập nhật bảng raw trong catalog (người đăng ký = tài khoản bệnh viện);
  4. ghi sổ audit: submit:raw hoặc resubmit:raw trên "hospital_<mã>/<đợt>".
Pipeline sau đó tự phát hiện tệp mới / bị sửa (run_pipeline --chi-kiem-tra) và đưa qua các cổng như mọi lô khác.
Viện thuộc nguồn KHÁC định dạng (sổ nguồn: format khác csv_wide) không gửi vào đây mà gửi tệp gốc vào vùng landing
(governance/tiep_nhan_goc.py); pipeline chuyển đổi rồi mới đăng ký tệp raw bằng chính thao tác này.
Pipeline CHỈ xử lý tệp đã được báo gửi (cùng đường dẫn, cùng checksum với bản báo gửi mới nhất, xem latest_submissions);
dữ liệu demo do chính nền tảng nạp sẵn (pipeline/ingest_raw, pipeline/inject_errors) được ghi bằng record_platform_files.
"""

from __future__ import annotations

import re
from typing import Optional

import lake
from catalog_access.access import AccessDenied, evaluate_access, hospital_of_account
from catalog_access.audit import log_event
from catalog_access.catalog import register_dataset
from catalog_access.init_db import get_db_connection, now_str
from governance_client.kho import to_catalog_path

# Loại dữ liệu raw -> bộ phận phụ trách ở bệnh viện (như pipeline/ingest_raw.py)
OWNER_THEO_LOAI = {"patient": "Đội IT", "lab": "Khoa xét nghiệm", "vital": "Đơn vị ICU", "apache": "Khoa hồi sức"}
# Loại dữ liệu -> tên tệp trong thư mục đợt (như pipeline/ingest_raw.FILE_THEO_LOAI)
TEP_THEO_LOAI = {"patient": "patient.csv", "lab": "lab.csv", "vital": "vitalPeriodic.csv", "apache": "apacheApsVar.csv"}
MAU_DOT = re.compile(r"^\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}$")
MAU_MA_VIEN = re.compile(r"^[A-Za-z0-9_\-]+$")

# Thư mục tầng raw mà nền tảng dùng để tự tính đường dẫn tệp; None -> lake.tier_dir("raw") (cùng LAKE_URI với
# bên gửi). Test gán thư mục tạm.
GOC_RAW: Optional[str] = None


def goc_raw() -> str:
    return GOC_RAW or lake.tier_dir("raw")


def duong_dan_tep(ma_vien: str, dot: str, loai: str) -> str:
    """Đường dẫn catalog nền tảng tự tính cho tệp `loai` của đợt `dot`: <raw>/hospital_<mã>/<đợt>/<tên tệp>."""
    return to_catalog_path(lake.join(goc_raw(), f"hospital_{ma_vien}", dot, TEP_THEO_LOAI[loai]))


def mau_file_bang(ma_vien: str, loai: str) -> str:
    """Mẫu đường dẫn của bảng raw (mọi đợt): <raw>/hospital_<mã>/*/<tên tệp>."""
    return to_catalog_path(lake.join(goc_raw(), f"hospital_{ma_vien}", "*", TEP_THEO_LOAI[loai]))


def _tong_so_dong(conn, ten_bang: str) -> int:
    """Số dòng hiện có của bảng raw = tổng số dòng của bản gửi mới nhất của từng tệp."""
    dong = conn.execute(
        "SELECT s.row_count FROM raw_submissions s JOIN (SELECT file_path, MAX(id) AS id FROM raw_submissions "
        "WHERE table_name = ? GROUP BY file_path) m ON m.id = s.id", (ten_bang,)).fetchall()
    return sum(int(d[0]) for d in dong)


def record_submission(nguoi_gui: str, ma_vien: str, dot: str, cac_tep: list[dict], gui_lai: bool = False,
                      db_path: Optional[str] = None) -> dict:
    """
    cac_tep: [{"loai": patient|lab|vital|apache, "duong_dan": đường dẫn catalog của tệp, "so_dong": int,
    "checksum": sha256}]. Trả về {"bang": [...], "so_tep"}. Không tin bên gửi:
      - loại lạ, đợt sai mẫu, đường dẫn khác đường dẫn nền tảng tự tính -> ghi audit DENIED, ValueError;
      - tài khoản không được ghi một bảng -> ghi audit DENIED, AccessDenied.
    Bị từ chối thì không ghi nhận gì. Mẫu tệp của bảng trong catalog do nền tảng tính (khóa "mau_file" bên gửi
    truyền, nếu có, bị bỏ qua).
    """
    from governance.contracts import catalog_metadata
    from governance.sources import source_of_hospital

    ma_vien, dot = str(ma_vien), str(dot)
    nhan = f"hospital_{ma_vien}/{dot}"
    hanh_dong = "resubmit:raw" if gui_lai else "submit:raw"

    def tu_choi(ly_do: str):
        log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="DENIED", db_path=db_path)
        raise ValueError(ly_do)

    if not MAU_MA_VIEN.match(ma_vien):
        tu_choi(f"Mã viện '{ma_vien}' không hợp lệ")
    if not MAU_DOT.match(dot):
        tu_choi(f"Đợt '{dot}' không đúng mẫu YYYY-MM-DD_HH-MM-SS")
    for tep in cac_tep:
        if tep.get("loai") not in TEP_THEO_LOAI:
            tu_choi(f"Loại tệp '{tep.get('loai')}' không hợp lệ (chỉ nhận {', '.join(TEP_THEO_LOAI)})")
    for tep in cac_tep:
        ten_bang = f"raw_{tep['loai']}_hospital_{ma_vien}"
        quyet_dinh = evaluate_access(nguoi_gui, ten_bang, "write", db_path=db_path)
        if not quyet_dinh["allowed"]:
            log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="DENIED", db_path=db_path)
            raise AccessDenied(nguoi_gui, ten_bang, "write", quyet_dinh["reason"])
    for tep in cac_tep:
        tinh = duong_dan_tep(ma_vien, dot, tep["loai"])
        if tep.get("duong_dan") != tinh:
            tu_choi(f"Đường dẫn '{tep.get('duong_dan')}' không phải vị trí của tệp {tep['loai']} đợt {nhan} "
                    f"(phải là '{tinh}')")

    nguon = source_of_hospital(ma_vien)
    if nguon["format"] != "csv_wide" and hospital_of_account(nguoi_gui):
        # Ghi thẳng raw thì tệp raw không truy được về tệp gốc; chỉ bước chuyển đổi của pipeline được ghi raw cho nguồn này
        tu_choi(f"Viện {ma_vien} thuộc nguồn '{nguon['name']}' (định dạng {nguon['format']}): phải gửi tệp gốc vào vùng "
                "landing (ingest.submit_source), không gửi thẳng vào raw")
    luc = now_str()
    cac_bang = []
    conn = get_db_connection(db_path)
    try:
        for tep in cac_tep:
            conn.execute("INSERT INTO raw_submissions (hospital, batch, table_name, file_path, row_count, checksum, "
                         "submitted_by, resubmission, submitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         (ma_vien, dot, f"raw_{tep['loai']}_hospital_{ma_vien}", duong_dan_tep(ma_vien, dot, tep["loai"]),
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
                         registered_by=nguoi_gui, db_path=db_path, file_path=mau_file_bang(ma_vien, tep["loai"]),
                         row_count=so_dong[ten_bang], source_system=nguon["name"], source_format=nguon["format"],
                         **catalog_metadata(ten_bang))
        cac_bang.append(ten_bang)
    log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="SUCCESS", db_path=db_path)
    return {"bang": cac_bang, "so_tep": len(cac_tep)}


def record_platform_files(cac_tep: list[dict], nguoi_gui: str = "pipeline_ingest",
                          db_path: Optional[str] = None) -> int:
    """
    Tệp do CHÍNH nền tảng nạp vào raw (dữ liệu demo nạp sẵn: pipeline/ingest_raw; lỗi giả lập / khôi phục:
    pipeline/inject_errors) -> ghi raw_submissions như một lần gửi, để pipeline nhận các tệp này. Chỉ dịch vụ gọi được
    (API: quyền dich_vu). cac_tep: [{"ma_vien", "dot", "loai", "duong_dan", "so_dong", "checksum"}]. Tệp có bản báo
    gửi mới nhất cùng checksum thì bỏ qua; checksum khác -> thêm dòng gửi lại. Trả về số dòng đã ghi.
    """
    for tep in cac_tep:
        if tep.get("loai") not in TEP_THEO_LOAI:
            raise ValueError(f"Loại tệp '{tep.get('loai')}' không hợp lệ (chỉ nhận {', '.join(TEP_THEO_LOAI)})")
    luc, so = now_str(), 0
    conn = get_db_connection(db_path)
    try:
        moi_nhat = _ban_gui_moi_nhat(conn)
        for tep in cac_tep:
            cu = moi_nhat.get(tep["duong_dan"])
            if cu == tep["checksum"]:
                continue
            ma_vien = str(tep["ma_vien"])
            conn.execute("INSERT INTO raw_submissions (hospital, batch, table_name, file_path, row_count, checksum, "
                         "submitted_by, resubmission, submitted_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                         (ma_vien, str(tep["dot"]), f"raw_{tep['loai']}_hospital_{ma_vien}", tep["duong_dan"],
                          int(tep["so_dong"]), tep["checksum"], nguoi_gui, int(cu is not None), luc))
            moi_nhat[tep["duong_dan"]] = tep["checksum"]
            so += 1
        conn.commit()
    finally:
        conn.close()
    if so:
        log_event(ai=nguoi_gui, hanh_dong="ingest:raw", bang=f"{so} tệp", ket_qua="SUCCESS", db_path=db_path)
    return so


def _ban_gui_moi_nhat(conn) -> dict[str, str]:
    dong = conn.execute(
        "SELECT s.file_path, s.checksum FROM raw_submissions s JOIN (SELECT file_path, MAX(id) AS id "
        "FROM raw_submissions GROUP BY file_path) m ON m.id = s.id").fetchall()
    return {d["file_path"]: d["checksum"] for d in dong}


def latest_submissions(db_path: Optional[str] = None) -> dict[str, str]:
    """{đường dẫn catalog của tệp: checksum của bản báo gửi mới nhất} - pipeline chỉ xử lý tệp khớp ở đây."""
    conn = get_db_connection(db_path)
    try:
        return _ban_gui_moi_nhat(conn)
    finally:
        conn.close()


def get_submissions(limit: int = 200, hospital: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """
    Các lần gửi gần nhất (mới nhất trước). ket_qua: kết quả cổng mới nhất của ĐÚNG tệp đó (cùng đường dẫn, cùng
    checksum) trong batch_ingestions (ACCEPTED | BLOCKED | SKIPPED); '' nếu pipeline chưa xử lý bản gửi này.
    """
    cau, tham_so = ("SELECT s.*, COALESCE((SELECT b.status FROM batch_ingestions b WHERE b.source_file = s.file_path "
                    "AND b.checksum = s.checksum ORDER BY b.id DESC LIMIT 1), '') AS ket_qua FROM raw_submissions s"), []
    if hospital:
        cau += " WHERE s.hospital = ?"
        tham_so.append(str(hospital))
    conn = get_db_connection(db_path)
    try:
        return [dict(d) for d in conn.execute(cau + " ORDER BY s.id DESC LIMIT ?", (*tham_so, int(limit))).fetchall()]
    finally:
        conn.close()

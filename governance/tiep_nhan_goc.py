"""
Tiếp nhận TỆP GỐC của nguồn khác định dạng (sổ nguồn: format khác csv_wide, ví dụ Challenge 2012) vào VÙNG LANDING.

Bệnh viện ghi tệp gốc vào landing/hospital_<mã>/<đợt>/<12 ký tự đầu SHA-256>_<tên tệp> rồi báo nền tảng
(ingest.submit_source). Tên tệp mang checksum nên gửi lại bản khác là một tệp MỚI nằm cạnh bản cũ: tệp trong vùng
landing không bao giờ bị ghi đè hay xóa. Nền tảng không đọc nội dung tệp; nền tảng:
  1. kiểm quyền: tài khoản benh_vien_<mã> chỉ báo được cho chính viện mình; đợt đúng mẫu; đủ các tệp mà sổ nguồn khai
     báo (`files`); đường dẫn khai phải trùng đường dẫn nền tảng tự tính. Sai -> audit DENIED, không ghi nhận gì;
  2. ghi bảng source_submissions, mỗi tệp một dòng, status = RECEIVED;
  3. ghi sổ audit: submit:landing hoặc resubmit:landing trên "hospital_<mã>/<đợt>".
Pipeline (pipeline/chuyen_doi_nguon.py) hỏi các đợt RECEIVED (pending_source_batches), chuyển đổi, rồi báo kết quả
(finish_source_batch): CONVERTED, hoặc FAILED kèm lý do. Mỗi đợt chỉ xét bản gửi mới nhất.
"""

from __future__ import annotations

import re
from typing import Optional

import lake
from catalog_access.access import AccessDenied, evaluate_access
from catalog_access.audit import get_audit_context, log_event
from catalog_access.init_db import get_db_connection, now_str
from governance.tiep_nhan import MAU_DOT, MAU_MA_VIEN
from governance_client.kho import to_catalog_path

MAU_CHECKSUM = re.compile(r"^[0-9a-f]{64}$")
RECEIVED, CONVERTED, FAILED = "RECEIVED", "CONVERTED", "FAILED"

# Vùng landing mà nền tảng dùng để tự tính đường dẫn tệp; None -> lake.landing_dir(). Test gán thư mục tạm.
GOC_LANDING: Optional[str] = None


def duong_dan_tep_goc(ma_vien: str, dot: str, ten_tep: str, checksum: str) -> str:
    """Đường dẫn catalog nền tảng tự tính: <landing>/hospital_<mã>/<đợt>/<12 ký tự đầu checksum>_<tên tệp>."""
    return to_catalog_path(lake.join(GOC_LANDING or lake.landing_dir(), f"hospital_{ma_vien}", dot,
                                     f"{checksum[:12]}_{ten_tep}"))


def _ban_moi_nhat(conn, ma_vien: Optional[str] = None, dot: Optional[str] = None) -> dict[tuple, dict]:
    """{(viện, đợt): {loại tệp: dòng source_submissions của bản gửi mới nhất}}."""
    cau, tham_so = "SELECT MAX(id) AS id FROM source_submissions", []
    if ma_vien is not None:
        cau, tham_so = cau + " WHERE hospital = ? AND batch = ?", [ma_vien, dot]
    ket_qua: dict = {}
    for d in conn.execute(f"SELECT s.* FROM source_submissions s JOIN ({cau} GROUP BY hospital, batch, file_type) m "
                          "ON m.id = s.id ORDER BY s.id", tham_so).fetchall():
        ket_qua.setdefault((d["hospital"], d["batch"]), {})[d["file_type"]] = dict(d)
    return ket_qua


def record_source_submission(nguoi_gui: str, ma_vien: str, dot: str, cac_tep: list[dict], gui_lai: bool = False,
                             db_path: Optional[str] = None) -> dict:
    """
    cac_tep: [{"loai": khóa trong `files` của sổ nguồn (records, outcomes...), "duong_dan": đường dẫn catalog,
    "checksum": sha256}], mỗi lần gửi phải đủ mọi loại. Trả về {"so_tep": số tệp ghi nhận mới}; gửi lại đúng nội dung
    đang chờ / đã chuyển đổi thì 0. Tài khoản không được ghi viện này -> AccessDenied; khai sai -> ValueError.
    """
    from governance.sources import source_of_hospital

    ma_vien, dot = str(ma_vien), str(dot)
    nhan = f"hospital_{ma_vien}/{dot}"
    hanh_dong = "resubmit:landing" if gui_lai else "submit:landing"

    def tu_choi(ly_do: str):
        log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="DENIED", db_path=db_path)
        raise ValueError(ly_do)

    if not MAU_MA_VIEN.match(ma_vien):
        tu_choi(f"Mã viện '{ma_vien}' không hợp lệ")
    if not MAU_DOT.match(dot):
        tu_choi(f"Đợt '{dot}' không đúng mẫu YYYY-MM-DD_HH-MM-SS")
    quyet_dinh = evaluate_access(nguoi_gui, f"landing_hospital_{ma_vien}", "write", db_path=db_path)
    if not quyet_dinh["allowed"]:
        log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="DENIED", db_path=db_path)
        raise AccessDenied(nguoi_gui, f"landing_hospital_{ma_vien}", "write", quyet_dinh["reason"])
    nguon = source_of_hospital(ma_vien)
    if nguon["format"] == "csv_wide":
        tu_choi(f"Viện {ma_vien} thuộc nguồn '{nguon['name']}' đã đúng lược đồ chuẩn: gửi thẳng vào raw (ingest.submit)")
    if sorted(str(t.get("loai")) for t in cac_tep) != sorted(nguon["files"]):
        tu_choi(f"Đợt {nhan} phải gồm đúng các tệp {', '.join(sorted(nguon['files']))} của nguồn '{nguon['name']}'")
    for tep in cac_tep:
        if not MAU_CHECKSUM.match(str(tep.get("checksum"))):
            tu_choi(f"Checksum của tệp {tep['loai']} không phải SHA-256")
        tinh = duong_dan_tep_goc(ma_vien, dot, nguon["files"][tep["loai"]], tep["checksum"])
        if tep.get("duong_dan") != tinh:
            tu_choi(f"Đường dẫn '{tep.get('duong_dan')}' không phải vị trí của tệp gốc {tep['loai']} đợt {nhan} "
                    f"(phải là '{tinh}')")

    luc = now_str()
    conn = get_db_connection(db_path)
    try:
        cu = _ban_moi_nhat(conn, ma_vien, dot).get((ma_vien, dot), {})
        trung = (all(cu.get(t["loai"], {}).get("checksum") == t["checksum"] for t in cac_tep)
                 and all(d["status"] != FAILED for d in cu.values()))
        if not trung:
            # Bản cũ chưa kịp chuyển đổi thì không chuyển nữa: chỉ bản gửi mới nhất của đợt được dùng
            conn.execute("UPDATE source_submissions SET status = ?, details = ? WHERE hospital = ? AND batch = ? "
                         "AND status = ?", (FAILED, "Chưa chuyển đổi: đã có bản gửi mới hơn", ma_vien, dot, RECEIVED))
            for tep in cac_tep:
                conn.execute("INSERT INTO source_submissions (hospital, batch, file_type, file_path, checksum, "
                             "submitted_by, submitted_at, status, details) VALUES (?, ?, ?, ?, ?, ?, ?, ?, '')",
                             (ma_vien, dot, tep["loai"], tep["duong_dan"], tep["checksum"], nguoi_gui, luc, RECEIVED))
            conn.commit()
    finally:
        conn.close()
    log_event(ai=nguoi_gui, hanh_dong=hanh_dong, bang=nhan, ket_qua="SUCCESS", db_path=db_path)
    return {"so_tep": 0 if trung else len(cac_tep)}


def pending_source_batches(db_path: Optional[str] = None) -> list[dict]:
    """
    Các đợt chờ chuyển đổi (bản gửi mới nhất đang RECEIVED), cũ trước:
    [{"hospital", "batch", "tep": [{"id", "file_type", "file_path", "checksum"}]}].
    """
    conn = get_db_connection(db_path)
    try:
        moi_nhat = _ban_moi_nhat(conn)
    finally:
        conn.close()
    return [{"hospital": vien, "batch": dot,
             "tep": [{k: d[k] for k in ("id", "file_type", "file_path", "checksum")} for d in tep.values()]}
            for (vien, dot), tep in sorted(moi_nhat.items(), key=lambda x: min(d["id"] for d in x[1].values()))
            if any(d["status"] == RECEIVED for d in tep.values())]


def finish_source_batch(cac_id: list[int], status: str, details: str = "", lien_ket: Optional[list[dict]] = None,
                        nguoi: str = "pipeline_service", db_path: Optional[str] = None) -> None:
    """
    Pipeline báo kết quả chuyển đổi một đợt (cac_id: các dòng source_submissions đã dùng). Ghi audit convert:landing.
    lien_ket (bắt buộc khi CONVERTED): [{"duong_dan", "checksum": của tệp raw sinh ra, "tep_goc": [mã tệp gốc]}] - ghi
    source_conversions để truy tệp raw về tệp gốc.
    """
    if status not in (CONVERTED, FAILED):
        raise ValueError(f"Kết quả chuyển đổi '{status}' không hợp lệ (chỉ nhận {CONVERTED}, {FAILED})")
    cac_id = [int(i) for i in cac_id]
    if not cac_id:
        raise ValueError("Thiếu mã các tệp gốc đã xử lý")
    lien_ket = lien_ket or []
    if status == CONVERTED and not (lien_ket and all(t["tep_goc"] and set(t["tep_goc"]) <= set(cac_id) for t in lien_ket)):
        raise ValueError("Đợt CONVERTED phải kèm liên kết từng tệp raw tới tệp gốc của chính đợt đó")
    dau_hoi = ",".join("?" * len(cac_id))
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute(f"SELECT DISTINCT hospital, batch FROM source_submissions WHERE id IN ({dau_hoi})",
                            cac_id).fetchall()
        if len(dong) != 1:
            raise ValueError(f"Các tệp gốc {cac_id} không thuộc cùng một đợt gửi")
        conn.execute(f"UPDATE source_submissions SET status = ?, details = ? WHERE id IN ({dau_hoi})",
                     (status, details, *cac_id))
        for t in lien_ket:
            for ma in t["tep_goc"]:
                conn.execute("INSERT INTO source_conversions (run_id, raw_file, raw_checksum, source_submission_id, "
                             "converted_at) VALUES (?, ?, ?, ?, ?)",
                             (get_audit_context()["run_id"] or "", t["duong_dan"], t["checksum"], int(ma), now_str()))
        conn.commit()
    finally:
        conn.close()
    log_event(ai=nguoi, hanh_dong="convert:landing", bang=f"hospital_{dong[0]['hospital']}/{dong[0]['batch']}",
              ket_qua="SUCCESS" if status == CONVERTED else "FAILED", db_path=db_path)


def original_files(cac_tep_raw: list[tuple[str, str]], db_path: Optional[str] = None) -> dict[tuple[str, str], list[dict]]:
    """
    Tệp gốc trong vùng landing của các tệp raw [(đường dẫn, checksum)]: {(đường dẫn, checksum): [{"file_type",
    "file_path", "checksum", "submitted_by", "submitted_at"}]}. Tệp raw không sinh ra từ chuyển đổi (nguồn csv_wide, hoặc
    bị sửa sau khi chuyển) không có trong kết quả. Cùng nội dung raw được chuyển nhiều lần -> lấy lần gần nhất.
    """
    can_tim, ket_qua = set(cac_tep_raw), {}
    duong_dan = sorted({p for p, _ in can_tim})
    conn = get_db_connection(db_path)
    try:
        for i in range(0, len(duong_dan), 500):                # SQLite giới hạn số tham số trong một câu lệnh
            phan = duong_dan[i:i + 500]
            for d in conn.execute(
                    "SELECT c.raw_file, c.raw_checksum, s.file_type, s.file_path, s.checksum, s.submitted_by, "
                    "s.submitted_at FROM source_conversions c JOIN source_submissions s ON s.id = c.source_submission_id "
                    f"WHERE c.raw_file IN ({','.join('?' * len(phan))}) ORDER BY c.id", phan).fetchall():
                khoa = (d["raw_file"], d["raw_checksum"])
                if khoa in can_tim:
                    ket_qua.setdefault(khoa, {})[d["file_type"]] = {
                        k: d[k] for k in ("file_type", "file_path", "checksum", "submitted_by", "submitted_at")}
    finally:
        conn.close()
    return {khoa: list(theo_loai.values()) for khoa, theo_loai in ket_qua.items()}


def requeue_source_batch(ma_vien: str, dot: str, nguoi: str = "pipeline_service",
                         db_path: Optional[str] = None) -> int:
    """
    Đưa bản gửi mới nhất của một đợt về RECEIVED để lần chạy sau chuyển đổi lại (sau khi sửa ánh xạ trong sổ nguồn, hoặc
    đợt FAILED vì lý do đã khắc phục). Trả về số tệp; đợt không có -> ValueError.
    """
    ma_vien, dot = str(ma_vien), str(dot)
    conn = get_db_connection(db_path)
    try:
        tep = _ban_moi_nhat(conn, ma_vien, dot).get((ma_vien, dot), {})
        if not tep:
            raise ValueError(f"Không có tệp gốc nào của đợt hospital_{ma_vien}/{dot} trong vùng landing")
        for d in tep.values():
            conn.execute("UPDATE source_submissions SET status = ?, details = ? WHERE id = ?",
                         (RECEIVED, "Yêu cầu chuyển đổi lại", d["id"]))
        conn.commit()
    finally:
        conn.close()
    log_event(ai=nguoi, hanh_dong="requeue:landing", bang=f"hospital_{ma_vien}/{dot}", ket_qua="SUCCESS",
              db_path=db_path)
    return len(tep)


def get_source_submissions(limit: int = 200, hospitals: Optional[list[str]] = None,
                           db_path: Optional[str] = None) -> list[dict]:
    """Các tệp gốc đã gửi gần nhất (mới nhất trước), kèm status và lý do; `hospitals` -> chỉ các viện này."""
    cau, tham_so = "SELECT * FROM source_submissions", []
    if hospitals is not None:
        if not hospitals:
            return []
        cau += f" WHERE hospital IN ({','.join('?' * len(hospitals))})"
        tham_so += [str(h) for h in hospitals]
    conn = get_db_connection(db_path)
    try:
        return [dict(d) for d in conn.execute(cau + " ORDER BY id DESC LIMIT ?", (*tham_so, int(limit))).fetchall()]
    finally:
        conn.close()

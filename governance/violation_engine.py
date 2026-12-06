"""
Bộ phát hiện vi phạm (Violation Engine) - phần cốt lõi của governance.

Khi một cổng kiểm tra (gates.py) tìm ra lỗi, nó gọi report_violation(...). Hàm này:
  1. Suy ra bệnh viện từ tên bảng (raw_patient_hospital_B -> "Bệnh viện B").
  2. Dùng lineage tìm MỌI bảng AI-ready bị ảnh hưởng (theo cột nếu có, không thì theo bảng).
  3. Ghi một dòng vào bảng `violations` (dashboard tô đỏ nếu BREAKING, vàng nếu WARNING),
     kèm run_id và lô dữ liệu đang xử lý (lấy từ ngữ cảnh của governance/provenance.py).
  4. Ghi audit: log_event("violation_engine", error_type, table, "BLOCKED" | "SUCCESS").
  5. In ra màn hình các bảng AI-ready bị ảnh hưởng (chỉ với lỗi bị chặn; cảnh báo chỉ ghi vào DB,
     vì dữ liệu thật của 186 viện có hàng trăm cảnh báo nhỏ mỗi lần chạy).

Chấp nhận rủi ro (acknowledge_violations): kỹ sư dữ liệu đóng có chủ đích một CẢNH BÁO đã xem xét (kèm lý do,
ghi audit). Mỗi vi phạm có một chữ ký (bảng | lô | loại lỗi | khóa); lần chạy sau ghi lại đúng chữ ký đó thì vi phạm
mới tự nhận trạng thái ACKNOWLEDGED (vẫn được ghi, không làm phiền người vận hành), lần ghi trước chuyển SUPERSEDED.
Lỗi BREAKING không chấp nhận được: dữ liệu bị chặn thì phải sửa. Bỏ chấp nhận (revoke_acknowledgement) -> lần chạy
sau cảnh báo mở lại.

Vòng đời của vi phạm (cột status), cập nhật khi mỗi lần chạy pipeline kết thúc (update_statuses_after_run):
    OPEN       mới ghi, chưa được kiểm tra lại
    RESOLVED   lần chạy sau kiểm tra lại đúng lô / bảng đó và cho qua (bệnh viện gửi lại, hoặc kỹ sư
               duyệt thay đổi schema, hoặc bảng có phiên bản mới qua cổng)
    SUPERSEDED lần chạy sau ghi lại đúng lỗi đó (cùng bảng, lô, loại lỗi) -> dòng mới thay thế dòng cũ

Chạy thử: python -m governance.violation_engine   (in thống kê vi phạm trong metadata.db)
"""

import re
from typing import Optional

from catalog_access import get_audit_context, log_event
from catalog_access.init_db import get_db_connection, now_str
from governance.lineage import get_affected_ai_tables, get_impact_paths

# Các loại lỗi governance và ý nghĩa
LOAI_LOI = {
    "SCHEMA_COLUMN_RENAMED": "Cột bị đổi tên so với phiên bản schema chuẩn",
    "SCHEMA_COLUMN_REMOVED": "Cột bị xóa so với phiên bản schema chuẩn",
    "SCHEMA_TYPE_CHANGED": "Kiểu dữ liệu của cột không còn đúng như hợp đồng",
    "MISSING_REQUIRED_COLUMN": "Thiếu cột bắt buộc theo hợp đồng",
    "NO_CONTRACT": "Bảng chưa có hợp đồng dữ liệu",
    "COMPLETENESS": "Kahn - Đầy đủ: quá nhiều ô trống",
    "CONFORMANCE": "Kahn - Tuân thủ: sai định dạng hoặc giá trị không cho phép",
    "PLAUSIBILITY": "Kahn - Hợp lý: giá trị nằm ngoài khoảng hợp lý",
    "PRIVACY_SENSITIVE_COLUMN": "Tầng AI-ready chứa cột định danh bệnh nhân",
    "PRIVACY_UNDECLARED_COLUMN": "Tầng AI-ready chứa cột không khai báo trong hợp đồng",
    "PROVENANCE_UNVERIFIED": "File đầu vào không khớp checksum với phiên bản nào do pipeline tạo ra",
    "PIPELINE_OUTPUT_DRIFT": "Code pipeline đổi làm đầu ra lệch so với phiên bản trước (governance/pipeline_drift.py)",
    "RAW_BATCH_MODIFIED": "File raw đã được nhận ở lần chạy trước bị gửi lại với nội dung khác (checksum đổi)",
    "SEMANTIC_MISMATCH": "Nguồn định nghĩa một cột khác với hợp đồng (sổ đăng ký nguồn sources/*.yaml)",
    # gate3 - AI readiness (governance/readiness.py): kiểm tra mức bộ dữ liệu
    "DISTRIBUTION_INCONSISTENCY": "Phân phối của một biến trong một lô gửi lệch so với toàn hệ thống (nghi sai đơn vị đo)",
    "LABEL_INTEGRITY": "Nhãn không đáng tin: tỷ lệ nhãn bất thường, nhãn mâu thuẫn hoặc thiếu nhãn bị gán 0",
    "DUPLICATE_RECORD": "Bảng AI-ready có bản ghi trùng",
    "MULTIPLE_STAYS": "Một người có nhiều lượt nằm ICU: phải chia train / test theo người",
    "REIDENTIFICATION_RISK": "Tổ hợp cột gần định danh quá hiếm (k-anonymity): rủi ro nhận ra người bệnh",
    # Lineage thu tự động từ Spark bằng OpenLineage (governance/openlineage_ingest.py)
    "LINEAGE_CHANGED": "Lineage mức cột của bảng đổi so với lần ghi trước (code biến đổi hoặc tập nguồn đổi)",
    "LINEAGE_INCOMPLETE": "Cột của bảng không có cạnh lineage nào đi vào: không truy được về nguồn",
    "LINEAGE_STALE": "Cạnh lineage trỏ tới cột không còn trong bảng: bản đồ lineage đã cũ",
    "LINEAGE_FALLBACK": "Không thu được lineage tự động (OpenLineage), dùng danh sách viết tay có thể lệch với code",
    # Đối chiếu catalog với kho lưu trữ (governance/catalog_reconcile.py)
    "UNREGISTERED_DATASET": "Bảng / thư mục có trong kho lưu trữ nhưng không có trong catalog",
}

MUC_DO_HOP_LE = {"CRITICAL", "BREAKING", "WARNING", "INFO"}
TRANG_THAI = ("OPEN", "RESOLVED", "SUPERSEDED", "ACKNOWLEDGED")
MUC_DO_CHAP_NHAN_DUOC = ("WARNING", "INFO")
_MAU_COT = re.compile(r"^\[Cột: ([^\]]+)\] ")


def violation_signature(table: str, batch: str, error_type: str, key: Optional[str]) -> str:
    """Chữ ký của một vi phạm: cùng vấn đề lặp lại ở các lần chạy sau thì cùng chữ ký."""
    return f"{table}|{batch or ''}|{error_type}|{key or ''}"


def _chu_ky_cua_dong(dong) -> str:
    """Chữ ký của một dòng violations (DB cũ chưa có cột signature thì suy từ bảng, lô, loại lỗi, cột)."""
    if dong["signature"]:
        return dong["signature"]
    khop = _MAU_COT.match(dong["details"] or "")
    return violation_signature(dong["affected_table"], dong["batch"], dong["error_type"], khop.group(1) if khop else None)


def _chap_nhan_dang_co(chu_ky: str, conn) -> Optional[dict]:
    dong = conn.execute("SELECT * FROM violation_acknowledgements WHERE signature = ? AND revoked_at = ''",
                        (chu_ky,)).fetchone()
    return dict(dong) if dong else None


def infer_hospital(table: str) -> str:
    """'raw_patient_hospital_B' -> 'Bệnh viện B'; bảng không thuộc viện nào -> 'Toàn hệ thống'."""
    khop = re.search(r"_hospital_([A-Za-z0-9]+)$", table)
    if khop:
        return f"Bệnh viện {khop.group(1).upper()}"
    return "Toàn hệ thống"


def report_violation(error_type: str, severity: str, table: str, details: str,
                     column: Optional[str] = None, blocked: bool = True,
                     db_path: Optional[str] = None, in_ra: Optional[bool] = None,
                     key: Optional[str] = None, mot_lan_moi_lan_chay: bool = False) -> dict:
    """
    Ghi một vi phạm governance và tìm các bảng AI-ready bị ảnh hưởng.

    error_type : một trong LOAI_LOI (ví dụ 'SCHEMA_COLUMN_RENAMED')
    severity   : 'BREAKING' | 'WARNING' (chấp nhận thêm 'CRITICAL', 'INFO')
    table      : bảng phát hiện lỗi, ví dụ 'raw_patient_hospital_B'
    details    : mô tả lỗi bằng tiếng Việt
    column     : cột bị lỗi (nếu có) -> tra lineage theo cột cho chính xác
    blocked    : True -> action 'đã chặn', False -> 'cảnh báo'
    in_ra      : in ra màn hình hay không (mặc định: chỉ in khi bị chặn)
    key        : khóa phân biệt các vi phạm cùng bảng / lô / loại lỗi (mặc định: cột) -> chữ ký để chấp nhận rủi ro
    mot_lan_moi_lan_chay : lần chạy này đã ghi đúng chữ ký đó thì không ghi lại, trả về vi phạm đã ghi (một phát
                 hiện của tầng standardized được nhiều bảng AI-ready kiểm tra lại)

    Trả về dict thông tin vi phạm vừa ghi (có 'id' và 'affected_ai_tables').
    """
    severity = severity.upper()
    if severity not in MUC_DO_HOP_LE:
        raise ValueError(f"Mức độ '{severity}' không hợp lệ, chỉ nhận {sorted(MUC_DO_HOP_LE)}")

    benh_vien = infer_hospital(table)
    bang_ai = get_affected_ai_tables(table, column, db_path)
    duong_di = get_impact_paths(table, column, db_path)
    hanh_dong = "đã chặn" if blocked else "cảnh báo"
    chi_tiet = f"[Cột: {column}] {details}" if column else details
    ngu_canh = get_audit_context()

    chu_ky = violation_signature(table, ngu_canh["batch"], error_type, key if key is not None else column)
    thoi_gian = now_str()

    conn = get_db_connection(db_path)
    if mot_lan_moi_lan_chay and ngu_canh["run_id"]:
        da_ghi = conn.execute("SELECT * FROM violations WHERE signature = ? AND run_id = ?",
                              (chu_ky, ngu_canh["run_id"])).fetchone()
        if da_ghi is not None:
            conn.close()
            return {**dict(da_ghi), "column": column, "affected_ai_tables": [b for b in da_ghi["affected_ai_table"]
                                                                            .split(",") if b]}
    # Cảnh báo đã được chấp nhận rủi ro trước đó -> ghi nhận nhưng không mở lại
    chap_nhan = _chap_nhan_dang_co(chu_ky, conn) if severity in MUC_DO_CHAP_NHAN_DUOC else None
    trang_thai, xu_ly = ("ACKNOWLEDGED", f"tự chấp nhận theo lần chấp nhận rủi ro #{chap_nhan['id']} của "
                                         f"{chap_nhan['acknowledged_by']}: {chap_nhan['reason']}") if chap_nhan else ("OPEN", "")
    if chap_nhan:
        conn.execute("UPDATE violations SET status = 'SUPERSEDED' WHERE signature = ? AND status = 'ACKNOWLEDGED'",
                     (chu_ky,))
    con_tro = conn.execute(
        "INSERT INTO violations (error_type, severity, hospital, affected_table, affected_ai_table, "
        "action, details, timestamp, run_id, batch, signature, status, resolution, resolved_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (error_type, severity, benh_vien, table, ",".join(bang_ai), hanh_dong, chi_tiet,
         thoi_gian, ngu_canh["run_id"], ngu_canh["batch"], chu_ky, trang_thai, xu_ly,
         thoi_gian if chap_nhan else ""),
    )
    ma_vi_pham = con_tro.lastrowid
    conn.commit()
    conn.close()

    log_event("violation_engine", error_type, table, "BLOCKED" if blocked else "SUCCESS",
              db_path=db_path)

    # In ra màn hình cho người vận hành
    if in_ra is None:
        in_ra = blocked
    bieu_tuong = "⛔" if blocked else "⚠️ "
    lo = f" | lô {ngu_canh['batch']}" if ngu_canh["batch"] else ""
    if in_ra:
        print(f"{bieu_tuong} [{severity}] {error_type} tại {table} ({benh_vien}){lo} - {hanh_dong}")
        print(f"     {chi_tiet}")
        if bang_ai:
            print(f"     Bảng AI-ready bị ảnh hưởng: {', '.join(bang_ai)}")
            for p in duong_di[:3]:
                print(f"       đường đi: {p}")
        else:
            print("     Không có bảng AI-ready nào bị ảnh hưởng (theo lineage).")

    return {
        "id": ma_vi_pham,
        "error_type": error_type,
        "severity": severity,
        "hospital": benh_vien,
        "affected_table": table,
        "column": column,
        "affected_ai_tables": bang_ai,
        "affected_ai_table": ",".join(bang_ai),
        "impact_paths": duong_di,
        "action": hanh_dong,
        "details": chi_tiet,
        "run_id": ngu_canh["run_id"],
        "batch": ngu_canh["batch"],
        "signature": chu_ky,
        "status": trang_thai,
    }


# ---------------------------------------------------------------------------
# Chấp nhận rủi ro cho cảnh báo
# ---------------------------------------------------------------------------

def acknowledge_violations(nguoi_duyet: str, ids, ly_do: str, db_path: Optional[str] = None) -> dict:
    """
    Kỹ sư dữ liệu chấp nhận rủi ro cho các CẢNH BÁO đang mở `ids`: đóng chúng (ACKNOWLEDGED) cùng mọi cảnh báo đang mở
    có cùng chữ ký, và các lần chạy sau ghi lại đúng vấn đề đó sẽ tự đóng. Cần quyền ghi; phải có lý do.
    Lỗi BREAKING / CRITICAL bị bỏ qua (không chấp nhận được). Trả về {"chap_nhan": n, "bo_qua": [(id, lý do)]}.
    """
    from catalog_access.access import get_role_info

    if not get_role_info(nguoi_duyet).get("can_write"):
        log_event(ai=nguoi_duyet, hanh_dong="acknowledge_violation", bang="", ket_qua="DENIED", db_path=db_path)
        raise PermissionError(f"'{nguoi_duyet}' không có quyền ghi nên không được chấp nhận rủi ro")
    if not (ly_do or "").strip():
        raise ValueError("Phải ghi lý do chấp nhận rủi ro")

    thoi_gian, ket_qua, su_kien = now_str(), {"chap_nhan": 0, "bo_qua": []}, []
    conn = get_db_connection(db_path)
    for ma in ids:
        dong = conn.execute("SELECT * FROM violations WHERE id = ?", (int(ma),)).fetchone()
        if dong is None:
            ket_qua["bo_qua"].append((ma, "không tồn tại"))
            continue
        if dong["severity"] not in MUC_DO_CHAP_NHAN_DUOC:
            ket_qua["bo_qua"].append((ma, "lỗi chặn phải được sửa, không chấp nhận rủi ro được"))
            continue
        if dong["status"] != "OPEN":
            ket_qua["bo_qua"].append((ma, f"đang ở trạng thái {dong['status']}"))
            continue
        chu_ky = _chu_ky_cua_dong(dong)
        chap_nhan = _chap_nhan_dang_co(chu_ky, conn)
        if chap_nhan is None:
            ma_cn = conn.execute(
                "INSERT INTO violation_acknowledgements (signature, error_type, affected_table, batch, "
                "acknowledged_by, reason, acknowledged_at, violation_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (chu_ky, dong["error_type"], dong["affected_table"], dong["batch"], nguoi_duyet, ly_do.strip(),
                 thoi_gian, dong["id"])).lastrowid
        else:
            ma_cn = chap_nhan["id"]
        so = conn.execute(
            "UPDATE violations SET status = 'ACKNOWLEDGED', signature = ?, resolved_at = ?, resolution = ? "
            "WHERE status = 'OPEN' AND (id = ? OR signature = ?)",
            (chu_ky, thoi_gian, f"chấp nhận rủi ro #{ma_cn} bởi {nguoi_duyet}: {ly_do.strip()}", dong["id"], chu_ky)
        ).rowcount
        ket_qua["chap_nhan"] += so
        su_kien.append((dong["error_type"], dong["affected_table"]))
    conn.commit()
    conn.close()
    # Ghi audit sau khi commit (sổ audit dùng kết nối riêng; ghi trong giao dịch đang mở sẽ khóa SQLite)
    for loai, bang in su_kien:
        log_event(ai=nguoi_duyet, hanh_dong=f"acknowledge_violation:{loai}", bang=bang, ket_qua="SUCCESS",
                  db_path=db_path)
    return ket_qua


def revoke_acknowledgement(nguoi_duyet: str, ma_chap_nhan: int, db_path: Optional[str] = None) -> None:
    """Bỏ một lần chấp nhận rủi ro: lần chạy sau, cảnh báo cùng chữ ký mở lại (OPEN). Cần quyền ghi, ghi audit."""
    from catalog_access.access import get_role_info

    if not get_role_info(nguoi_duyet).get("can_write"):
        log_event(ai=nguoi_duyet, hanh_dong="revoke_acknowledgement", bang="", ket_qua="DENIED", db_path=db_path)
        raise PermissionError(f"'{nguoi_duyet}' không có quyền ghi nên không được bỏ chấp nhận rủi ro")
    conn = get_db_connection(db_path)
    dong = conn.execute("SELECT * FROM violation_acknowledgements WHERE id = ?", (ma_chap_nhan,)).fetchone()
    if dong is None:
        conn.close()
        raise ValueError(f"Không có lần chấp nhận rủi ro #{ma_chap_nhan}")
    conn.execute("UPDATE violation_acknowledgements SET revoked_at = ?, revoked_by = ? WHERE id = ?",
                 (now_str(), nguoi_duyet, ma_chap_nhan))
    conn.commit()
    conn.close()
    log_event(ai=nguoi_duyet, hanh_dong=f"revoke_acknowledgement:{dong['error_type']}", bang=dong["affected_table"],
              ket_qua="SUCCESS", db_path=db_path)


def get_acknowledgements(db_path: Optional[str] = None, con_hieu_luc: bool = True) -> list[dict]:
    """Các lần chấp nhận rủi ro (mới nhất trước), kèm số lần vấn đề đó đã được ghi nhận."""
    conn = get_db_connection(db_path)
    dong = conn.execute(
        "SELECT a.*, (SELECT COUNT(*) FROM violations v WHERE v.signature = a.signature) AS so_lan_ghi_nhan "
        "FROM violation_acknowledgements a" + (" WHERE a.revoked_at = ''" if con_hieu_luc else "") +
        " ORDER BY a.id DESC").fetchall()
    conn.close()
    return [dict(d) for d in dong]


def get_violations(db_path: Optional[str] = None, severity: Optional[str] = None,
                   table: Optional[str] = None, since_id: int = 0,
                   run_id: Optional[str] = None, status: Optional[str] = None) -> list[dict]:
    """Đọc danh sách vi phạm (mới nhất trước), lọc theo mức độ, bảng, lần chạy, trạng thái, hoặc id > since_id."""
    cau_lenh = "SELECT * FROM violations WHERE id > ?"
    tham_so: list = [since_id]
    if severity:
        cau_lenh += " AND severity = ?"
        tham_so.append(severity.upper())
    if table:
        cau_lenh += " AND affected_table = ?"
        tham_so.append(table)
    if run_id:
        cau_lenh += " AND run_id = ?"
        tham_so.append(run_id)
    if status:
        cau_lenh += " AND status = ?"
        tham_so.append(status.upper())
    conn = get_db_connection(db_path)
    dong = conn.execute(cau_lenh + " ORDER BY id DESC", tham_so).fetchall()
    conn.close()
    return [dict(d) for d in dong]


def update_statuses_after_run(run_id: str, db_path: Optional[str] = None) -> dict:
    """
    Cập nhật vi phạm ĐANG MỞ của các lần chạy TRƯỚC sau khi lần chạy `run_id` kết thúc:
      - SUPERSEDED: lần chạy này ghi lại đúng lỗi đó (cùng bảng, lô, loại lỗi)
      - RESOLVED  : lần chạy này kiểm tra lại đúng lô đó và cho qua (lô ACCEPTED), hoặc với vi phạm mức
                    bảng (không gắn lô) - bảng có phiên bản mới qua cổng
    Lô / bảng chưa được kiểm tra lại thì vi phạm vẫn OPEN. Trả về {"RESOLVED": n, "SUPERSEDED": m}.
    """
    conn = get_db_connection(db_path)
    cua_lan_nay = conn.execute("SELECT affected_table, batch, error_type, details FROM violations WHERE run_id = ?",
                               (run_id,)).fetchall()
    lap_lai = {(d["affected_table"], d["batch"], d["error_type"]) for d in cua_lan_nay}
    lap_lai_nguyen_van = {(d["affected_table"], d["error_type"], d["details"]) for d in cua_lan_nay}
    lo_qua_cong = {(d["table_name"], d["batch"]) for d in conn.execute(
        "SELECT table_name, batch FROM batch_ingestions WHERE run_id = ? AND status = 'ACCEPTED'", (run_id,))}
    bang_da_ghi = {d["table_name"] for d in conn.execute(
        "SELECT table_name FROM dataset_versions WHERE run_id = ?", (run_id,))}
    dang_mo = conn.execute(
        "SELECT id, affected_table, batch, error_type, details FROM violations "
        "WHERE status = 'OPEN' AND run_id NOT IN (?, '')", (run_id,)).fetchall()

    cap_nhat = []
    for v in dang_mo:
        # Vi phạm mức bảng (không gắn lô) mà bảng có phiên bản mới: chỉ SUPERSEDED khi lần này ghi lại ĐÚNG lỗi
        # đó (cùng nội dung). Một bảng có thể có nhiều lỗi cùng loại (ví dụ gate3: lệch phân phối ở nhiều lô);
        # lỗi đã hết thì RESOLVED dù lỗi khác cùng loại vẫn còn.
        if (not v["batch"] and v["affected_table"] in bang_da_ghi
                and (v["affected_table"], v["error_type"], v["details"]) not in lap_lai_nguyen_van):
            cap_nhat.append(("RESOLVED", f"bảng có phiên bản mới qua cổng ở lần chạy {run_id}", v["id"]))
        elif (v["affected_table"], v["batch"], v["error_type"]) in lap_lai:
            cap_nhat.append(("SUPERSEDED", f"ghi nhận lại ở lần chạy {run_id}", v["id"]))
        elif v["batch"] and (v["affected_table"], v["batch"]) in lo_qua_cong:
            cap_nhat.append(("RESOLVED", f"lô {v['batch']} qua cổng ở lần chạy {run_id}", v["id"]))
        elif not v["batch"] and v["affected_table"] in bang_da_ghi:
            cap_nhat.append(("RESOLVED", f"bảng có phiên bản mới qua cổng ở lần chạy {run_id}", v["id"]))
    thoi_gian = now_str()
    conn.executemany(
        "UPDATE violations SET status = ?, resolution = ?, resolved_run_id = ?, resolved_at = ? WHERE id = ?",
        [(trang_thai, ly_do, run_id, thoi_gian, ma) for trang_thai, ly_do, ma in cap_nhat])
    conn.commit()
    conn.close()
    return {tt: sum(1 for c in cap_nhat if c[0] == tt) for tt in ("RESOLVED", "SUPERSEDED")}


def update_affected_ai_tables(run_ids, db_path: Optional[str] = None) -> int:
    """
    Tra lại "bảng AI-ready bị ảnh hưởng" cho các vi phạm của các lần chạy `run_ids` đang có danh sách rỗng.
    Cổng gate1 / gate2 chạy TRƯỚC khi ghi bảng, còn lineage tự động (OpenLineage) chỉ có SAU khi ghi: ở lần chạy đầu
    (DB mới) vi phạm của tầng raw chưa tra được bảng AI nào. Gọi ở bước 3 của run_pipeline.chay_mot_lan, sau khi thu
    lineage xong. Trả về số vi phạm cập nhật.
    """
    cac_lan = [r for r in dict.fromkeys(run_ids) if r]
    if not cac_lan:
        return 0
    conn = get_db_connection(db_path)
    dong = conn.execute(
        f"SELECT id, affected_table, details FROM violations WHERE run_id IN ({','.join('?' * len(cac_lan))}) "
        "AND COALESCE(affected_ai_table, '') = ''", cac_lan).fetchall()
    conn.close()
    cap_nhat = []
    for v in dong:
        khop = _MAU_COT.match(v["details"] or "")
        bang_ai = get_affected_ai_tables(v["affected_table"], khop.group(1) if khop else None, db_path)
        if bang_ai:
            cap_nhat.append((",".join(bang_ai), v["id"]))
    if cap_nhat:
        conn = get_db_connection(db_path)
        conn.executemany("UPDATE violations SET affected_ai_table = ? WHERE id = ?", cap_nhat)
        conn.commit()
        conn.close()
    return len(cap_nhat)


def summarize(db_path: Optional[str] = None, since_id: int = 0, in_ra: bool = True) -> dict:
    """Thống kê vi phạm theo mức độ, loại lỗi và bệnh viện; in ra màn hình nếu in_ra=True."""
    danh_sach = get_violations(db_path, since_id=since_id)
    thong_ke = {"tong": len(danh_sach), "theo_muc_do": {}, "theo_loai": {}, "theo_benh_vien": {},
                "theo_trang_thai": {}}
    for v in danh_sach:
        for khoa, gia_tri in (("theo_muc_do", v["severity"]), ("theo_loai", v["error_type"]),
                              ("theo_benh_vien", v["hospital"]), ("theo_trang_thai", v["status"])):
            thong_ke[khoa][gia_tri] = thong_ke[khoa].get(gia_tri, 0) + 1

    if in_ra:
        print(f"Tổng số vi phạm: {thong_ke['tong']}")
        for tieu_de, khoa in (("Theo mức độ", "theo_muc_do"), ("Theo loại lỗi", "theo_loai"),
                              ("Theo bệnh viện", "theo_benh_vien"), ("Theo trạng thái", "theo_trang_thai")):
            print(f"  {tieu_de}:")
            for ten, so in sorted(thong_ke[khoa].items()):
                print(f"    - {ten}: {so}")
    return thong_ke


if __name__ == "__main__":
    summarize()

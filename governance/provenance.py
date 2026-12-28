"""
Provenance (nguồn gốc theo từng lần chạy): dữ liệu này được tạo ra TỪ ĐÂU, KHI NÀO, BỞI AI, bằng CODE nào.

Lineage (governance/lineage.py) trả lời "cột nào chảy vào cột nào" ở mức THIẾT KẾ.
Provenance trả lời "phiên bản bảng AI-ready này được tạo từ những LÔ dữ liệu nào, trong LẦN CHẠY nào"
ở mức THỰC THI. Cách ghi theo mô hình W3C PROV:

    Activity : một lần chạy pipeline       -> pipeline_runs     (run_id, ai chạy, lúc nào, phiên bản code)
    Entity   : một lô dữ liệu nguồn         -> batch_ingestions  (file, checksum SHA-256, số dòng, kết quả cổng)
               một phiên bản bảng đầu ra    -> dataset_versions  (file, checksum, số dòng)
    Quan hệ  : phiên bản được tạo từ lô / phiên bản nào -> dataset_version_inputs

Checksum giúp phát hiện file bị sửa ngoài pipeline: verify_input() chặn việc dùng một bảng
standardized không khớp với bất kỳ phiên bản nào pipeline đã ghi (vi phạm PROVENANCE_UNVERIFIED).
Với bảng Delta Lake: checksum tính trên các file Parquet của đúng một phiên bản trong Delta log và
lưu kèm số phiên bản (table_version) -> kiểm tra lại được cả phiên bản cũ nhờ time travel.

Cách dùng trong pipeline:
    with pipeline_run("pipeline_service", "chuẩn hóa") as run_id:
        with batch_context("hospital_B/2026-10-29_20-00-00"):
            ... check_gate(...)            # violations / audit tự gắn run_id và batch
            record_batch(...)
        record_dataset_version(..., inputs=[("batch", 12), ("batch", 13)])

Chạy thử: python -m governance.provenance   (in provenance của bảng AI-ready mới nhất)
"""

import hashlib
import itertools
import json
import secrets
from contextlib import contextmanager
from datetime import datetime
from typing import Optional

import lake
from catalog_access import audit_context, get_audit_context, log_event
from catalog_access.data_access import from_catalog_path, to_catalog_path
from catalog_access.init_db import get_db_connection, now_str

# Dấu vân tay dữ liệu và phiên bản code do PIPELINE tính (governance_client), nền tảng dùng lại khi tự kiểm tra
from governance_client.kho import delta_version, file_checksum, path_checksum  # noqa: E402,F401
from governance_client.phien_ban_code import get_code_version, source_hash  # noqa: E402,F401


# ---------------------------------------------------------------------------
# 1. Tiện ích
# ---------------------------------------------------------------------------

def get_config_version() -> str:
    """
    Phiên bản cấu hình đang dùng = băm nội dung contracts/*.yaml (governance/contracts.config_version). Tách khỏi
    phiên bản code: đổi hợp đồng (ngưỡng, luật) là cố ý, bộ phát hiện lệch đầu ra xử lý khác đổi code.
    """
    from governance.contracts import config_version

    return config_version()


def record_config_version(db_path: Optional[str] = None) -> str:
    """Lưu nội dung ({tệp: băm}) của phiên bản cấu hình hiện tại (một lần), trả về phiên bản."""
    from governance.contracts import config_manifest

    phien_ban = get_config_version()
    conn = get_db_connection(db_path)
    conn.execute("INSERT OR IGNORE INTO config_versions (config_version, manifest_json, created_at) VALUES (?, ?, ?)",
                 (phien_ban, json.dumps(config_manifest(), sort_keys=True), now_str()))
    conn.commit()
    conn.close()
    return phien_ban


def config_changes(phien_ban_cu: str, db_path: Optional[str] = None) -> list[str]:
    """
    Các tệp hợp đồng thêm / xóa / sửa từ phiên bản cấu hình `phien_ban_cu` tới hiện tại.
    Không còn nội dung của phiên bản cũ -> ['(không rõ tệp nào)'].
    """
    from governance.contracts import changed_files, config_manifest

    if not phien_ban_cu or phien_ban_cu == get_config_version():
        return []
    dong = _truy_van("SELECT manifest_json FROM config_versions WHERE config_version = ?", (phien_ban_cu,), db_path)
    if not dong:
        return ["(không rõ tệp nào)"]
    return changed_files(json.loads(dong[0]["manifest_json"]), config_manifest())


def current_run_id() -> str:
    """run_id của lần chạy đang diễn ra ('' nếu không có)."""
    return get_audit_context()["run_id"]


# ---------------------------------------------------------------------------
# 2. Lần chạy (Activity)
# ---------------------------------------------------------------------------

def start_run(actor: str, note: str = "", db_path: Optional[str] = None, code_version: Optional[str] = None) -> str:
    """
    Mở một lần chạy mới (trạng thái RUNNING), trả về run_id.
    code_version: phiên bản code của PIPELINE gọi tới (pipeline tự tính, gửi qua API); không truyền -> tính tại chỗ.
    """
    run_id = f"run_{datetime.now():%Y%m%d_%H%M%S}_{secrets.token_hex(3)}"
    phien_ban_cau_hinh = record_config_version(db_path)
    conn = get_db_connection(db_path)
    thu_tu = conn.execute("SELECT COALESCE(MAX(thu_tu), 0) + 1 FROM pipeline_runs").fetchone()[0]
    conn.execute(
        "INSERT INTO pipeline_runs (run_id, actor, started_at, status, code_version, note, config_version, thu_tu) "
        "VALUES (?, ?, ?, 'RUNNING', ?, ?, ?, ?)",
        (run_id, actor, now_str(), code_version or get_code_version(), note, phien_ban_cau_hinh, thu_tu),
    )
    conn.commit()
    conn.close()
    log_event(actor, "start_run", "", "SUCCESS", run_id=run_id, db_path=db_path)
    return run_id


def _tinh_trang_thai(run_id: str, db_path: Optional[str]) -> str:
    """
    SUCCESS : có đầu ra, không có vi phạm BREAKING nào
    PARTIAL : có đầu ra nhưng một số lô / bảng bị chặn
    BLOCKED : không tạo được phiên bản đầu ra nào (bị cổng chặn hết)
    """
    conn = get_db_connection(db_path)
    so_phien_ban = conn.execute("SELECT COUNT(*) FROM dataset_versions WHERE run_id = ?",
                                (run_id,)).fetchone()[0]
    so_loi_chan = conn.execute(
        "SELECT COUNT(*) FROM violations WHERE run_id = ? AND severity IN ('BREAKING', 'CRITICAL')",
        (run_id,)).fetchone()[0]
    conn.close()
    if so_phien_ban == 0:
        return "BLOCKED"
    return "PARTIAL" if so_loi_chan else "SUCCESS"


def finish_run(run_id: str, status: Optional[str] = None, db_path: Optional[str] = None) -> str:
    """
    Đóng lần chạy. status=None -> tự tính từ đầu ra và vi phạm của lần chạy. Trả về trạng thái.
    Lần chạy không lỗi bất ngờ thì cập nhật trạng thái các vi phạm cũ (RESOLVED / SUPERSEDED).
    """
    from governance.violation_engine import update_statuses_after_run

    trang_thai = status or _tinh_trang_thai(run_id, db_path)
    if trang_thai != "FAILED":
        update_statuses_after_run(run_id, db_path)
    conn = get_db_connection(db_path)
    dong = conn.execute("SELECT actor FROM pipeline_runs WHERE run_id = ?", (run_id,)).fetchone()
    conn.execute("UPDATE pipeline_runs SET finished_at = ?, status = ? WHERE run_id = ?",
                 (now_str(), trang_thai, run_id))
    conn.commit()
    conn.close()
    log_event(dong["actor"] if dong else "unknown_user", f"finish_run:{trang_thai}", "",
              "FAILED" if trang_thai == "FAILED" else "SUCCESS", run_id=run_id, db_path=db_path)
    return trang_thai


@contextmanager
def pipeline_run(actor: str, note: str = "", db_path: Optional[str] = None):
    """
    Bọc một lần chạy pipeline. Nếu đã nằm trong một lần chạy khác (ví dụ run_demo gọi
    standardize rồi build_ai_ready) thì dùng lại run_id bên ngoài, không mở lần chạy mới.
    Lỗi bất ngờ (exception) -> lần chạy được đóng với trạng thái FAILED.
    """
    dang_chay = current_run_id()
    if dang_chay:
        yield dang_chay
        return

    run_id = start_run(actor, note, db_path)
    try:
        with audit_context(run_id=run_id, batch=""):
            yield run_id
    except BaseException:
        finish_run(run_id, "FAILED", db_path)
        raise
    finish_run(run_id, db_path=db_path)


def batch_context(batch: str):
    """Đánh dấu lô dữ liệu đang xử lý (vi phạm phát sinh trong khối này ghi kèm tên lô)."""
    return audit_context(batch=batch)


# ---------------------------------------------------------------------------
# 3. Lô dữ liệu nguồn và phiên bản đầu ra (Entity)
# ---------------------------------------------------------------------------

def record_batch(table_name: str, hospital: str, batch: str, source_file: str, row_count: int,
                 status: str, schema_version: Optional[int] = None, contract: str = "",
                 run_id: Optional[str] = None, db_path: Optional[str] = None,
                 checksum: Optional[str] = None, mapping: str = "") -> int:
    """
    Ghi provenance của một lô: file nguồn, checksum, số dòng, phiên bản schema, hợp đồng áp dụng,
    kết quả (ACCEPTED: qua cả 2 cổng | BLOCKED: bị chặn | SKIPPED: bỏ qua vì bảng patient cùng đợt bị chặn).
    checksum: SHA-256 của file nếu bên gọi đã tính sẵn (không truyền thì tự tính).
    mapping : đổi tên cột đã duyệt được áp khi đọc lô (ví dụ 'weight -> admissionweight (#1)').
    Trả về id của lô.
    """
    conn = get_db_connection(db_path)
    con_tro = conn.execute(
        "INSERT INTO batch_ingestions (run_id, table_name, hospital, batch, source_file, checksum, "
        "row_count, schema_version, contract, status, recorded_at, mapping, config_version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id or current_run_id(), table_name, hospital, batch, to_catalog_path(source_file),
         checksum or file_checksum(source_file), int(row_count), schema_version, contract, status, now_str(),
         mapping, get_config_version()),
    )
    ma = con_tro.lastrowid
    conn.commit()
    conn.close()
    return ma


def last_checksums(chi_lo_da_nhan: bool = False, db_path: Optional[str] = None) -> dict[str, dict]:
    """
    Lần ghi gần nhất của mỗi file nguồn: {đường dẫn catalog: {"checksum", "run_id", "status"}}.
    chi_lo_da_nhan: chỉ tính các lần lô được nhận (ACCEPTED) - nội dung đã chảy xuống các tầng sau.
    """
    dieu_kien = "WHERE status = 'ACCEPTED' " if chi_lo_da_nhan else ""
    dong = _truy_van("SELECT b.source_file, b.checksum, b.run_id, b.status FROM batch_ingestions b "
                     "JOIN (SELECT MAX(id) AS id FROM batch_ingestions "
                     f"{dieu_kien}GROUP BY source_file) m ON b.id = m.id", (), db_path)
    return {d["source_file"]: {"checksum": d["checksum"], "run_id": d["run_id"], "status": d["status"]} for d in dong}


def input_fingerprint(inputs: list[tuple[str, int]], db_path: Optional[str] = None) -> str:
    """
    Dấu vân tay của tập đầu vào theo các LÔ RAW gốc (đi ngược qua các phiên bản trung gian) và NỘI DUNG của
    chúng (checksum), không theo id. Không lấy checksum của phiên bản trung gian vì mỗi lần ghi lại, Delta tạo
    file Parquet mới (checksum đổi) dù dữ liệu y hệt. Dùng để biết hai phiên bản có cùng đầu vào không.
    """
    lo = []
    for loai, ma in inputs:
        if loai == "dataset_version":
            lo += source_batches(int(ma), db_path)
        else:
            lo += _truy_van("SELECT * FROM batch_ingestions WHERE id = ?", (int(ma),), db_path)
    phan = sorted({f"{b['table_name']}:{b['checksum']}" for b in lo})
    return hashlib.sha256("\n".join(phan).encode()).hexdigest()


def tom_tat_ho_so(ho_so: dict) -> dict:
    """Phần hồ sơ đầu ra lưu kèm phiên bản: số dòng; kiểu, % trống, trung bình của từng cột."""
    return {"so_dong": ho_so["so_dong"],
            "cot": {ten: {k: tt[k] for k in ("type", "null_pct", "mean") if k in tt} for ten, tt in ho_so["cot"].items()}}


def record_dataset_version(table_name: str, tier: str, file_path: str, row_count: int,
                           inputs: list[tuple[str, int]], run_id: Optional[str] = None,
                           db_path: Optional[str] = None, ho_so: Optional[dict] = None,
                           checksum: Optional[str] = None, table_version: Optional[int] = None,
                           code_version: Optional[str] = None) -> int:
    """
    Ghi một phiên bản bảng đầu ra vừa được tạo (file / bảng Delta đã ghi xong) và các đầu vào của nó:
    inputs = [("batch", id_lô), ("dataset_version", id_phiên_bản), ...]. Trả về id phiên bản.
    Lưu kèm phiên bản code, dấu vân tay đầu vào và (nếu có) hồ sơ đầu ra -> governance/pipeline_drift.py
    so được lần chạy sau với lần này.
    checksum / table_version / code_version: pipeline tự tính trên bảng vừa ghi rồi gửi qua API (nền tảng không phải
    đọc lại kho); không truyền -> tính tại chỗ.
    """
    conn = get_db_connection(db_path)
    con_tro = conn.execute(
        "INSERT INTO dataset_versions (run_id, table_name, tier, file_path, checksum, row_count, created_at, "
        "table_version, code_version, input_fingerprint, profile_json, config_version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id or current_run_id(), table_name, tier, to_catalog_path(file_path),
         checksum or path_checksum(file_path), int(row_count), now_str(),
         delta_version(file_path) if table_version is None else table_version, code_version or get_code_version(),
         input_fingerprint(inputs, db_path),
         json.dumps(tom_tat_ho_so(ho_so), ensure_ascii=False) if ho_so else "", get_config_version()),
    )
    ma = con_tro.lastrowid
    conn.executemany(
        "INSERT OR IGNORE INTO dataset_version_inputs (version_id, input_type, input_id) VALUES (?, ?, ?)",
        [(ma, loai, int(ma_vao)) for loai, ma_vao in inputs],
    )
    conn.commit()
    conn.close()
    return ma


def record_unchanged_version(previous: dict, inputs: list[tuple[str, int]], run_id: Optional[str] = None,
                             db_path: Optional[str] = None) -> int:
    """
    Lần chạy này kiểm tra lại và GIỮ NGUYÊN bảng (không ghi): ghi một phiên bản trỏ tới đúng phiên bản Delta đang có
    (`previous`: dòng dataset_versions mới nhất, cùng code / cấu hình / file) với đầu vào là các lô của lần chạy này.
    Nhờ vậy provenance của lần chạy vẫn đầy đủ và vi phạm mức bảng của lần chạy trước được đóng như khi ghi bảng.
    """
    conn = get_db_connection(db_path)
    con_tro = conn.execute(
        "INSERT INTO dataset_versions (run_id, table_name, tier, file_path, checksum, row_count, created_at, "
        "table_version, code_version, input_fingerprint, profile_json, config_version) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (run_id or current_run_id(), previous["table_name"], previous["tier"], previous["file_path"],
         previous["checksum"], previous["row_count"], now_str(), previous["table_version"], previous["code_version"],
         input_fingerprint(inputs, db_path), previous["profile_json"], previous["config_version"]),
    )
    ma = con_tro.lastrowid
    conn.executemany(
        "INSERT OR IGNORE INTO dataset_version_inputs (version_id, input_type, input_id) VALUES (?, ?, ?)",
        [(ma, loai, int(ma_vao)) for loai, ma_vao in inputs],
    )
    conn.commit()
    conn.close()
    return ma


def find_version_by_checksum(table_name: str, checksum: str,
                             db_path: Optional[str] = None) -> Optional[dict]:
    """Phiên bản mới nhất của bảng có đúng checksum này (None nếu không có)."""
    conn = get_db_connection(db_path)
    dong = conn.execute(
        "SELECT * FROM dataset_versions WHERE table_name = ? AND checksum = ? ORDER BY id DESC LIMIT 1",
        (table_name, checksum)).fetchone()
    conn.close()
    return dict(dong) if dong else None


def verify_input(table_name: str, duong_dan: str, db_path: Optional[str] = None,
                 checksum: Optional[str] = None) -> Optional[int]:
    """
    Kiểm tra nguồn gốc đầu vào (bước đầu của tầng AI-ready, không phải cổng chất lượng): chỉ cho dùng file đầu vào
    do chính pipeline tạo ra.
    File khớp checksum với một phiên bản đã ghi -> trả về id phiên bản đó.
    Không khớp (file bị sửa tay, chép từ nơi khác...) -> ghi vi phạm BREAKING PROVENANCE_UNVERIFIED,
    trả về None để bên gọi dừng lại. checksum: pipeline tự tính và gửi qua API; không truyền -> tính tại chỗ.
    """
    from governance.violation_engine import report_violation

    checksum = checksum or path_checksum(duong_dan)
    phien_ban = find_version_by_checksum(table_name, checksum, db_path)
    if phien_ban:
        return phien_ban["id"]
    report_violation(
        "PROVENANCE_UNVERIFIED", "BREAKING", table_name,
        f"{to_catalog_path(duong_dan)} (sha256 {checksum[:12]}…) không khớp với phiên bản nào do "
        f"pipeline tạo ra - có thể đã bị sửa ngoài pipeline, không dùng để tạo dữ liệu tầng sau",
        db_path=db_path,
    )
    return None


# ---------------------------------------------------------------------------
# 4. Tra cứu
# ---------------------------------------------------------------------------

def _truy_van(cau_lenh: str, tham_so: tuple, db_path: Optional[str]) -> list[dict]:
    conn = get_db_connection(db_path)
    dong = conn.execute(cau_lenh, tham_so).fetchall()
    conn.close()
    return [dict(d) for d in dong]


def get_runs(limit: int = 50, db_path: Optional[str] = None) -> list[dict]:
    """Các lần chạy, mới nhất trước."""
    return _truy_van("SELECT * FROM pipeline_runs ORDER BY started_at DESC, thu_tu DESC LIMIT ?",
                     (limit,), db_path)


def get_batches(run_id: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Các lô đã ghi (của một lần chạy, hoặc tất cả)."""
    if run_id:
        return _truy_van("SELECT * FROM batch_ingestions WHERE run_id = ? ORDER BY id", (run_id,), db_path)
    return _truy_van("SELECT * FROM batch_ingestions ORDER BY id", (), db_path)


def get_dataset_versions(table_name: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Các phiên bản bảng đầu ra, mới nhất trước."""
    if table_name:
        return _truy_van("SELECT * FROM dataset_versions WHERE table_name = ? ORDER BY id DESC",
                         (table_name,), db_path)
    return _truy_van("SELECT * FROM dataset_versions ORDER BY id DESC", (), db_path)


def get_latest_version(table_name: str, db_path: Optional[str] = None) -> Optional[dict]:
    phien_ban = get_dataset_versions(table_name, db_path)
    return phien_ban[0] if phien_ban else None


def trace_version(version_id: int, db_path: Optional[str] = None) -> Optional[dict]:
    """
    Cây provenance của một phiên bản: {"version": {...}, "inputs": [nút con...]}.
    Nút con là phiên bản khác ({"version", "inputs"}) hoặc lô dữ liệu ({"batch": {...}}); lô sinh ra từ chuyển đổi nguồn
    có thêm "tep_goc": các tệp gốc trong vùng landing (đường dẫn, checksum, ai gửi, lúc nào).
    """
    from governance.tiep_nhan_goc import original_files

    dong = _truy_van("SELECT * FROM dataset_versions WHERE id = ?", (version_id,), db_path)
    if not dong:
        return None
    dau_vao = _truy_van("SELECT input_type, input_id FROM dataset_version_inputs WHERE version_id = ? "
                        "ORDER BY input_type DESC, input_id", (version_id,), db_path)
    con = []
    for d in dau_vao:
        if d["input_type"] == "dataset_version":
            nut = trace_version(d["input_id"], db_path)
            if nut:
                con.append(nut)
        else:
            lo = _truy_van("SELECT * FROM batch_ingestions WHERE id = ?", (d["input_id"],), db_path)
            if lo:
                con.append({"batch": lo[0]})
    cac_lo = [n for n in con if "batch" in n]
    tep_goc = original_files([(n["batch"]["source_file"], n["batch"]["checksum"]) for n in cac_lo], db_path)
    for n in cac_lo:
        cua_lo = tep_goc.get((n["batch"]["source_file"], n["batch"]["checksum"]))
        if cua_lo:
            n["tep_goc"] = cua_lo
    return {"version": dong[0], "inputs": con}


def get_batches_by_id(ids, db_path: Optional[str] = None) -> list[dict]:
    """Các lô theo id (thứ tự id)."""
    ids = sorted({int(i) for i in ids})
    ket_qua = []
    for i in range(0, len(ids), 500):                     # SQLite giới hạn số tham số trong một câu lệnh
        phan = ids[i:i + 500]
        ket_qua += _truy_van(f"SELECT * FROM batch_ingestions WHERE id IN ({','.join('?' * len(phan))}) ORDER BY id",
                             tuple(phan), db_path)
    return ket_qua


def direct_input_batches(version_id: int, db_path: Optional[str] = None) -> list[dict]:
    """Các lô là đầu vào TRỰC TIẾP của một phiên bản (không đi ngược qua phiên bản trung gian)."""
    return _truy_van("SELECT b.* FROM batch_ingestions b JOIN dataset_version_inputs i ON i.input_id = b.id "
                     "WHERE i.version_id = ? AND i.input_type = 'batch' ORDER BY b.id", (int(version_id),), db_path)


def source_batches(version_id: int, db_path: Optional[str] = None) -> list[dict]:
    """Mọi lô dữ liệu nguồn (ở tầng raw) đã góp vào một phiên bản, không trùng."""
    ket_qua, da_co = [], set()

    def _duyet(nut):
        for con in nut["inputs"]:
            if "batch" in con:
                if con["batch"]["id"] not in da_co:
                    da_co.add(con["batch"]["id"])
                    ket_qua.append(con["batch"])
            else:
                _duyet(con)

    goc = trace_version(version_id, db_path)
    if goc:
        _duyet(goc)
    return sorted(ket_qua, key=lambda b: b["id"])


def verify_version(version_id: int, db_path: Optional[str] = None) -> dict:
    """
    Kiểm tra lại một phiên bản: file đầu ra, mọi file nguồn và mọi tệp gốc trong vùng landing còn đúng checksum đã ghi không.
    Trả về {"ok": bool, "da_kiem": số file đã kiểm, "van_de": [mô tả...]}.
    """
    van_de, da_kiem, goc_da_kiem = [], 0, set()

    def _kiem(nhan: str, duong_dan_catalog: str, checksum: str, phien_ban_delta: Optional[int] = None):
        nonlocal da_kiem
        da_kiem += 1
        duong_dan = from_catalog_path(duong_dan_catalog)
        if not lake.exists(duong_dan):
            van_de.append(f"{nhan}: không còn file {duong_dan_catalog}")
            return
        try:
            khop = path_checksum(duong_dan, phien_ban_delta) == checksum
        except Exception as loi:    # ví dụ phiên bản Delta đã bị dọn (VACUUM) hoặc file Parquet bị xóa
            van_de.append(f"{nhan}: không đọc được {duong_dan_catalog} ({type(loi).__name__})")
            return
        if not khop:
            van_de.append(f"{nhan}: {duong_dan_catalog} đã thay đổi sau khi ghi provenance")

    def _duyet(nut):
        v = nut["version"]
        _kiem(f"{v['table_name']} (phiên bản #{v['id']})", v["file_path"], v["checksum"], v.get("table_version"))
        for con in nut["inputs"]:
            if "batch" in con:
                b = con["batch"]
                _kiem(f"lô #{b['id']} {b['table_name']} / {b['batch']}", b["source_file"], b["checksum"])
                for t in con.get("tep_goc", []):
                    if t["file_path"] not in goc_da_kiem:           # một tệp gốc sinh ra nhiều tệp raw
                        goc_da_kiem.add(t["file_path"])
                        _kiem(f"tệp gốc của lô {b['batch']}", t["file_path"], t["checksum"])
            else:
                _duyet(con)

    goc = trace_version(version_id, db_path)
    if goc is None:
        return {"ok": False, "da_kiem": 0, "van_de": [f"Không có phiên bản #{version_id}"]}
    _duyet(goc)
    return {"ok": not van_de, "da_kiem": da_kiem, "van_de": van_de}


def format_trace(nut: dict, thut_le: str = "") -> list[str]:
    """Cây provenance dạng các dòng chữ để in ra màn hình."""
    v = nut["version"]
    delta = f" | Delta v{v['table_version']}" if v.get("table_version") is not None else ""
    dong = [f"{thut_le}{v['table_name']} #{v['id']}{delta} | {v['row_count']} dòng | sha256 {v['checksum'][:12]}… "
            f"| run {v['run_id']} | {v['created_at']}"]
    for con in nut["inputs"]:
        if "batch" in con:
            b = con["batch"]
            rong = "(tệp rỗng từ nguồn) " if b["row_count"] == 0 else ""     # tệp chỉ có dòng tiêu đề cột
            dong.append(f"{thut_le}  └─ lô #{b['id']} {b['table_name']} / {b['batch']} | {b['row_count']} dòng {rong}"
                        f"| {b['status']} | sha256 {b['checksum'][:12]}… | {b['source_file']}")
            for t in con.get("tep_goc", []):
                dong.append(f"{thut_le}       └─ tệp gốc | sha256 {t['checksum'][:12]}… | {t['file_path']} "
                            f"| {t['submitted_by']} gửi {t['submitted_at']}")
        else:
            dong.extend(format_trace(con, thut_le + "  "))
    return dong


if __name__ == "__main__":
    moi_nhat = get_latest_version("ai_ready_encounters")
    if not moi_nhat:
        print("Chưa có phiên bản AI-ready nào. Chạy: python run_demo.py --reset")
    else:
        print("\n".join(format_trace(trace_version(moi_nhat["id"]))))
        kiem_tra = verify_version(moi_nhat["id"])
        print(f"\nKiểm tra checksum: {'OK' if kiem_tra['ok'] else 'CÓ VẤN ĐỀ'} ({kiem_tra['da_kiem']} file)")
        for v in kiem_tra["van_de"]:
            print("  -", v)


def scheduler_state(db_path: Optional[str] = None) -> dict:
    """
    Trạng thái cho bộ lập lịch của pipeline: lần chạy đã xong gần nhất (started_at, code_version, config_version),
    số đổi tên cột được duyệt sau lần đó (duyet_moi) và đúng phiên bản code của lần đó có vừa được duyệt không
    (duyet_code: bảng bị chặn vì lệch đầu ra giờ ghi được). {"lan_cuoi": None, ...} nếu chưa từng chạy.
    """
    conn = get_db_connection(db_path)
    try:
        lan_cuoi = conn.execute("SELECT started_at, code_version, config_version FROM pipeline_runs "
                                "WHERE status != 'RUNNING' ORDER BY started_at DESC, thu_tu DESC LIMIT 1").fetchone()
        duyet_moi = (conn.execute("SELECT COUNT(*) FROM schema_approvals WHERE approved_at > ?",
                                  (lan_cuoi["started_at"],)).fetchone()[0] if lan_cuoi else 0)
        duyet_code = (conn.execute("SELECT COUNT(*) FROM code_approvals WHERE approved_at > ? AND code_version = ?",
                                   (lan_cuoi["started_at"], lan_cuoi["code_version"])).fetchone()[0] if lan_cuoi else 0)
    finally:
        conn.close()
    return {"lan_cuoi": dict(lan_cuoi) if lan_cuoi else None, "duyet_moi": int(duyet_moi),
            "duyet_code": int(duyet_code)}


def latest_standardized_runs(db_path: Optional[str] = None) -> list[str]:
    """run_id của các lần chạy đã tạo phiên bản mới nhất của mỗi bảng standardized."""
    return [d["run_id"] for d in _truy_van(
        "SELECT run_id FROM dataset_versions v WHERE tier = 'standardized' AND id = "
        "(SELECT MAX(id) FROM dataset_versions WHERE table_name = v.table_name)", (), db_path)]


def delta_history(file_path: str, limit: int = 20) -> list[dict]:
    """
    Lịch sử phiên bản Delta Lake (time travel) của bảng ở `file_path` (đường dẫn catalog), mới nhất trước.
    Nền tảng đọc nhật ký giao dịch trên kho (chỉ đọc); không phải bảng Delta -> [].
    """
    from catalog_access.data_access import is_delta_table

    duong_dan = from_catalog_path(file_path)
    if not is_delta_table(duong_dan):
        return []
    dong = []
    for h in itertools.islice(lake.delta_table(duong_dan).history(), limit):
        luc = h.get("timestamp")
        dong.append({"version": h.get("version"), "operation": h.get("operation"), "engineInfo": h.get("engineInfo"),
                     "timestamp": datetime.fromtimestamp(luc / 1000).strftime("%Y-%m-%d %H:%M:%S") if luc else None})
    return dong


def blocking_counts_by_run(limit: int = 12, db_path: Optional[str] = None) -> list[dict]:
    """Số vi phạm chặn (BREAKING / CRITICAL) của mỗi lần chạy đã xong, mới nhất trước (biểu đồ tổng quan)."""
    conn = get_db_connection(db_path)
    try:
        dong = conn.execute(
            "SELECT r.run_id, r.started_at, r.note, r.status, COUNT(v.id) AS so FROM pipeline_runs r "
            "LEFT JOIN violations v ON v.run_id = r.run_id AND v.severity IN ('BREAKING', 'CRITICAL') "
            "WHERE r.status != 'RUNNING' GROUP BY r.run_id, r.started_at, r.note, r.status "
            "ORDER BY r.started_at DESC LIMIT ?", (int(limit),)).fetchall()
    finally:
        conn.close()
    return [dict(d) for d in dong]

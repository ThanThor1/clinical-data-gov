"""
Module khởi tạo cơ sở dữ liệu siêu dữ liệu dùng chung (metadata.db)

Nhiệm vụ:
- Tạo các bảng: datasets, schema_versions, lineage_edges, violations, audit_log,
  pipeline_runs, batch_ingestions, dataset_versions, dataset_version_inputs,
  schema_approvals, code_approvals.
- Nâng cấp DB tạo từ phiên bản cũ (thêm cột mới, chuyển audit_log sang dạng chuỗi băm)
  mà không mất dữ liệu.
- Cung cấp hàm init_database() cho toàn bộ dự án.

DB mặc định: biến môi trường CLINICAL_GOV_DB - URL PostgreSQL (postgresql://..., khi chạy bằng docker-compose:
dịch vụ metadata-db) hoặc đường dẫn tệp SQLite; không đặt -> tệp metadata.db ở gốc repo (chạy thử, test).
Chỉ governance-api (và test) mở DB này; pipeline và dashboard đi qua API (governance_client).
"""

import os
import sqlite3
from datetime import datetime
from typing import Optional

from catalog_access import db as _db


def _dich_mac_dinh() -> str:
    dich = os.environ.get("CLINICAL_GOV_DB") or os.path.join(os.path.dirname(__file__), "..", "metadata.db")
    return dich if _db.la_postgres(dich) else os.path.abspath(dich)


DEFAULT_DB_PATH = _dich_mac_dinh()

# Cấu trúc bảng audit_log (dùng cả khi tạo mới lẫn khi nâng cấp DB cũ).
# prev_hash / row_hash tạo thành chuỗi băm: sửa hay xóa một dòng là verify_audit_chain() phát hiện.
CAU_LENH_AUDIT_LOG = """
CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    thoi_gian TEXT NOT NULL,
    ai TEXT NOT NULL,
    lam_gi TEXT NOT NULL,
    bang_nao TEXT DEFAULT '',
    ket_qua TEXT NOT NULL CHECK(ket_qua IN ('ALLOWED', 'DENIED', 'BLOCKED', 'SUCCESS', 'FAILED')),
    run_id TEXT DEFAULT '',
    prev_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL
);
"""


def now_str() -> str:
    """Thời gian hiện tại (giờ máy) dạng 'YYYY-MM-DD HH:MM:SS', dùng chung cho mọi bảng."""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def get_db_connection(db_path: Optional[str] = None):
    """Kết nối tới metadata-db (PostgreSQL hoặc SQLite, xem catalog_access/db.py)."""
    return _db.ket_noi(db_path or DEFAULT_DB_PATH)


def is_postgres(db_path: Optional[str] = None) -> bool:
    return _db.la_postgres(db_path or DEFAULT_DB_PATH)


def backup_database(dich: str, db_path: Optional[str] = None) -> str:
    """
    Sao chép metadata.db (SQLite) sang file `dich` bằng API backup của SQLite (an toàn cả khi đang ghi,
    gồm cả phần còn nằm trong file -wal). Không dùng shutil.copy cho DB ở chế độ WAL.
    PostgreSQL: sao lưu bằng pg_dump của dịch vụ metadata-db, hàm này không áp dụng.
    """
    if is_postgres(db_path):
        raise RuntimeError("backup_database chỉ dùng cho SQLite; PostgreSQL sao lưu bằng pg_dump")
    nguon = get_db_connection(db_path)
    dich_conn = sqlite3.connect(dich)
    nguon.backup(dich_conn)
    dich_conn.close()
    nguon.close()
    return dich


def _cac_cot(cursor, bang: str) -> set:
    return _db.cac_cot(getattr(cursor, "_ket_noi", None) or cursor.connection, bang)


def _them_cot_neu_thieu(cursor, bang: str, cac_cot_moi: list[tuple[str, str]]) -> None:
    """Thêm cột vào bảng đã có (DB tạo từ phiên bản cũ của dự án)."""
    hien_co = _cac_cot(cursor, bang)
    for cot, kieu in cac_cot_moi:
        if cot not in hien_co:
            cursor.execute(f"ALTER TABLE {bang} ADD COLUMN {cot} {kieu};")


def _nang_cap_audit_log(conn) -> None:
    """
    audit_log của phiên bản cũ lưu trùng 2 bộ cột (ai/actor, lam_gi/action, ...) và chưa có chuỗi băm.
    Chuyển sang cấu trúc mới, giữ nguyên id và nội dung, tính chuỗi băm cho toàn bộ các dòng cũ.
    """
    from catalog_access.audit import _chen_dong_audit, _chuan_hoa_ket_qua

    cursor = conn.cursor()
    cot_cu = _cac_cot(cursor, "audit_log")
    if not cot_cu or "row_hash" in cot_cu:
        return

    def _lay(viet: str, anh: str) -> str:
        co = [c for c in (viet, anh) if c in cot_cu]
        if len(co) == 2:
            return f"COALESCE(NULLIF({viet}, ''), {anh}, '')"
        return f"COALESCE({co[0]}, '')" if co else "''"

    cursor.execute("ALTER TABLE audit_log RENAME TO audit_log_cu;")
    cursor.execute(CAU_LENH_AUDIT_LOG)
    dong_cu = cursor.execute(
        f"SELECT id, {_lay('thoi_gian', 'timestamp')} AS thoi_gian, {_lay('ai', 'actor')} AS ai, "
        f"{_lay('lam_gi', 'action')} AS lam_gi, {_lay('bang_nao', 'target_table')} AS bang_nao, "
        f"{_lay('ket_qua', 'result')} AS ket_qua FROM audit_log_cu ORDER BY id"
    ).fetchall()
    for d in dong_cu:
        _chen_dong_audit(conn, str(d["thoi_gian"] or now_str()), d["ai"] or "unknown_user",
                         d["lam_gi"] or "unknown_action", d["bang_nao"], _chuan_hoa_ket_qua(d["ket_qua"]),
                         ma=d["id"])
    cursor.execute("DROP TABLE audit_log_cu;")
    conn.commit()


def init_database(db_path: Optional[str] = None, seed_sample_data: bool = True) -> str:
    """
    Khởi tạo cấu trúc các bảng dùng chung cho hệ thống Quản trị Dữ liệu Lâm sàng:
    1. datasets: Danh bạ metadata các bảng dữ liệu
    2. schema_versions: Lịch sử schema và phát hiện thay đổi
    3. lineage_edges: Quan hệ nguồn gốc dữ liệu giữa các cột/bảng
    4. violations: Danh sách vi phạm chất lượng / schema
    5. audit_log: Sổ ghi chép toàn bộ hoạt động truy cập và kiểm định, có chuỗi băm chống sửa
    6. pipeline_runs, batch_ingestions, dataset_versions, dataset_version_inputs:
       provenance theo từng lần chạy và từng lô dữ liệu (governance/provenance.py)

    Gọi nhiều lần không sao: bảng đã có thì giữ nguyên, DB cũ thì được nâng cấp.
    """
    path = db_path or DEFAULT_DB_PATH
    conn = get_db_connection(path)
    cursor = conn.cursor()

    # 1. Bảng datasets: Đăng ký mỗi bảng dữ liệu
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS datasets (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        name TEXT UNIQUE NOT NULL,
        hospital TEXT NOT NULL,
        tier TEXT NOT NULL CHECK(tier IN ('raw', 'standardized', 'ai_ready')),
        owner TEXT NOT NULL,
        sensitive_columns TEXT DEFAULT '',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)
    # Thông tin bổ sung của catalog: mô tả, hợp đồng áp dụng, vị trí file, số dòng, lần cập nhật cuối
    _them_cot_neu_thieu(cursor, "datasets", [
        ("description", "TEXT DEFAULT ''"),
        ("contract", "TEXT DEFAULT ''"),
        ("file_path", "TEXT DEFAULT ''"),
        ("row_count", "INTEGER"),
        ("updated_at", "TEXT DEFAULT ''"),
        # Hệ thống nguồn và định dạng gốc (sổ đăng ký nguồn sources/*.yaml), ví dụ 'challenge2012', 'eav_long'
        ("source_system", "TEXT DEFAULT ''"),
        ("source_format", "TEXT DEFAULT ''"),
    ])

    # 2. Bảng schema_versions: Lưu và so sánh schema các phiên bản
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS schema_versions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        table_name TEXT NOT NULL,
        version INTEGER NOT NULL,
        columns_json TEXT NOT NULL,
        change_type TEXT NOT NULL,
        is_breaking INTEGER DEFAULT 0,
        recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(table_name, version)
    );
    """)

    # 3. Bảng lineage_edges: Ghi nhận đường đi dữ liệu (cột A của bảng X -> cột B của bảng Y)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS lineage_edges (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source_table TEXT NOT NULL,
        source_column TEXT NOT NULL,
        target_table TEXT NOT NULL,
        target_column TEXT NOT NULL,
        transformation TEXT DEFAULT 'direct',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)
    # DB cũ: cạnh hospitalid -> source_hospital ghi sai (mã viện thật ra lấy từ đường dẫn file, cột _file)
    cursor.execute("DELETE FROM lineage_edges WHERE source_column = 'hospitalid' "
                   "AND target_column = 'source_hospital'")
    # kind  : 'direct' (giá trị cột đích tính từ cột nguồn) | 'indirect' (cột nguồn chỉ dùng để lọc / nối / gom nhóm /
    #         rẽ nhánh); tra tác động dùng cả hai loại.
    # origin: cạnh từ đâu ra - 'openlineage' (Spark tự thu từ kế hoạch thực thi, governance/openlineage_ingest.py),
    #         'source_registry' (sources/*.yaml), 'manual' (danh sách viết tay).
    cot_cu = _cac_cot(cursor, "lineage_edges")
    _them_cot_neu_thieu(cursor, "lineage_edges", [("kind", "TEXT NOT NULL DEFAULT 'direct'"),
                                                  ("origin", "TEXT NOT NULL DEFAULT 'manual'")])
    if "origin" not in cot_cu:
        # DB cũ: suy nguồn gốc của cạnh đã ghi từ tên bảng / mô tả (cạnh tham số gốc bắt đầu từ bảng nguon_*)
        cursor.execute("UPDATE lineage_edges SET origin = 'source_registry' WHERE source_table LIKE 'nguon\\_%' ESCAPE '\\'")
    # DB cũ: cạnh riêng cho tên cột mới đã duyệt đổi tên (bản đồ có 2 cạnh cho một cột). Giờ cạnh ghi theo tên hợp đồng
    cursor.execute("DELETE FROM lineage_edges WHERE origin = 'rename' OR transformation LIKE 'đổi tên đã duyệt%'")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_lineage_dich ON lineage_edges (target_table, target_column)")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_lineage_nguon ON lineage_edges (source_table, source_column)")

    # 4. Bảng violations: Bộ phát hiện vi phạm ghi lỗi chặn
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS violations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        error_type TEXT NOT NULL,
        severity TEXT NOT NULL CHECK(severity IN ('CRITICAL', 'BREAKING', 'WARNING', 'INFO')),
        hospital TEXT NOT NULL,
        affected_table TEXT NOT NULL,
        affected_ai_table TEXT DEFAULT '',
        action TEXT NOT NULL DEFAULT 'đã chặn',
        details TEXT DEFAULT '',
        timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """)
    # Vi phạm thuộc lần chạy nào, lô dữ liệu nào (để truy ngược về đúng file gây lỗi)
    _them_cot_neu_thieu(cursor, "violations", [
        ("run_id", "TEXT DEFAULT ''"),
        ("batch", "TEXT DEFAULT ''"),
        # Vòng đời: OPEN -> RESOLVED (lô / bảng qua cổng ở lần chạy sau) hoặc SUPERSEDED (lần chạy sau
        # ghi lại đúng lỗi đó, dòng mới thay thế) - xem governance/violation_engine.update_statuses_after_run
        ("status", "TEXT NOT NULL DEFAULT 'OPEN'"),
        ("resolved_at", "TEXT DEFAULT ''"),
        ("resolved_run_id", "TEXT DEFAULT ''"),
        ("resolution", "TEXT DEFAULT ''"),
        # Chữ ký bảng | lô | loại lỗi | khóa: cùng vấn đề lặp lại ở lần chạy sau thì cùng chữ ký
        ("signature", "TEXT DEFAULT ''"),
    ])
    # Chấp nhận rủi ro cho cảnh báo (governance/violation_engine.acknowledge_violations): lần chạy sau ghi lại đúng
    # chữ ký đó thì cảnh báo tự đóng (ACKNOWLEDGED). Bỏ chấp nhận -> revoked_at khác rỗng
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS violation_acknowledgements (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        signature TEXT NOT NULL,
        error_type TEXT NOT NULL,
        affected_table TEXT NOT NULL,
        batch TEXT DEFAULT '',
        acknowledged_by TEXT NOT NULL,
        reason TEXT NOT NULL,
        acknowledged_at TEXT NOT NULL,
        violation_id INTEGER,
        revoked_at TEXT DEFAULT '',
        revoked_by TEXT DEFAULT ''
    );
    """)
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_violation_signature ON violations(signature);")

    # Thay đổi schema đã được kỹ sư dữ liệu DUYỆT: cột `source_column` bệnh viện gửi chính là cột
    # `target_column` của hợp đồng -> pipeline đổi tên khi đọc, lô qua cổng (governance/schema_registry.py)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS schema_approvals (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        table_name TEXT NOT NULL,
        source_column TEXT NOT NULL,
        target_column TEXT NOT NULL,
        approved_by TEXT NOT NULL,
        reason TEXT DEFAULT '',
        approved_at TEXT NOT NULL,
        UNIQUE(table_name, source_column)
    );
    """)
    # Phiên bản code pipeline đã được duyệt là CỐ Ý đổi đầu ra (governance/pipeline_drift.py)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS code_approvals (
        code_version TEXT PRIMARY KEY,
        approved_by TEXT NOT NULL,
        reason TEXT DEFAULT '',
        approved_at TEXT NOT NULL
    );
    """)

    # 5. Bảng audit_log: Sổ nhật ký ghi lại mọi hành động (thời gian, ai, làm gì, bảng nào, kết quả)
    _nang_cap_audit_log(conn)
    cursor.execute(CAU_LENH_AUDIT_LOG)

    # 6. Provenance: mỗi lần chạy pipeline, mỗi lô dữ liệu nguồn, mỗi phiên bản bảng đầu ra
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS pipeline_runs (
        run_id TEXT PRIMARY KEY,
        actor TEXT NOT NULL,
        started_at TEXT NOT NULL,
        finished_at TEXT DEFAULT '',
        status TEXT NOT NULL DEFAULT 'RUNNING'
            CHECK(status IN ('RUNNING', 'SUCCESS', 'PARTIAL', 'BLOCKED', 'FAILED')),
        code_version TEXT DEFAULT '',
        note TEXT DEFAULT ''
    );
    """)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS batch_ingestions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL,
        table_name TEXT NOT NULL,
        hospital TEXT NOT NULL,
        batch TEXT NOT NULL,
        source_file TEXT NOT NULL,
        checksum TEXT NOT NULL,
        row_count INTEGER NOT NULL,
        schema_version INTEGER,
        contract TEXT DEFAULT '',
        status TEXT NOT NULL CHECK(status IN ('ACCEPTED', 'BLOCKED', 'SKIPPED')),
        recorded_at TEXT NOT NULL
    );
    """)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS dataset_versions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL,
        table_name TEXT NOT NULL,
        tier TEXT NOT NULL,
        file_path TEXT NOT NULL,
        checksum TEXT NOT NULL,
        row_count INTEGER NOT NULL,
        created_at TEXT NOT NULL
    );
    """)
    # Bảng Delta Lake: số phiên bản của bảng trong Delta log (đọc lại đúng phiên bản bằng time travel)
    _them_cot_neu_thieu(cursor, "dataset_versions", [
        ("table_version", "INTEGER"),
        # Phát hiện vi phạm do pipeline đổi code: phiên bản code, dấu vân tay đầu vào, hồ sơ đầu ra
        ("code_version", "TEXT DEFAULT ''"),
        ("input_fingerprint", "TEXT DEFAULT ''"),
        ("profile_json", "TEXT DEFAULT ''"),
    ])
    # Ánh xạ cột đã duyệt được áp cho lô (ví dụ 'weight -> admissionweight (#1)')
    _them_cot_neu_thieu(cursor, "batch_ingestions", [("mapping", "TEXT DEFAULT ''")])
    # Phiên bản cấu hình = băm nội dung contracts/*.yaml (governance/contracts.config_version): hợp đồng được
    # theo dõi phiên bản như code. '' = bản ghi cũ, chưa biết.
    for bang in ("batch_ingestions", "dataset_versions", "pipeline_runs"):
        _them_cot_neu_thieu(cursor, bang, [("config_version", "TEXT DEFAULT ''")])
    # Thứ tự mở lần chạy (sắp xếp các lần chạy mở trong cùng một giây; PostgreSQL không có rowid như SQLite)
    if "thu_tu" not in _cac_cot(cursor, "pipeline_runs"):
        _them_cot_neu_thieu(cursor, "pipeline_runs", [("thu_tu", "INTEGER")])
        if not is_postgres(path):
            cursor.execute("UPDATE pipeline_runs SET thu_tu = rowid WHERE thu_tu IS NULL")
    # Nội dung từng phiên bản cấu hình ({tệp: băm}) để biết tệp hợp đồng nào đổi giữa hai lần chạy
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS config_versions (
        config_version TEXT PRIMARY KEY,
        manifest_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    );
    """)
    # Phiên bản cấu hình đã được duyệt là CỐ Ý đổi đầu ra (như code_approvals)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS config_approvals (
        config_version TEXT PRIMARY KEY,
        approved_by TEXT NOT NULL,
        reason TEXT DEFAULT '',
        approved_at TEXT NOT NULL
    );
    """)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS dataset_version_inputs (
        version_id INTEGER NOT NULL,
        input_type TEXT NOT NULL CHECK(input_type IN ('batch', 'dataset_version')),
        input_id INTEGER NOT NULL,
        PRIMARY KEY (version_id, input_type, input_id)
    );
    """)
    # Hồ sơ chất lượng đã tính của từng file gửi lên (theo checksum): lần chạy sau file không đổi thì
    # dùng lại, Spark chỉ phải tính cho file mới / file bị sửa (xử lý tăng dần)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS batch_profiles (
        checksum TEXT NOT NULL,
        contract TEXT NOT NULL,
        profiler_version TEXT NOT NULL,
        profile_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY (checksum, contract, profiler_version)
    );
    """)
    # gate3 - AI readiness: kết quả kiểm tra mức bộ dữ liệu + datasheet của mỗi lần tạo bảng AI-ready
    # (governance/readiness.py); ghi cả khi bị chặn để biết vì sao
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS readiness_reports (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT DEFAULT '',
        table_name TEXT NOT NULL,
        passed INTEGER NOT NULL,
        report_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    );
    """)
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_readiness_table ON readiness_reports(table_name);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_batch_run ON batch_ingestions(run_id);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_version_table ON dataset_versions(table_name);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_violation_run ON violations(run_id);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_violation_status ON violations(status);")

    # 7. Kho cấu hình có phiên bản: hợp đồng, sổ nguồn, phân quyền (governance/config_store.py)
    from governance import config_store
    config_store.create_table(conn)
    # 8. Sự kiện OpenLineage nhận qua API (POST /api/v1/lineage), governance/openlineage_ingest.py
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS openlineage_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        event_type TEXT NOT NULL,
        event_time TEXT DEFAULT '',
        job_name TEXT DEFAULT '',
        ol_run_id TEXT DEFAULT '',
        outputs TEXT DEFAULT '',
        payload TEXT NOT NULL,
        received_at TEXT NOT NULL,
        used_for TEXT DEFAULT '',
        used_in_run TEXT DEFAULT ''
    );
    """)
    # 9. Các đợt bệnh viện tự gửi lên tầng raw (governance/tiep_nhan.py): mỗi tệp một dòng, gửi lại = dòng mới
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS raw_submissions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        hospital TEXT NOT NULL,
        batch TEXT NOT NULL,
        table_name TEXT NOT NULL,
        file_path TEXT NOT NULL,
        row_count INTEGER NOT NULL,
        checksum TEXT NOT NULL,
        submitted_by TEXT NOT NULL,
        resubmission INTEGER NOT NULL DEFAULT 0,
        submitted_at TEXT NOT NULL
    );
    """)
    # 10. Tệp gốc của nguồn khác định dạng gửi vào vùng landing (governance/tiep_nhan_goc.py): mỗi tệp một dòng, gửi
    #     lại = dòng mới. status: RECEIVED (chờ chuyển đổi) | CONVERTED | FAILED (lý do ở details)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS source_submissions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        hospital TEXT NOT NULL,
        batch TEXT NOT NULL,
        file_type TEXT NOT NULL,
        file_path TEXT NOT NULL,
        checksum TEXT NOT NULL,
        submitted_by TEXT NOT NULL,
        submitted_at TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'RECEIVED',
        details TEXT NOT NULL DEFAULT ''
    );
    """)
    # 11. Truy vết tệp raw -> tệp gốc: mỗi tệp raw sinh ra từ chuyển đổi (đường dẫn + checksum) nối với từng tệp gốc nó
    #     lấy dữ liệu (source_submissions.id)
    cursor.execute("""
    CREATE TABLE IF NOT EXISTS source_conversions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        run_id TEXT NOT NULL DEFAULT '',
        raw_file TEXT NOT NULL,
        raw_checksum TEXT NOT NULL,
        source_submission_id INTEGER NOT NULL,
        converted_at TEXT NOT NULL
    );
    """)

    conn.commit()
    config_store.seed_from_files(path)

    if seed_sample_data:
        _seed_default_data_if_empty(cursor, conn)

    conn.close()
    return path


def _seed_default_data_if_empty(cursor, conn):
    """Nạp dữ liệu mẫu ban đầu để hệ thống và dashboard có thể hoạt động và kiểm thử ngay."""
    from catalog_access.audit import _chen_dong_audit

    # Kiểm tra nếu chưa có datasets
    cursor.execute("SELECT COUNT(*) FROM datasets;")
    if cursor.fetchone()[0] == 0:
        sample_datasets = [
            ("raw_patient_hospital_A", "Bệnh viện A", "raw", "Hospital A IT Team", "patientunitstayid,hospitalid"),
            ("raw_patient_hospital_B", "Bệnh viện B", "raw", "Hospital B IT Team", "patientunitstayid,admissionweight"),
            ("raw_patient_hospital_C", "Bệnh viện C", "raw", "Hospital C IT Team", "patientunitstayid,gender"),
            ("raw_lab_hospital_A", "Bệnh viện A", "raw", "Hospital A Lab Dept", "patientunitstayid,labresult"),
            ("raw_lab_hospital_B", "Bệnh viện B", "raw", "Hospital B Lab Dept", "patientunitstayid,labresult"),
            ("raw_lab_hospital_C", "Bệnh viện C", "raw", "Hospital C Lab Dept", "patientunitstayid,labresult"),
            ("standardized_patients", "Toàn hệ thống", "standardized", "Data Engineering Team", ""),
            ("standardized_labs", "Toàn hệ thống", "standardized", "Data Engineering Team", ""),
            ("ai_ready_encounters", "Hội đồng AI & Lâm sàng", "ai_ready", "AI Research Lab", ""),
        ]
        cursor.executemany("""
        INSERT INTO datasets (name, hospital, tier, owner, sensitive_columns)
        VALUES (?, ?, ?, ?, ?);
        """, sample_datasets)

    # Dữ liệu mẫu schema versions
    cursor.execute("SELECT COUNT(*) FROM schema_versions;")
    if cursor.fetchone()[0] == 0:
        sample_schemas = [
            ("raw_patient_hospital_A", 1, '{"patientunitstayid":"INTEGER", "age":"TEXT", "gender":"TEXT", "admissionweight":"REAL"}', "Khởi tạo schema ban đầu", 0),
            ("raw_patient_hospital_B", 1, '{"patientunitstayid":"INTEGER", "age":"TEXT", "gender":"TEXT", "admissionweight":"REAL"}', "Khởi tạo schema ban đầu", 0),
            ("raw_patient_hospital_B", 2, '{"patientunitstayid":"INTEGER", "age":"TEXT", "gender":"TEXT", "weight":"REAL"}', "Đổi tên admissionweight thành weight (lỗi phá vỡ hợp đồng)", 1),
            ("standardized_patients", 1, '{"patient_id":"INTEGER", "age":"INTEGER", "gender":"TEXT", "weight_kg":"REAL", "source_hospital":"TEXT"}', "Schema chuẩn hóa", 0),
            ("ai_ready_encounters", 1, '{"patient_hash":"TEXT", "age":"INTEGER", "gender":"TEXT", "weight_kg":"REAL", "hospitaldischargestatus":"TEXT"}', "Schema sẵn sàng cho AI", 0),
        ]
        cursor.executemany("""
        INSERT INTO schema_versions (table_name, version, columns_json, change_type, is_breaking)
        VALUES (?, ?, ?, ?, ?);
        """, sample_schemas)

    # Dữ liệu mẫu Lineage (Truy vết nguồn gốc)
    cursor.execute("SELECT COUNT(*) FROM lineage_edges;")
    if cursor.fetchone()[0] == 0:
        sample_lineages = [
            ("raw_patient_hospital_A", "patientunitstayid", "standardized_patients", "patient_id", "mapping trực tiếp"),
            ("raw_patient_hospital_B", "patientunitstayid", "standardized_patients", "patient_id", "mapping trực tiếp"),
            ("raw_patient_hospital_C", "patientunitstayid", "standardized_patients", "patient_id", "mapping trực tiếp"),
            ("raw_patient_hospital_B", "admissionweight", "standardized_patients", "weight_kg", "ép số thực, ngoài khoảng hợp lý -> để trống"),
            ("standardized_patients", "patient_id", "ai_ready_encounters", "patient_hash", "giả danh hóa HMAC-SHA256"),
            ("standardized_patients", "weight_kg", "ai_ready_encounters", "weight_kg", "ép số thực"),
            ("standardized_patients", "age", "ai_ready_encounters", "age", "chuẩn hóa số nguyên"),
            ("standardized_patients", "gender", "ai_ready_encounters", "gender", "mã hóa M/F"),
        ]
        cursor.executemany("""
        INSERT INTO lineage_edges (source_table, source_column, target_table, target_column, transformation)
        VALUES (?, ?, ?, ?, ?);
        """, sample_lineages)

    # Dữ liệu mẫu vi phạm (Violations - lỗi gây hỏng tô đỏ)
    cursor.execute("SELECT COUNT(*) FROM violations;")
    if cursor.fetchone()[0] == 0:
        sample_violations = [
            ("SCHEMA_MUTATION", "BREAKING", "Bệnh viện B", "raw_patient_hospital_B", "ai_ready_encounters", "đã chặn", "Đổi tên cột bắt buộc 'admissionweight' thành 'weight'. Không khớp hợp đồng dữ liệu."),
            ("VALUE_OUT_OF_RANGE", "WARNING", "Bệnh viện A", "raw_patient_hospital_A", "ai_ready_vitals", "cảnh báo", "Phát hiện chỉ số nhịp tim = 500 bpm vượt ngưỡng hợp lý [20-300 bpm] theo chuẩn Kahn."),
        ]
        cursor.executemany("""
        INSERT INTO violations (error_type, severity, hospital, affected_table, affected_ai_table, action, details)
        VALUES (?, ?, ?, ?, ?, ?, ?);
        """, sample_violations)

    # Dữ liệu mẫu Audit Log (ghi qua chuỗi băm như mọi dòng audit khác)
    cursor.execute("SELECT COUNT(*) FROM audit_log;")
    if cursor.fetchone()[0] == 0:
        sample_audit = [
            ("2026-10-16 08:00:00", "admin_system", "init_system", "metadata.db", "SUCCESS"),
            ("2026-10-16 08:30:00", "engineer_alice", "read", "raw_patient_hospital_A", "ALLOWED"),
            ("2026-10-16 09:15:00", "pipeline_worker", "check_gate", "raw_patient_hospital_B", "BLOCKED"),
            ("2026-10-16 10:00:00", "researcher_bob", "read", "ai_ready_encounters", "ALLOWED"),
            ("2026-10-16 10:05:00", "researcher_bob", "read", "raw_patient_hospital_A", "DENIED"),
        ]
        for dong in sample_audit:
            _chen_dong_audit(conn, *dong)

    conn.commit()


if __name__ == "__main__":
    db_file = init_database()
    print(f"[OK] Đã khởi tạo thành công metadata database tại: {db_file}")

"""
Danh sách thao tác governance-api cung cấp: tên thao tác -> hàm của nền tảng (governance/, catalog_access/).

Mỗi thao tác là một endpoint POST /api/v1/<nhóm>/<tên> nhận JSON là các tham số có tên của hàm, trả về
{"ket_qua": ..., "nhat_ky": "..."} (nhat_ky: thông báo hàm in ra, bên gọi in lại ở phía mình).

Quyền:
  doc       mọi danh tính đã xác thực (người dùng dashboard, dịch vụ)
  dich_vu   chỉ dịch vụ (pipeline, lập lịch): ghi provenance, vi phạm, lineage, kết quả cổng kiểm tra
  nguoi     người dùng hoặc dịch vụ; tham số `nguoi` (người duyệt / người đọc) bị thay bằng tên trong token người dùng
            (dịch vụ được nhân danh người khác, ví dụ kịch bản demo đọc thử với tư cách researcher_bob)
  audit     như doc nhưng người dùng phải có quyền xem sổ audit (can_view_audit)
"""

from dataclasses import dataclass
from typing import Callable, Optional

from catalog_access import access, audit, catalog
from catalog_access.auth import authenticate
from governance import (catalog_reconcile, config_admin, config_store, contracts, gates, lineage, openlineage_ingest,
                        pipeline_drift, profiling, provenance, readiness, schema_registry, sources, tiep_nhan,
                        tiep_nhan_goc, violation_engine)


@dataclass(frozen=True)
class ThaoTac:
    ten: str                     # "nhom.ten_ham"
    ham: Callable
    quyen: str = "doc"
    nguoi: Optional[str] = None  # tên tham số mang danh tính người thực hiện (quyền "nguoi")
    mo_ta: str = ""
    nhom_the: str = ""           # nhóm hiển thị trên trang /docs


# ---------------------------------------------------------------------------
# Hàm riêng của API (bọc các hàm nền tảng cho gọn với bên gọi)
# ---------------------------------------------------------------------------

def access_decide(nguoi_dung: str, bang: str, action: str = "read", db_path: Optional[str] = None) -> dict:
    """
    Quyết định truy cập: kiểm tra phân quyền (ghi audit ALLOWED / DENIED; từ chối -> AccessDenied), trả về vị trí bảng
    trong catalog và các cột nhạy cảm người này không được xem. Bên gọi tự đọc kho rồi ẩn các cột đó.
    """
    access.require_access(nguoi_dung, bang, action, db_path=db_path)
    thong_tin = catalog.get_dataset(bang, db_path) or {}
    nhay_cam = [c.strip() for c in (thong_tin.get("sensitive_columns") or "").split(",") if c.strip()]
    an = access.get_hidden_columns(nguoi_dung, nhay_cam) if action in access.HANH_DONG_DOC else []
    return {"file_path": thong_tin.get("file_path") or "", "an": an, "tier": access.get_table_tier(bang, db_path)}


def access_log_mask(nguoi_dung: str, bang: str, cac_cot: list, db_path: Optional[str] = None) -> int:
    """Bên đọc đã ẩn các cột nhạy cảm `cac_cot` -> ghi audit 'mask:<các cột>'."""
    return audit.log_event(ai=nguoi_dung, hanh_dong=f"mask:{','.join(cac_cot)}", bang=bang, ket_qua="SUCCESS",
                           db_path=db_path)


def access_policies() -> dict:
    """Cấu hình phân quyền hiện hành, KHÔNG kèm băm mật khẩu."""
    return {k: v for k, v in access.load_policies().items() if k != "passwords"}


def access_role_info(nguoi_dung: str) -> dict:
    return access.get_role_info(nguoi_dung)


def contracts_all() -> list:
    return contracts.load_contracts()


def contracts_config_version() -> str:
    return provenance.get_config_version()


def lineage_graph(db_path: Optional[str] = None):
    return lineage.build_graph(db_path)


def lineage_receive(su_kien: dict, db_path: Optional[str] = None) -> dict:
    return openlineage_ingest.receive_event(su_kien, db_path)


def auth_login(nguoi_dung: str, mat_khau: str, db_path: Optional[str] = None) -> Optional[dict]:
    """Đăng nhập (ghi audit login ALLOWED / DENIED). Đúng -> {"token", "nguoi_dung", "vai_tro"}; sai -> None."""
    from governance_api.xac_thuc import tao_token

    if not authenticate(nguoi_dung, mat_khau, db_path=db_path):
        return None
    ten = nguoi_dung.strip().lower()
    return {"token": tao_token(ten), "nguoi_dung": ten, "vai_tro": access.get_role_info(ten)}


def profiles_load(cac_checksum: list, hop_dong: Optional[dict], db_path: Optional[str] = None) -> dict:
    return profiling.load_cached_profiles(cac_checksum, hop_dong, db_path)


def profiles_save(theo_checksum: dict, hop_dong: Optional[dict], db_path: Optional[str] = None) -> None:
    profiling.save_profiles(theo_checksum, hop_dong, db_path)


# ---------------------------------------------------------------------------
# Danh sách
# ---------------------------------------------------------------------------

_DS = [
    # Cấu hình có phiên bản (hợp đồng, nguồn, phân quyền)
    ThaoTac("contracts.all", contracts_all, mo_ta="Mọi hợp đồng dữ liệu hiện hành", nhom_the="Cấu hình"),
    ThaoTac("contracts.find", contracts.find_contract, mo_ta="Hợp đồng áp dụng cho một bảng", nhom_the="Cấu hình"),
    ThaoTac("contracts.config_version", contracts_config_version, mo_ta="Phiên bản cấu hình hợp đồng hiện hành",
            nhom_the="Cấu hình"),
    # Quản trị cấu hình (trang Cấu hình của dashboard): chỉ vai trò data_engineer, xem governance/config_admin.py
    ThaoTac("config.history", config_admin.lich_su, "nguoi", "nguoi", "Lịch sử phiên bản tài liệu cấu hình",
            "Cấu hình"),
    ThaoTac("config.get", config_admin.xem, "nguoi", "nguoi",
            "Một phiên bản tài liệu cấu hình (phân quyền: không kèm băm mật khẩu)", "Cấu hình"),
    ThaoTac("config.validate", config_admin.kiem_tra, "nguoi", "nguoi",
            "Kiểm tra tài liệu cấu hình như khi lưu, không lưu", "Cấu hình"),
    ThaoTac("config.put", config_admin.ghi, "nguoi", "nguoi", "Ghi phiên bản mới của tài liệu cấu hình (cần lý do)",
            "Cấu hình"),
    ThaoTac("config.users", config_admin.nguoi_dung, "nguoi", "nguoi", "Tài khoản và vai trò (không kèm mật khẩu)",
            "Cấu hình"),
    ThaoTac("config.user_set", config_admin.dat_nguoi_dung, "nguoi", "nguoi",
            "Thêm tài khoản hoặc đổi vai trò (máy chủ băm mật khẩu)", "Cấu hình"),
    ThaoTac("config.user_password", config_admin.dat_mat_khau, "nguoi", "nguoi", "Đặt lại mật khẩu một tài khoản",
            "Cấu hình"),
    ThaoTac("config.user_remove", config_admin.xoa_nguoi_dung, "nguoi", "nguoi", "Xóa một tài khoản", "Cấu hình"),
    ThaoTac("sources.all", sources.load_sources, mo_ta="Sổ đăng ký nguồn hiện hành", nhom_the="Cấu hình"),
    ThaoTac("sources.describe", sources.describe_source,
            mo_ta="Bảng ánh xạ tham số gốc -> cột chuẩn và các cột khác nghĩa của một nguồn", nhom_the="Cấu hình"),
    ThaoTac("sources.check_semantics", sources.check_source_semantics, "dich_vu",
            mo_ta="Cảnh báo nguồn định nghĩa cột khác hợp đồng", nhom_the="Cấu hình"),

    # Điểm nối 1: cổng kiểm tra (pipeline gửi HỒ SƠ, không gửi dữ liệu)
    ThaoTac("gates.check", gates.check_gate, "dich_vu",
            mo_ta="gate1 / gate2 trên hồ sơ của một lô: qua hay bị chặn", nhom_the="Cổng kiểm tra"),
    ThaoTac("readiness.check", readiness.check_readiness_stats, "dich_vu",
            mo_ta="gate3 trên số liệu tổng hợp của bảng AI-ready", nhom_the="Cổng kiểm tra"),
    ThaoTac("readiness.reports", readiness.get_readiness_reports, mo_ta="Báo cáo gate3 + datasheet",
            nhom_the="Cổng kiểm tra"),
    ThaoTac("drift.previous_for_subset", pipeline_drift.previous_version_for_subset, "dich_vu",
            mo_ta="Phiên bản trước cần so từng phần (code đổi + đầu vào đổi)", nhom_the="Cổng kiểm tra"),
    ThaoTac("drift.check", pipeline_drift.check_pipeline_drift, "dich_vu",
            mo_ta="Phát hiện code pipeline đổi làm đầu ra lệch", nhom_the="Cổng kiểm tra"),
    ThaoTac("drift.approve_code", pipeline_drift.approve_code_version, "nguoi", "nguoi_duyet",
            "Duyệt phiên bản code cố ý đổi đầu ra", "Cổng kiểm tra"),
    ThaoTac("drift.approve_config", pipeline_drift.approve_config_version, "nguoi", "nguoi_duyet",
            "Duyệt phiên bản cấu hình cố ý đổi đầu ra", "Cổng kiểm tra"),
    ThaoTac("drift.code_approvals", pipeline_drift.get_code_approvals, mo_ta="Phiên bản code đã duyệt",
            nhom_the="Cổng kiểm tra"),
    ThaoTac("drift.config_approvals", pipeline_drift.get_config_approvals, mo_ta="Phiên bản cấu hình đã duyệt",
            nhom_the="Cổng kiểm tra"),
    ThaoTac("profiles.load", profiles_load, "dich_vu", mo_ta="Hồ sơ đã tính theo checksum file",
            nhom_the="Cổng kiểm tra"),
    ThaoTac("profiles.save", profiles_save, "dich_vu", mo_ta="Lưu hồ sơ vừa tính", nhom_the="Cổng kiểm tra"),
    ThaoTac("schema.latest", schema_registry.get_latest_schema, mo_ta="Schema mới nhất đã ghi của bảng",
            nhom_the="Cổng kiểm tra"),
    ThaoTac("schema.history", schema_registry.get_schema_history, mo_ta="Lịch sử schema", nhom_the="Cổng kiểm tra"),
    ThaoTac("schema.approvals", schema_registry.get_schema_approvals, mo_ta="Đổi tên cột đã duyệt",
            nhom_the="Cổng kiểm tra"),
    ThaoTac("schema.approve_rename", schema_registry.approve_rename, "nguoi", "nguoi_duyet",
            "Duyệt: cột viện gửi dưới tên mới chính là cột của hợp đồng", "Cổng kiểm tra"),

    # Điểm nối 2: lineage (OpenLineage qua HTTP)
    ThaoTac("lineage.receive", lineage_receive, "dich_vu", mo_ta="Nhận một sự kiện OpenLineage", nhom_the="Lineage"),
    ThaoTac("lineage.latest_event_id", openlineage_ingest.latest_event_id, "dich_vu", nhom_the="Lineage"),
    ThaoTac("lineage.find_event", openlineage_ingest.find_event, "dich_vu",
            mo_ta="Sự kiện COMPLETE của lệnh ghi một bảng", nhom_the="Lineage"),
    ThaoTac("lineage.ingest", openlineage_ingest.ingest_for_table, "dich_vu",
            mo_ta="Dựng cạnh mức cột của bảng vừa ghi từ sự kiện đã nhận", nhom_the="Lineage"),
    ThaoTac("lineage.record_sample", lineage.record_sample_lineage, "dich_vu",
            mo_ta="Ghi lineage viết tay (dự phòng)", nhom_the="Lineage"),
    ThaoTac("lineage.record_source", sources.record_source_lineage, "dich_vu",
            mo_ta="Ghi lineage từ dữ liệu gốc của nguồn", nhom_the="Lineage"),
    ThaoTac("lineage.edges", lineage.get_lineage_edges, mo_ta="Các cạnh lineage", nhom_the="Lineage"),
    ThaoTac("lineage.graph", lineage_graph, mo_ta="Đồ thị lineage (node-link)", nhom_the="Lineage"),
    ThaoTac("lineage.impact_paths", lineage.get_impact_paths, mo_ta="Đường đi từ một cột tới bảng AI-ready",
            nhom_the="Lineage"),
    ThaoTac("lineage.affected_ai_tables", lineage.get_affected_ai_tables, mo_ta="Bảng AI-ready bị ảnh hưởng",
            nhom_the="Lineage"),
    ThaoTac("lineage.table_tier", lineage.get_table_tier, nhom_the="Lineage"),

    # Điểm nối 3: truy cập dữ liệu (hỏi quyền, ghi audit)
    ThaoTac("access.decide", access_decide, "nguoi", "nguoi_dung",
            "Người này có được đọc / ghi bảng không, cột nào phải ẩn (ghi audit)", "Truy cập"),
    ThaoTac("access.log_mask", access_log_mask, "nguoi", "nguoi_dung", "Ghi audit việc ẩn cột", "Truy cập"),
    ThaoTac("access.policies", access_policies, mo_ta="Vai trò và quyền (không kèm mật khẩu)", nhom_the="Truy cập"),
    ThaoTac("access.role_info", access_role_info, "nguoi", "nguoi_dung", "Vai trò của một tài khoản", "Truy cập"),
    ThaoTac("audit.logs", audit.get_audit_logs, "audit", mo_ta="Sổ audit", nhom_the="Truy cập"),
    ThaoTac("audit.verify", audit.verify_audit_chain, mo_ta="Kiểm tra toàn vẹn chuỗi băm sổ audit",
            nhom_the="Truy cập"),
    ThaoTac("audit.log", audit.log_event, "dich_vu", mo_ta="Ghi một dòng audit", nhom_the="Truy cập"),

    # Catalog
    ThaoTac("catalog.register", catalog.register_dataset, "dich_vu", mo_ta="Đăng ký / cập nhật bảng",
            nhom_the="Catalog"),
    ThaoTac("ingest.submit", tiep_nhan.record_submission, "nguoi", "nguoi_gui",
            "Bệnh viện báo đã gửi một đợt raw (danh sách tệp + checksum): kiểm quyền, đăng ký catalog, ghi audit",
            "Tiếp nhận"),
    ThaoTac("ingest.record_platform", tiep_nhan.record_platform_files, "dich_vu",
            mo_ta="Nền tảng tự nạp tệp vào raw (dữ liệu demo): ghi như một lần gửi", nhom_the="Tiếp nhận"),
    ThaoTac("ingest.latest", tiep_nhan.latest_submissions,
            mo_ta="Checksum bản báo gửi mới nhất của từng tệp raw (pipeline chỉ xử lý tệp khớp)", nhom_the="Tiếp nhận"),
    ThaoTac("ingest.submissions", tiep_nhan.get_submissions, mo_ta="Các lần bệnh viện gửi dữ liệu gần nhất, kèm kết quả cổng",
            nhom_the="Tiếp nhận"),
    ThaoTac("ingest.submit_source", tiep_nhan_goc.record_source_submission, "nguoi", "nguoi_gui",
            "Bệnh viện báo đã gửi tệp gốc của một đợt vào vùng landing: kiểm quyền đúng viện, ghi audit", "Tiếp nhận"),
    ThaoTac("ingest.source_pending", tiep_nhan_goc.pending_source_batches, "dich_vu",
            mo_ta="Các đợt tệp gốc chờ pipeline chuyển đổi", nhom_the="Tiếp nhận"),
    ThaoTac("ingest.source_finish", tiep_nhan_goc.finish_source_batch, "dich_vu",
            mo_ta="Pipeline báo kết quả chuyển đổi một đợt tệp gốc (CONVERTED / FAILED kèm lý do)", nhom_the="Tiếp nhận"),
    ThaoTac("ingest.source_requeue", tiep_nhan_goc.requeue_source_batch, "dich_vu",
            mo_ta="Yêu cầu chuyển đổi lại một đợt tệp gốc", nhom_the="Tiếp nhận"),
    ThaoTac("ingest.source_submissions", tiep_nhan_goc.get_source_submissions,
            mo_ta="Các lần gửi tệp gốc gần nhất kèm trạng thái chuyển đổi", nhom_the="Tiếp nhận"),
    ThaoTac("catalog.list", catalog.list_datasets, mo_ta="Danh mục bảng", nhom_the="Catalog"),
    ThaoTac("catalog.get", catalog.get_dataset, mo_ta="Thông tin một bảng", nhom_the="Catalog"),
    ThaoTac("catalog.reconcile", catalog_reconcile.reconcile_catalog, "dich_vu",
            mo_ta="Đối chiếu kho với catalog (bảng chưa đăng ký)", nhom_the="Catalog"),

    # Provenance
    ThaoTac("provenance.start_run", provenance.start_run, "dich_vu", mo_ta="Mở lần chạy pipeline",
            nhom_the="Provenance"),
    ThaoTac("provenance.finish_run", provenance.finish_run, "dich_vu", mo_ta="Đóng lần chạy", nhom_the="Provenance"),
    ThaoTac("provenance.record_batch", provenance.record_batch, "dich_vu", mo_ta="Ghi một lô nguồn",
            nhom_the="Provenance"),
    ThaoTac("provenance.record_version", provenance.record_dataset_version, "dich_vu",
            mo_ta="Ghi một phiên bản bảng đầu ra", nhom_the="Provenance"),
    ThaoTac("provenance.record_unchanged", provenance.record_unchanged_version, "dich_vu",
            mo_ta="Ghi lần chạy giữ nguyên bảng", nhom_the="Provenance"),
    ThaoTac("provenance.verify_input", provenance.verify_input, "dich_vu",
            mo_ta="Đầu vào có đúng do pipeline tạo không (theo checksum)", nhom_the="Provenance"),
    ThaoTac("provenance.last_checksums", provenance.last_checksums, nhom_the="Provenance"),
    ThaoTac("provenance.config_changes", provenance.config_changes, nhom_the="Provenance"),
    ThaoTac("provenance.runs", provenance.get_runs, mo_ta="Các lần chạy", nhom_the="Provenance"),
    ThaoTac("provenance.scheduler_state", provenance.scheduler_state,
            mo_ta="Lần chạy gần nhất + đổi tên, phiên bản code vừa duyệt (bộ lập lịch quyết định có chạy không)",
            nhom_the="Provenance"),
    ThaoTac("provenance.latest_standardized_runs", provenance.latest_standardized_runs, nhom_the="Provenance"),
    ThaoTac("provenance.delta_history", provenance.delta_history,
            mo_ta="Lịch sử phiên bản Delta Lake của một bảng (time travel)", nhom_the="Provenance"),
    ThaoTac("provenance.blocking_counts", provenance.blocking_counts_by_run,
            mo_ta="Số lỗi chặn của mỗi lần chạy gần đây", nhom_the="Provenance"),
    ThaoTac("provenance.batches", provenance.get_batches, mo_ta="Các lô của một lần chạy", nhom_the="Provenance"),
    ThaoTac("provenance.batches_by_id", provenance.get_batches_by_id, nhom_the="Provenance"),
    ThaoTac("provenance.direct_input_batches", provenance.direct_input_batches, nhom_the="Provenance"),
    ThaoTac("provenance.versions", provenance.get_dataset_versions, mo_ta="Các phiên bản bảng", nhom_the="Provenance"),
    ThaoTac("provenance.latest_version", provenance.get_latest_version, nhom_the="Provenance"),
    ThaoTac("provenance.trace", provenance.trace_version, mo_ta="Cây nguồn gốc của một phiên bản",
            nhom_the="Provenance"),
    ThaoTac("provenance.source_batches", provenance.source_batches, mo_ta="Lô nguồn của một phiên bản",
            nhom_the="Provenance"),
    ThaoTac("provenance.verify_version", provenance.verify_version,
            mo_ta="Tính lại checksum, phát hiện bảng bị sửa ngoài pipeline", nhom_the="Provenance"),

    # Vi phạm
    ThaoTac("violations.report", violation_engine.report_violation, "dich_vu", mo_ta="Ghi một vi phạm",
            nhom_the="Vi phạm"),
    ThaoTac("violations.list", violation_engine.get_violations, mo_ta="Danh sách vi phạm", nhom_the="Vi phạm"),
    ThaoTac("violations.summary", violation_engine.summarize, nhom_the="Vi phạm"),
    ThaoTac("violations.update_affected_ai_tables", violation_engine.update_affected_ai_tables, "dich_vu",
            nhom_the="Vi phạm"),
    ThaoTac("violations.acknowledge", violation_engine.acknowledge_violations, "nguoi", "nguoi_duyet",
            "Chấp nhận rủi ro cho cảnh báo", "Vi phạm"),
    ThaoTac("violations.revoke", violation_engine.revoke_acknowledgement, "nguoi", "nguoi_duyet",
            "Bỏ chấp nhận rủi ro", "Vi phạm"),
    ThaoTac("violations.acknowledgements", violation_engine.get_acknowledgements, nhom_the="Vi phạm"),
]

THAO_TAC: dict[str, ThaoTac] = {t.ten: t for t in _DS}

# Đăng nhập: không cần token
DANG_NHAP = ThaoTac("auth.login", auth_login, mo_ta="Đăng nhập, nhận token", nhom_the="Xác thực")

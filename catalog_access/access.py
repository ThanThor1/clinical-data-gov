"""
Module Kiểm soát Phân quyền Truy cập (RBAC - Role-Based Access Control)
Phụ trách bởi: Người 3 (Catalog, Phân quyền, Audit & Báo cáo)

Nhiệm vụ:
- Cung cấp hàm check_access(nguoi_dung, bang) cho cả nhóm gọi.
- Xác thực quyền truy cập dựa trên các vai trò cấu hình trong policies.yaml:
  1. Kỹ sư dữ liệu (data_engineer): đọc/ghi mọi tầng (raw, standardized, ai_ready).
  2. Chuyên viên phân tích (analyst): đọc standardized + ai_ready, cột nhạy cảm bị ẩn.
  3. Nhà nghiên cứu (researcher): chỉ đọc được tầng ai_ready.
  4. Khách (guest): chỉ xem catalog, bị từ chối mọi tầng dữ liệu.
- Tự động ghi nhận mọi lần truy cập (thành công hoặc bị từ chối) vào sổ audit_log.
- require_access(...): như check_access nhưng ném AccessDenied khi bị từ chối
  (lớp đọc/ghi dữ liệu catalog_access/data_access.py dùng hàm này).
"""

import os
import sys
from typing import Any, Dict, List, Optional
import yaml

# Thêm thư mục gốc dự án vào sys.path nếu cần
current_dir = os.path.dirname(os.path.abspath(__file__))
parent_dir = os.path.dirname(current_dir)
if parent_dir not in sys.path:
    sys.path.insert(0, parent_dir)

from catalog_access.init_db import get_db_connection
from catalog_access.audit import log_event

DEFAULT_POLICY_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), "policies.yaml"))

# policies.yaml được đọc lại chỉ khi file thay đổi (pipeline kiểm tra quyền hàng trăm lần mỗi lần chạy)
_CHINH_SACH_DA_DOC: Dict[str, Any] = {}

HANH_DONG_DOC = ("read", "select", "query")
HANH_DONG_GHI = ("write", "update", "delete", "insert")


# Cùng một lớp với lỗi SDK dựng lại từ phản hồi 403 của governance-api: bắt AccessDenied ở phía nào cũng được
from governance_client.loi import AccessDenied  # noqa: E402,F401


def load_policies(policy_path: Optional[str] = None) -> Dict[str, Any]:
    """
    Tập luật phân quyền hiện hành: kho cấu hình có phiên bản (governance/config_store.py, tài liệu policies.yaml);
    `policy_path` / biến môi trường POLICIES_FILE -> đọc thẳng tệp đó.
    """
    from governance import config_store

    if policy_path and not os.path.exists(policy_path):
        raise FileNotFoundError(f"Không tìm thấy file chính sách phân quyền tại: {policy_path}")
    khoa, tai_lieu = config_store.documents("policies", policy_path)
    if not tai_lieu:
        raise FileNotFoundError("Chưa có cấu hình phân quyền (policies.yaml) trong kho cấu hình")
    da_doc = _CHINH_SACH_DA_DOC.get(khoa)
    if da_doc is None or da_doc[0] is not tai_lieu:
        da_doc = _CHINH_SACH_DA_DOC[khoa] = (tai_lieu, yaml.safe_load(next(iter(tai_lieu.values()))))
    return da_doc[1]


def resolve_role(user_identifier: str, policies: Optional[Dict[str, Any]] = None) -> str:
    """
    Vai trò của một tài khoản: CHỈ tra mục `users` trong policies.yaml.
    Tên vai trò ("data_engineer", "Kỹ sư dữ liệu", ...) không phải tài khoản -> không được nhận vai trò đó,
    nếu không ai gõ tên vai trò cũng có toàn quyền và audit_log không ghi được người thật.
    Không có trong `users` thì thử `user_patterns` (mẫu tên, ví dụ "benh_vien_*" cho tài khoản từng bệnh viện).
    Tài khoản không có trong danh sách -> default_role (mặc định guest, bị từ chối mọi tầng dữ liệu).
    """
    import fnmatch

    if not policies:
        policies = load_policies()

    user_clean = str(user_identifier).strip().lower()
    users_map = policies.get("users", {})
    if user_clean in users_map:
        return users_map[user_clean]
    for mau, vai_tro in (policies.get("user_patterns") or {}).items():
        if fnmatch.fnmatchcase(user_clean, str(mau).lower()):
            return vai_tro
    return policies.get("default_role", "guest")


TIEN_TO_TAI_KHOAN_VIEN = "benh_vien_"


def hospital_of_account(nguoi_dung: str) -> Optional[str]:
    """'benh_vien_146' -> '146'; tài khoản không phải của một bệnh viện -> None."""
    ten = str(nguoi_dung).strip().lower()
    return ten[len(TIEN_TO_TAI_KHOAN_VIEN):] or None if ten.startswith(TIEN_TO_TAI_KHOAN_VIEN) else None


def get_role_info(nguoi_dung: str, policies: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Thông tin vai trò của người dùng (kèm khóa 'role'); vai trò không tồn tại -> không có quyền gì."""
    policies = policies or load_policies()
    role_key = resolve_role(nguoi_dung, policies)
    return {"role": role_key, **policies.get("roles", {}).get(role_key, {})}


def get_table_tier(table_name: str, db_path: Optional[str] = None) -> str:
    """
    Xác định tầng dữ liệu (tier) của bảng:
    1. Tra cứu trong bảng datasets của metadata.db
    2. Nếu chưa đăng ký, suy luận theo tiền tố tên bảng (raw_, standardized_, ai_ready_)
    """
    table_clean = table_name.strip()
    try:
        conn = get_db_connection(db_path)
        cursor = conn.cursor()
        cursor.execute("SELECT tier FROM datasets WHERE name = ?;", (table_clean,))
        row = cursor.fetchone()
        conn.close()
        if row and row["tier"]:
            return row["tier"].lower()
    except Exception:
        pass

    # Quy tắc suy luận dự phòng dựa vào tên bảng
    lower_name = table_clean.lower()
    if lower_name.startswith("raw") or "hospital_" in lower_name:
        return "raw"
    if lower_name.startswith("standardized") or "std_" in lower_name:
        return "standardized"
    if lower_name.startswith("ai_ready") or "ml_" in lower_name:
        return "ai_ready"

    # Không đoán được -> coi như tầng thô (chặt nhất)
    return "raw"


def evaluate_access(
    nguoi_dung: str,
    bang: str,
    action: str = "read",
    policy_path: Optional[str] = None,
    db_path: Optional[str] = None
) -> Dict[str, Any]:
    """
    Quyết định cho phép hay từ chối, KHÔNG ghi audit.
    Trả về dict: allowed (bool), reason (str), role, tier.
    """
    policies = load_policies(policy_path)
    role_info = get_role_info(nguoi_dung, policies)
    role_key = role_info["role"]
    ten_vai_tro = role_info.get("display_name", role_key)

    allowed_tiers = role_info.get("allowed_tiers", [])
    tier = get_table_tier(bang, db_path)

    if action == "view_catalog":
        is_allowed = "catalog" in allowed_tiers
        reason = "Đọc danh mục catalog" if is_allowed else "Không có quyền xem catalog"
    elif role_info.get("own_hospital_only") and not (
            hospital_of_account(nguoi_dung) and bang.lower().endswith(f"_hospital_{hospital_of_account(nguoi_dung)}")):
        is_allowed = False
        reason = (f"Từ chối: Vai trò [{ten_vai_tro}] chỉ được động vào dữ liệu của chính viện mình "
                  f"(tài khoản '{nguoi_dung}', bảng '{bang}')")
    elif tier not in allowed_tiers:
        is_allowed = False
        reason = f"Từ chối vi phạm bảo mật: Vai trò [{ten_vai_tro}] bị cấm truy cập dữ liệu tầng [{tier}] (bảng '{bang}')"
    elif action in HANH_DONG_DOC and role_info.get("can_read", False):
        is_allowed = True
        reason = f"Được phép: Vai trò [{ten_vai_tro}] có quyền đọc tầng [{tier}]"
    elif action in HANH_DONG_GHI and role_info.get("can_write", False):
        is_allowed = True
        reason = f"Được phép: Vai trò [{ten_vai_tro}] có quyền ghi tầng [{tier}]"
    else:
        is_allowed = False
        reason = f"Từ chối: Vai trò [{ten_vai_tro}] không có quyền thực hiện hành động '{action}'"

    return {"allowed": is_allowed, "reason": reason, "role": role_key, "tier": tier}


def check_access(
    nguoi_dung: str,
    bang: str,
    action: str = "read",
    policy_path: Optional[str] = None,
    db_path: Optional[str] = None,
    auto_audit: bool = True
) -> bool:
    """
    Kiểm tra quyền truy cập của người dùng trên bảng dữ liệu.
    Đây là hàm chuẩn dùng chung cho cả nhóm theo phân công trong PDF.

    Tham số:
        nguoi_dung (str): Tên tài khoản trong policies.yaml (e.g. 'researcher_bob'); tài khoản lạ -> guest.
        bang (str): Tên bảng dữ liệu cần truy cập (e.g. 'raw_patient_hospital_B', 'ai_ready_icu_mortality').
        action (str): Hành động yêu cầu ('read', 'write', 'view_catalog'). Mặc định là 'read'.
        policy_path (str, optional): Đường dẫn policies.yaml.
        db_path (str, optional): Đường dẫn metadata.db.
        auto_audit (bool): Tự động ghi vào sổ audit log (mặc định True).

    Trả về:
        bool: True nếu được phép, False nếu bị từ chối.
    """
    quyet_dinh = evaluate_access(nguoi_dung, bang, action, policy_path, db_path)

    # Tự động ghi vào sổ audit log
    if auto_audit:
        try:
            log_event(
                ai=nguoi_dung,
                hanh_dong=f"{action}:{quyet_dinh['tier']}",
                bang=bang,
                ket_qua="ALLOWED" if quyet_dinh["allowed"] else "DENIED",
                db_path=db_path
            )
        except Exception as e:
            print(f"[Warning] Không thể ghi audit log: {e}")

    return quyet_dinh["allowed"]


def require_access(
    nguoi_dung: str,
    bang: str,
    action: str = "read",
    policy_path: Optional[str] = None,
    db_path: Optional[str] = None
) -> Dict[str, Any]:
    """
    Như check_access (có ghi audit) nhưng ném AccessDenied khi bị từ chối.
    Dùng ở mọi chỗ đọc/ghi dữ liệu thật để quyền được THỰC THI chứ không chỉ để tham khảo.
    """
    quyet_dinh = evaluate_access(nguoi_dung, bang, action, policy_path, db_path)
    log_event(
        ai=nguoi_dung,
        hanh_dong=f"{action}:{quyet_dinh['tier']}",
        bang=bang,
        ket_qua="ALLOWED" if quyet_dinh["allowed"] else "DENIED",
        db_path=db_path
    )
    if not quyet_dinh["allowed"]:
        raise AccessDenied(nguoi_dung, bang, action, quyet_dinh["reason"])
    return quyet_dinh


def get_hidden_columns(
    nguoi_dung: str,
    sensitive_columns: List[str],
    policy_path: Optional[str] = None
) -> List[str]:
    """Các cột nhạy cảm phải ẩn với người dùng này (vai trò không có can_view_sensitive)."""
    role_info = get_role_info(nguoi_dung, load_policies(policy_path))
    if role_info.get("can_view_sensitive", False):
        return []
    return [c for c in sensitive_columns if c]


def can_view_audit(nguoi_dung: str, policy_path: Optional[str] = None) -> bool:
    """Người dùng có được xem sổ audit_log không (policies.yaml: can_view_audit)."""
    return bool(get_role_info(nguoi_dung, load_policies(policy_path)).get("can_view_audit", False))


if __name__ == "__main__":
    # Test phân quyền trực tiếp:
    print("--- KIỂM TRA PHÂN QUYỀN (RBAC) ---")

    # 1. Kỹ sư dữ liệu đọc tầng raw -> ALLOWED
    r1 = check_access("engineer_alice", "raw_patient_hospital_A")
    print(f"Kỹ sư dữ liệu đọc raw_patient_hospital_A: {'ĐƯỢC PHÉP' if r1 else 'TỪ CHỐI'}")

    # 2. Nhà nghiên cứu đọc dữ liệu AI-ready -> ALLOWED
    r2 = check_access("researcher_bob", "ai_ready_icu_mortality")
    print(f"Nhà nghiên cứu đọc ai_ready_icu_mortality: {'ĐƯỢC PHÉP' if r2 else 'TỪ CHỐI'}")

    # 3. Nhà nghiên cứu đọc dữ liệu thô (raw) -> DENIED (Đúng tiêu chí nghiệm thu)
    r3 = check_access("researcher_bob", "raw_patient_hospital_B")
    print(f"Nhà nghiên cứu đọc raw_patient_hospital_B: {'ĐƯỢC PHÉP' if r3 else 'TỪ CHỐI (Ghi vào audit log)'}")

    # 4. Khách đọc bảng dữ liệu -> DENIED
    r4 = check_access("guest_charlie", "standardized_patients")
    print(f"Khách đọc standardized_patients: {'ĐƯỢC PHÉP' if r4 else 'TỪ CHỐI'}")

    # 5. Chuyên viên phân tích đọc standardized -> ALLOWED nhưng cột patient_id bị ẩn
    r5 = check_access("analyst_dave", "standardized_patients")
    print(f"Chuyên viên phân tích đọc standardized_patients: {'ĐƯỢC PHÉP' if r5 else 'TỪ CHỐI'}, "
          f"cột bị ẩn: {get_hidden_columns('analyst_dave', ['patient_id'])}")

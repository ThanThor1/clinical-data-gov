"""Phân quyền, sổ audit, đăng nhập qua governance-api (đọc / ghi dữ liệu có hỏi quyền: governance_client/kho.py)."""

from __future__ import annotations

from typing import Any, Optional

from governance_client import ket_noi
from governance_client.catalog import _df
from governance_client.loi import AccessDenied  # noqa: F401


def load_policies(db_path: Optional[str] = None) -> dict:
    """Vai trò và quyền hiện hành (không kèm băm mật khẩu)."""
    return ket_noi.goi("access.policies", db_path=db_path)


def get_role_info(nguoi_dung: str, db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("access.role_info", nguoi_dung=nguoi_dung, db_path=db_path)


def can_view_audit(nguoi_dung: str, db_path: Optional[str] = None) -> bool:
    return bool(get_role_info(nguoi_dung, db_path).get("can_view_audit"))


def log_event(ai: str, hanh_dong: str, bang: str = "", ket_qua: str = "SUCCESS", db_path: Optional[str] = None) -> int:
    return ket_noi.goi("audit.log", ai=ai, hanh_dong=hanh_dong, bang=bang, ket_qua=ket_qua, db_path=db_path)


def get_audit_logs(limit: int = 200, ai: Optional[str] = None, actor: Optional[str] = None,
                   ket_qua: Optional[str] = None, result: Optional[str] = None, run_id: Optional[str] = None,
                   db_path: Optional[str] = None, as_df: bool = False) -> Any:
    kq = ket_noi.goi("audit.logs", limit=limit, ai=ai or actor, ket_qua=ket_qua or result, run_id=run_id,
                     as_df=as_df, db_path=db_path)
    return _df(kq) if as_df else kq


def verify_audit_chain(db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("audit.verify", db_path=db_path)


def authenticate(nguoi_dung: str, mat_khau: str, db_path: Optional[str] = None) -> Optional[dict]:
    """Đăng nhập: đúng -> {"token", "nguoi_dung", "vai_tro"}; sai -> None."""
    return ket_noi.dang_nhap(nguoi_dung, mat_khau, db_path)

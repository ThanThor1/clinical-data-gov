"""
Quản trị kho cấu hình (hợp đồng, sổ nguồn, phân quyền) qua governance-api: dùng cho trang Cấu hình của dashboard.

Chỉ vai trò data_engineer gọi được (API trả 403 với vai trò khác). Danh tính người sửa lấy từ token, không truyền tay.
Phân quyền: nội dung đọc về không có mục passwords; đặt / đổi mật khẩu đi qua `dat_nguoi_dung` / `dat_mat_khau`.
"""

from __future__ import annotations

from typing import Optional

from governance_client import ket_noi
from governance_client.hop_dong import lam_moi

LOAI = {"contracts": "Hợp đồng dữ liệu", "sources": "Sổ đăng ký nguồn", "policies": "Phân quyền"}


def lich_su(kind: str, name: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Lịch sử phiên bản (mới nhất trước), không kèm nội dung."""
    return ket_noi.goi("config.history", kind=kind, name=name, db_path=db_path)


def xem(kind: str, name: str, version: Optional[int] = None, db_path: Optional[str] = None) -> Optional[dict]:
    return ket_noi.goi("config.get", kind=kind, name=name, version=version, db_path=db_path)


def kiem_tra(kind: str, name: str, content: str, db_path: Optional[str] = None) -> dict:
    """{"hop_le", "loi", "canh_bao", "khong_doi"}: kiểm tra như khi lưu, không lưu."""
    return ket_noi.goi("config.validate", kind=kind, name=name, content=content, db_path=db_path)


def ghi(kind: str, name: str, content: str, note: str, db_path: Optional[str] = None) -> dict:
    """Lưu phiên bản mới: {"version", "config_version", "dung_lai", "canh_bao"}; sai -> ValueError."""
    kq = ket_noi.goi("config.put", kind=kind, name=name, content=content, note=note, db_path=db_path)
    lam_moi()
    return kq


def nguoi_dung(db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("config.users", db_path=db_path)


def dat_nguoi_dung(ten: str, vai_tro: str, mat_khau: str = "", ly_do: str = "", db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("config.user_set", ten=ten, vai_tro=vai_tro, mat_khau=mat_khau, ly_do=ly_do, db_path=db_path)


def dat_mat_khau(ten: str, mat_khau: str, ly_do: str = "", db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("config.user_password", ten=ten, mat_khau=mat_khau, ly_do=ly_do, db_path=db_path)


def xoa_nguoi_dung(ten: str, ly_do: str = "", db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("config.user_remove", ten=ten, ly_do=ly_do, db_path=db_path)

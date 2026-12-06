"""Lỗi trả về từ governance-api, dựng lại thành exception bên gọi."""


class AccessDenied(PermissionError):
    """Bị từ chối truy cập theo phân quyền của nền tảng (dòng DENIED đã được ghi vào sổ audit)."""

    def __init__(self, nguoi_dung: str, bang: str, action: str, reason: str):
        super().__init__(reason)
        self.nguoi_dung = nguoi_dung
        self.bang = bang
        self.action = action
        self.reason = reason


class GovernanceAPIError(RuntimeError):
    """governance-api trả lỗi (hoặc không gọi được)."""

    def __init__(self, thong_diep: str, ma_http: int = 0, loai: str = ""):
        super().__init__(thong_diep)
        self.ma_http = ma_http
        self.loai = loai

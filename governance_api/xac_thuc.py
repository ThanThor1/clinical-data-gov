"""
Xác thực người gọi governance-api.

Hai loại danh tính:
  - người dùng (dashboard): đăng nhập POST /api/v1/auth/login bằng tài khoản + mật khẩu (mật khẩu băm PBKDF2 trong cấu
    hình phân quyền), nhận token ký HMAC-SHA256, hết hạn sau 8 giờ. Mọi thao tác nhân danh người đó (đọc bảng, duyệt
    đổi tên, chấp nhận rủi ro, ...) lấy tên từ token chứ không từ nội dung yêu cầu.
  - dịch vụ (pipeline, bộ lập lịch, Spark gửi OpenLineage): token dịch vụ cố định, đặt bằng biến môi trường
    GOVERNANCE_SERVICE_TOKEN ở cả hai phía (docker-compose). Dịch vụ được gọi các thao tác ghi provenance / vi phạm /
    lineage và được kiểm tra quyền thay cho người dùng cuối (vd. run_demo đọc bảng với tư cách researcher_bob).

Khóa ký token: biến môi trường GOVERNANCE_API_SECRET hoặc tệp GOVERNANCE_API_KEY_FILE (mặc định
.secrets/api_session.key, tự sinh lần đầu).
"""

import base64
import hashlib
import hmac
import json
import os
import time
from typing import Optional

from governance_client.khoa import get_key

THOI_HAN_GIAY = 8 * 3600
DICH_VU = "pipeline_service"


def _khoa() -> bytes:
    return get_key("GOVERNANCE_API_SECRET", "GOVERNANCE_API_KEY_FILE", "api_session.key")


def _b64(du_lieu: bytes) -> str:
    return base64.urlsafe_b64encode(du_lieu).decode("ascii").rstrip("=")


def _giai_b64(chuoi: str) -> bytes:
    return base64.urlsafe_b64decode(chuoi + "=" * (-len(chuoi) % 4))


def tao_token(nguoi_dung: str, thoi_han_giay: int = THOI_HAN_GIAY) -> str:
    noi_dung = _b64(json.dumps({"u": nguoi_dung, "exp": int(time.time()) + thoi_han_giay}).encode("utf-8"))
    chu_ky = _b64(hmac.new(_khoa(), noi_dung.encode("ascii"), hashlib.sha256).digest())
    return f"{noi_dung}.{chu_ky}"


def doc_token(token: str) -> Optional[str]:
    """Tên người dùng trong token hợp lệ, còn hạn; không hợp lệ -> None."""
    try:
        noi_dung, chu_ky = token.split(".", 1)
        dung = _b64(hmac.new(_khoa(), noi_dung.encode("ascii"), hashlib.sha256).digest())
        if not hmac.compare_digest(dung, chu_ky):
            return None
        du_lieu = json.loads(_giai_b64(noi_dung))
        if int(du_lieu["exp"]) < time.time():
            return None
        return str(du_lieu["u"])
    except (ValueError, KeyError, TypeError):
        return None


def token_dich_vu() -> str:
    """Token dịch vụ cấu hình qua GOVERNANCE_SERVICE_TOKEN ('' = chưa cấu hình, không dịch vụ nào gọi được)."""
    return os.environ.get("GOVERNANCE_SERVICE_TOKEN", "")

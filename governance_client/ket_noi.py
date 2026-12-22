"""
Kết nối tới governance-api.

    GOVERNANCE_API_URL      địa chỉ API, vd. http://governance-api:8000 (docker-compose). Không đặt -> chạy API NGAY
                            TRONG TIẾN TRÌNH (FastAPI TestClient trên DB cục bộ: test, chạy thử một máy) - vẫn đi qua
                            đúng các endpoint, chỉ không qua mạng.
    GOVERNANCE_SERVICE_TOKEN token dịch vụ của pipeline (Authorization: Bearer ...).

Người dùng dashboard đăng nhập rồi gọi trong khối `voi_token(token)`: mọi lời gọi trong khối mang token người đó.
Ứng dụng nhiều luồng (Streamlit) đặt `dat_nguon_token(ham)`: token lấy từ phiên của người dùng mỗi lần gọi, và
KHÔNG BAO GIỜ rơi về token dịch vụ (chưa đăng nhập -> API trả 401). Việc của hệ sinh thái làm từ dashboard (trang Demo
gây / gỡ lỗi giả lập trên tầng raw) phải nói rõ bằng khối `voi_token_dich_vu()`.

goi("nhom.ten", **tham_so) gửi POST /api/v1/nhom/ten kèm ngữ cảnh lần chạy (X-Run-Id, X-Batch), in lại các dòng
nền tảng in ra (nhat_ky), trả về kết quả JSON; lỗi -> AccessDenied / PermissionError / ValueError / FileNotFoundError /
GovernanceAPIError. Tham số db_path chỉ có nghĩa ở chế độ trong tiến trình (chọn DB cho API cục bộ).
"""

from __future__ import annotations

import contextvars
import os
import secrets
import sys
import threading
from contextlib import contextmanager
from typing import Any, Callable, Optional

from governance_client.loi import AccessDenied, GovernanceAPIError

TIEN_TO = "/api/v1"

# Ngữ cảnh lần chạy của pipeline (gửi kèm mỗi lời gọi)
_NGU_CANH: contextvars.ContextVar[dict] = contextvars.ContextVar("gov_ngu_canh", default={})
_TOKEN: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar("gov_token", default=None)

_KHOA = threading.Lock()
_TRONG_TIEN_TRINH: dict[str, Any] = {}          # db -> TestClient
_TOKEN_NOI_BO = "noi-bo-" + secrets.token_hex(16)
_HTTP: dict[str, Any] = {}
_NGUON_TOKEN: Optional[Callable[[], Optional[str]]] = None


def dat_nguon_token(ham: Optional[Callable[[], Optional[str]]]) -> None:
    """Hàm trả về token của người dùng hiện tại (vd. đọc st.session_state). Đặt rồi thì không dùng token dịch vụ."""
    global _NGUON_TOKEN
    _NGUON_TOKEN = ham


def api_url() -> str:
    return os.environ.get("GOVERNANCE_API_URL", "").rstrip("/")


def la_tu_xa() -> bool:
    return bool(api_url())


def ngu_canh() -> dict:
    return dict(_NGU_CANH.get())


@contextmanager
def dat_ngu_canh(run_id: Optional[str] = None, batch: Optional[str] = None):
    """Đặt ngữ cảnh lần chạy / lô (None = giữ giá trị bên ngoài)."""
    moi = ngu_canh()
    if run_id is not None:
        moi["run_id"] = run_id
    if batch is not None:
        moi["batch"] = batch
    moc = _NGU_CANH.set(moi)
    try:
        yield moi
    finally:
        _NGU_CANH.reset(moc)


@contextmanager
def voi_token(token: Optional[str]):
    """Các lời gọi trong khối mang token của người dùng đã đăng nhập (dashboard)."""
    moc = _TOKEN.set(token)
    try:
        yield
    finally:
        _TOKEN.reset(moc)


def _khach_trong_tien_trinh(db_path: Optional[str]):
    from catalog_access import init_db

    dich = db_path or init_db.DEFAULT_DB_PATH
    with _KHOA:
        khach = _TRONG_TIEN_TRINH.get(dich)
        if khach is None:
            import warnings

            with warnings.catch_warnings():      # Starlette khuyên httpx2; httpx vẫn chạy đúng
                warnings.simplefilter("ignore")
                from fastapi.testclient import TestClient

            from governance_api.app import create_app

            khach = TestClient(create_app(dich, ma_dich_vu=_TOKEN_NOI_BO, bat_nhat_ky=False),
                               raise_server_exceptions=False)
            _TRONG_TIEN_TRINH[dich] = khach
    return khach


def _khach_http():
    import httpx

    url = api_url()
    khach = _HTTP.get(url)
    if khach is None:
        khach = _HTTP[url] = httpx.Client(base_url=url, timeout=float(os.environ.get("GOVERNANCE_API_TIMEOUT", "300")))
    return khach


def _token_mac_dinh() -> str:
    if la_tu_xa():
        return os.environ.get("GOVERNANCE_SERVICE_TOKEN", "")
    return _TOKEN_NOI_BO


@contextmanager
def voi_token_dich_vu():
    """Các lời gọi trong khối mang token dịch vụ của tiến trình này, kể cả khi đã đặt dat_nguon_token."""
    with voi_token(_token_mac_dinh()):
        yield


def _gui(duong_dan: str, than: dict, db_path: Optional[str]):
    token = _TOKEN.get()
    if not token:
        token = (_NGUON_TOKEN() or "") if _NGUON_TOKEN is not None else _token_mac_dinh()
    nc = ngu_canh()
    tieu_de = {"Authorization": f"Bearer {token}"}
    if nc.get("run_id") is not None:
        tieu_de["X-Run-Id"] = nc["run_id"]
    if nc.get("batch") is not None:
        tieu_de["X-Batch"] = nc["batch"]
    khach = _khach_http() if la_tu_xa() else _khach_trong_tien_trinh(db_path)
    try:
        return khach.post(f"{TIEN_TO}{duong_dan}", json=than, headers=tieu_de)
    except Exception as loi:
        raise GovernanceAPIError(f"Không gọi được governance-api ({api_url() or 'trong tiến trình'}): {loi}") from loi


def _xu_ly_loi(phan_hoi) -> None:
    try:
        noi_dung = phan_hoi.json()
    except ValueError:
        noi_dung = {"detail": phan_hoi.text}
    loai = noi_dung.get("loi", "") if isinstance(noi_dung, dict) else ""
    chi_tiet = noi_dung.get("chi_tiet") or noi_dung.get("detail") or phan_hoi.text
    if loai == "AccessDenied":
        raise AccessDenied(noi_dung.get("nguoi_dung", ""), noi_dung.get("bang", ""), noi_dung.get("action", ""),
                           chi_tiet)
    if phan_hoi.status_code == 403 or loai == "PermissionError":
        raise PermissionError(chi_tiet)
    if loai == "ValueError" or phan_hoi.status_code in (400, 422):
        raise ValueError(chi_tiet)
    if loai == "FileNotFoundError" or phan_hoi.status_code == 404:
        raise FileNotFoundError(chi_tiet)
    raise GovernanceAPIError(f"governance-api lỗi {phan_hoi.status_code}: {chi_tiet}", phan_hoi.status_code, loai)


def goi(thao_tac: str, db_path: Optional[str] = None, **tham_so) -> Any:
    """Gọi thao tác `thao_tac` ('nhom.ten') của governance-api với các tham số có tên."""
    from governance_client.tuan_tu import sang_json

    nhom, ten = thao_tac.split(".", 1)
    phan_hoi = _gui(f"/{nhom}/{ten}", sang_json(tham_so), db_path)
    if phan_hoi.status_code >= 300:
        _xu_ly_loi(phan_hoi)
    noi_dung = phan_hoi.json()
    if noi_dung.get("nhat_ky"):
        sys.stdout.write(noi_dung["nhat_ky"])
    return noi_dung.get("ket_qua")


def dang_nhap(nguoi_dung: str, mat_khau: str, db_path: Optional[str] = None) -> Optional[dict]:
    """Đăng nhập: đúng -> {"token", "nguoi_dung", "vai_tro"}; sai -> None (lần thử được ghi audit ở nền tảng)."""
    khach = _khach_http() if la_tu_xa() else _khach_trong_tien_trinh(db_path)
    phan_hoi = khach.post(f"{TIEN_TO}/auth/login", json={"nguoi_dung": nguoi_dung, "mat_khau": mat_khau})
    if phan_hoi.status_code == 401:
        return None
    if phan_hoi.status_code >= 300:
        _xu_ly_loi(phan_hoi)
    return phan_hoi.json()["ket_qua"]


def suc_khoe(db_path: Optional[str] = None) -> dict:
    khach = _khach_http() if la_tu_xa() else _khach_trong_tien_trinh(db_path)
    return khach.get(f"{TIEN_TO}/health").json()

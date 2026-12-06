"""
governance-api: dịch vụ riêng của nền tảng governance (FastAPI).

Nền tảng giữ catalog, kho hợp đồng có phiên bản, sổ nguồn, schema registry, cổng kiểm tra, lineage, provenance,
vi phạm, phân quyền và sổ audit trong metadata-db (PostgreSQL khi triển khai). Pipeline và dashboard của hệ sinh thái
bệnh viện chỉ nói chuyện với nền tảng qua API này (thư viện governance_client), không mở DB / tệp cấu hình.

    POST /api/v1/<nhóm>/<thao tác>   gọi một thao tác (governance_api/thao_tac.py), thân là JSON các tham số
    POST /api/v1/lineage             nhận sự kiện OpenLineage thô (Spark gửi thẳng, giống Marquez)
    POST /api/v1/auth/login          đăng nhập người dùng, nhận token
    GET  /api/v1/health              tình trạng dịch vụ + loại DB
    GET  /docs                       tài liệu OpenAPI tự sinh

Ngữ cảnh lần chạy: bên gọi gửi kèm header X-Run-Id / X-Batch (lần chạy pipeline, lô đang xử lý) để vi phạm và audit
gắn đúng lần chạy, đúng lô.

Chạy: python -m governance_api            (cổng 8000; biến CLINICAL_GOV_DB chọn DB, xem catalog_access/init_db.py)
"""

from __future__ import annotations

import contextvars
import inspect
import io
import sys
from typing import Any, Optional

from fastapi import Body, FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from catalog_access.access import AccessDenied, get_role_info
from catalog_access.audit import audit_context
from catalog_access.init_db import DEFAULT_DB_PATH, init_database, is_postgres
from governance_api import xac_thuc
from governance_api.thao_tac import DANG_NHAP, THAO_TAC, ThaoTac
from governance_client.tuan_tu import sang_json

TIEN_TO = "/api/v1"
# Tham số không bao giờ nhận từ bên gọi: vị trí DB / tệp cấu hình là việc của máy chủ
THAM_SO_CAM = {"db_path", "policy_path", "contracts_dir", "sources_dir", "policies"}

_BO_DEM_IN: contextvars.ContextVar[Optional[io.StringIO]] = contextvars.ContextVar("bo_dem_in", default=None)


class _StdoutTheoYeuCau(io.TextIOBase):
    """sys.stdout chia theo yêu cầu: dòng hàm in ra trong lúc xử lý một yêu cầu được gửi trả bên gọi (nhat_ky)."""

    def __init__(self, goc):
        self._goc = goc

    def write(self, chuoi):
        bo_dem = _BO_DEM_IN.get()
        if bo_dem is not None:
            return bo_dem.write(chuoi)
        return self._goc.write(chuoi)

    def flush(self):
        self._goc.flush()

    def __getattr__(self, ten):
        return getattr(self._goc, ten)


def _cai_bat_nhat_ky() -> None:
    if not isinstance(sys.stdout, _StdoutTheoYeuCau):
        sys.stdout = _StdoutTheoYeuCau(sys.stdout)


def _chuan_tham_so(ten_tham_so: str, gia_tri: Any) -> Any:
    """JSON không có tuple: inputs = [[loại, id], ...] -> [(loại, id), ...] như pipeline vẫn truyền."""
    if ten_tham_so == "inputs" and isinstance(gia_tri, list):
        return [tuple(x) if isinstance(x, list) else x for x in gia_tri]
    return gia_tri


def create_app(db_path: Optional[str] = None, ma_dich_vu: Optional[str] = None, bat_nhat_ky: bool = True,
               khoi_tao_db: bool = True) -> FastAPI:
    """
    db_path   : metadata-db của nền tảng (mặc định CLINICAL_GOV_DB).
    ma_dich_vu: token dịch vụ (mặc định GOVERNANCE_SERVICE_TOKEN).
    bat_nhat_ky: gửi lại các dòng hàm in ra cho bên gọi (tắt khi chạy chung tiến trình với bên gọi).
    """
    dich = db_path or DEFAULT_DB_PATH
    if khoi_tao_db:
        init_database(dich, seed_sample_data=False)
    ma_dich_vu = ma_dich_vu if ma_dich_vu is not None else xac_thuc.token_dich_vu()
    if bat_nhat_ky:
        _cai_bat_nhat_ky()

    app = FastAPI(title="governance-api", version="1.0",
                  description="Nền tảng quản trị dữ liệu lâm sàng đa bệnh viện: catalog, hợp đồng, cổng kiểm tra, "
                              "lineage, provenance, vi phạm, phân quyền, audit.")

    def danh_tinh(authorization: Optional[str]) -> tuple[str, bool]:
        """(tên, là dịch vụ?) từ header Authorization; không hợp lệ -> 401."""
        if not authorization or not authorization.lower().startswith(("bearer ", "apikey ")):
            raise HTTPException(401, "Thiếu token (Authorization: Bearer ...)")
        token = authorization.split(" ", 1)[1].strip()
        if ma_dich_vu and token == ma_dich_vu:
            return xac_thuc.DICH_VU, True
        ten = xac_thuc.doc_token(token)
        if ten is None:
            raise HTTPException(401, "Token không hợp lệ hoặc đã hết hạn")
        return ten, False

    def goi(tt: ThaoTac, tham_so: dict, ten: str, la_dich_vu: bool, run_id: Optional[str], batch: Optional[str]):
        if tt.quyen == "dich_vu" and not la_dich_vu:
            raise HTTPException(403, f"Thao tác {tt.ten} chỉ dành cho dịch vụ pipeline")
        if tt.quyen == "audit" and not la_dich_vu and not get_role_info(ten).get("can_view_audit"):
            raise HTTPException(403, f"'{ten}' không được xem sổ audit")
        tham_so = {k: _chuan_tham_so(k, v) for k, v in (tham_so or {}).items() if k not in THAM_SO_CAM}
        if tt.quyen == "nguoi" and tt.nguoi and (not la_dich_vu or tt.nguoi not in tham_so):
            tham_so[tt.nguoi] = ten
        chu_ky = inspect.signature(tt.ham)
        if "db_path" in chu_ky.parameters:
            tham_so["db_path"] = dich
        try:
            chu_ky.bind(**tham_so)
        except TypeError as loi:
            raise HTTPException(422, f"Tham số không hợp lệ cho {tt.ten}: {loi}") from None
        bo_dem = io.StringIO() if bat_nhat_ky else None
        moc = _BO_DEM_IN.set(bo_dem)
        try:
            with audit_context(run_id=run_id, batch=batch):
                ket_qua = tt.ham(**tham_so)
        finally:
            _BO_DEM_IN.reset(moc)
        return {"ket_qua": sang_json(ket_qua), "nhat_ky": bo_dem.getvalue() if bo_dem else ""}

    @app.exception_handler(AccessDenied)
    async def _tu_choi(_request: Request, loi: AccessDenied):
        return JSONResponse(status_code=403, content={"loi": "AccessDenied", "chi_tiet": loi.reason,
                                                      "nguoi_dung": loi.nguoi_dung, "bang": loi.bang,
                                                      "action": loi.action})

    @app.exception_handler(PermissionError)
    async def _khong_quyen(_request: Request, loi: PermissionError):
        return JSONResponse(status_code=403, content={"loi": "PermissionError", "chi_tiet": str(loi)})

    @app.exception_handler(FileNotFoundError)
    async def _khong_thay(_request: Request, loi: FileNotFoundError):
        return JSONResponse(status_code=404, content={"loi": "FileNotFoundError", "chi_tiet": str(loi)})

    @app.exception_handler(ValueError)
    async def _sai_gia_tri(_request: Request, loi: ValueError):
        return JSONResponse(status_code=400, content={"loi": "ValueError", "chi_tiet": str(loi)})

    @app.get(f"{TIEN_TO}/health", tags=["Hệ thống"])
    def health():
        return {"trang_thai": "ok", "db": "postgresql" if is_postgres(dich) else "sqlite",
                "so_thao_tac": len(THAO_TAC)}

    @app.post(f"{TIEN_TO}/auth/login", tags=["Xác thực"], summary=DANG_NHAP.mo_ta)
    def login(than: dict = Body(..., examples=[{"nguoi_dung": "engineer_alice", "mat_khau": "..."}])):
        ket_qua = DANG_NHAP.ham(str(than.get("nguoi_dung", "")), str(than.get("mat_khau", "")), db_path=dich)
        if ket_qua is None:
            raise HTTPException(401, "Sai tài khoản hoặc mật khẩu")
        return {"ket_qua": sang_json(ket_qua), "nhat_ky": ""}

    @app.post(f"{TIEN_TO}/lineage", tags=["Lineage"],
              summary="Nhận sự kiện OpenLineage thô (Spark transport http, giống Marquez)")
    def nhan_openlineage(su_kien: dict = Body(...), authorization: Optional[str] = Header(None)):
        _, la_dich_vu = danh_tinh(authorization)
        if not la_dich_vu:
            raise HTTPException(403, "Chỉ dịch vụ pipeline được gửi sự kiện lineage")
        return THAO_TAC["lineage.receive"].ham(su_kien, db_path=dich)

    def tao_route(tt: ThaoTac):
        nhom, ten_ham = tt.ten.split(".", 1)

        def xu_ly(than: dict = Body(default={}), authorization: Optional[str] = Header(None),
                  x_run_id: Optional[str] = Header(None), x_batch: Optional[str] = Header(None)):
            ten, la_dich_vu = danh_tinh(authorization)
            return goi(tt, than, ten, la_dich_vu, x_run_id, x_batch)

        xu_ly.__name__ = tt.ten.replace(".", "_")
        app.post(f"{TIEN_TO}/{nhom}/{ten_ham}", tags=[tt.nhom_the or nhom],
                 summary=tt.mo_ta or tt.ten, description=inspect.getdoc(tt.ham) or "")(xu_ly)

    for tt in THAO_TAC.values():
        tao_route(tt)
    app.state.db_path = dich
    return app


def main(argv=None) -> int:
    import argparse

    import uvicorn

    parser = argparse.ArgumentParser(description="Chạy governance-api")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    tham_so = parser.parse_args(argv)
    if not xac_thuc.token_dich_vu():
        print("CẢNH BÁO: chưa đặt GOVERNANCE_SERVICE_TOKEN - pipeline sẽ không gọi được API", file=sys.stderr)
    uvicorn.run(create_app(), host=tham_so.host, port=tham_so.port, log_level="warning")
    return 0

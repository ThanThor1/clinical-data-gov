"""
Hợp đồng dữ liệu và sổ đăng ký nguồn, đọc từ kho cấu hình có phiên bản của nền tảng qua governance-api.

Pipeline tra hợp đồng hàng nghìn lần mỗi lần chạy, nên tải toàn bộ hợp đồng / nguồn một lần rồi giữ trong bộ nhớ
GIU_GIAY giây (đổi cấu hình trên nền tảng thì lần chạy sau thấy ngay).
"""

from __future__ import annotations

import copy
import fnmatch
import time
from typing import Iterable, Optional

from governance_client import ket_noi

GIU_GIAY = 5.0
MIN_DONG_LOI_MAC_DINH = 5

_DEM: dict = {}
_DA_CANH_BAO: set = set()


def _tai(thao_tac: str, db_path: Optional[str]):
    khoa = (thao_tac, ket_noi.api_url() or db_path or "")
    da_luu = _DEM.get(khoa)
    if da_luu is None or time.monotonic() - da_luu[0] > GIU_GIAY:
        _DEM[khoa] = da_luu = (time.monotonic(), ket_noi.goi(thao_tac, db_path=db_path))
    return da_luu[1]


def lam_moi() -> None:
    """Bỏ bộ nhớ đệm (sau khi sửa cấu hình trên nền tảng)."""
    _DEM.clear()


# ---------------------------------------------------------------------------
# Hợp đồng
# ---------------------------------------------------------------------------

def load_contracts(db_path: Optional[str] = None) -> list[dict]:
    return copy.deepcopy(_tai("contracts.all", db_path))


def _tim(ten_bang: str, db_path: Optional[str]) -> Optional[dict]:
    danh_sach = _tai("contracts.all", db_path)
    for hd in danh_sach:
        if ten_bang in hd["applies_to"]:
            return hd
    for hd in danh_sach:
        if any(fnmatch.fnmatchcase(ten_bang, mau) for mau in hd["applies_to"]):
            return hd
    return None


def find_contract(ten_bang: str, db_path: Optional[str] = None) -> Optional[dict]:
    """Hợp đồng áp dụng cho `ten_bang` (khớp tên trước, rồi khớp mẫu `*`); None nếu không có. Trả về bản sao."""
    hd = _tim(ten_bang, db_path)
    return None if hd is None else copy.deepcopy(hd)


def config_version(db_path: Optional[str] = None) -> str:
    return _tai("contracts.config_version", db_path)


def _tra_duong_dan(hop_dong: Optional[dict], duong_dan: str):
    if hop_dong is None:
        return None
    phan = duong_dan.split(".")
    nut = hop_dong if phan[0] in hop_dong or phan[0] not in hop_dong["columns"] else hop_dong["columns"]
    for khoa in phan:
        if not isinstance(nut, dict) or khoa not in nut:
            return None
        nut = nut[khoa]
    return nut


def contract_rule(ten_bang: str, duong_dan: str, mac_dinh=None, db_path: Optional[str] = None):
    """
    Giá trị luật trong hợp đồng của `ten_bang` theo đường dẫn chấm, vd. "cohort.min_age", "columns.bmi.min".
    Thiếu -> `mac_dinh` và in cảnh báo (một lần mỗi khóa).
    """
    gia_tri = _tra_duong_dan(_tim(ten_bang, db_path), duong_dan)
    if gia_tri is None:
        if (ten_bang, duong_dan) not in _DA_CANH_BAO:
            _DA_CANH_BAO.add((ten_bang, duong_dan))
            print(f"CẢNH BÁO: hợp đồng {ten_bang} thiếu '{duong_dan}', dùng giá trị mặc định {mac_dinh}")
        return mac_dinh
    return copy.deepcopy(gia_tri)


def get_sensitive_columns(hop_dong: dict) -> list[str]:
    return [ten for ten, luat in hop_dong["columns"].items() if luat.get("sensitive")]


def get_required_columns(hop_dong: dict) -> list[str]:
    return [ten for ten, luat in hop_dong["columns"].items() if luat.get("required")]


def contract_label(hop_dong: Optional[dict]) -> str:
    return f"{hop_dong['name']} v{hop_dong['version']}" if hop_dong else ""


def catalog_metadata(ten_bang: str, db_path: Optional[str] = None) -> dict:
    """sensitive_columns, description, contract lấy từ hợp đồng để đăng ký catalog."""
    hd = _tim(ten_bang, db_path)
    if hd is None:
        return {"sensitive_columns": "", "description": "", "contract": ""}
    return {"sensitive_columns": ",".join(get_sensitive_columns(hd)), "description": str(hd.get("description") or ""),
            "contract": contract_label(hd)}


# ---------------------------------------------------------------------------
# Sổ đăng ký nguồn
# ---------------------------------------------------------------------------

def load_sources(db_path: Optional[str] = None) -> list[dict]:
    return copy.deepcopy(_tai("sources.all", db_path))


def source_of_hospital(ma_vien: str, db_path: Optional[str] = None) -> dict:
    """Nguồn của viện `ma_vien`: nguồn liệt kê mã này, không thì nguồn mặc định."""
    cac_nguon = _tai("sources.all", db_path)
    for nguon in cac_nguon:
        if nguon["hospitals"] != "default" and str(ma_vien) in nguon["hospitals"]:
            return copy.deepcopy(nguon)
    return copy.deepcopy(next(n for n in cac_nguon if n["hospitals"] == "default"))


def is_default_source(ma_vien: str, db_path: Optional[str] = None) -> bool:
    return source_of_hospital(ma_vien, db_path)["hospitals"] == "default"


def native_table(nguon: dict, tep: str = "records") -> str:
    """Tên nút lineage cho dữ liệu GỐC của nguồn, ví dụ 'nguon_challenge2012'."""
    return f"nguon_{nguon['name']}" + ("" if tep == "records" else f"_{tep}")


def describe_source(ten: str, db_path: Optional[str] = None) -> dict:
    """{"mapping": bảng ánh xạ tham số gốc -> cột chuẩn, "semantics": các cột khác nghĩa} của một nguồn."""
    return ket_noi.goi("sources.describe", ten=ten, db_path=db_path)


def check_source_semantics(cac_vien: Iterable[str], db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("sources.check_semantics", cac_vien=sorted(cac_vien), db_path=db_path)


def record_source_lineage(cac_vien: Iterable[str], db_path: Optional[str] = None) -> int:
    return ket_noi.goi("lineage.record_source", cac_vien=sorted(cac_vien), db_path=db_path)

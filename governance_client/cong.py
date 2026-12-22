"""
Cổng kiểm tra qua governance-api. Pipeline gửi HỒ SƠ / SỐ LIỆU TỔNG HỢP, không gửi dữ liệu bệnh nhân:

    check_gate(bang, ho_so, "gate1" | "gate2")     hồ sơ một lô (governance_client.ho_so) -> qua hay bị chặn
    check_readiness(bang, bang_ai, dau_vao)        gate3: tính số liệu bằng Spark tại đây, nền tảng đánh giá
    check_pipeline_drift(bang, ho_so, inputs, ...) code pipeline đổi làm đầu ra lệch?
Kèm schema registry (đổi tên cột đã duyệt) và bộ nhớ hồ sơ theo checksum file.
"""

from __future__ import annotations

from typing import Callable, Optional

from governance_client import hop_dong, ket_noi
from governance_client.ho_so import profile_pandas
from governance_client.phien_ban_code import get_code_version
from governance_client.thong_ke_ai import tinh_thong_ke


def check_gate(ten_bang: str, du_lieu, cong: str, db_path: Optional[str] = None) -> tuple[bool, list[str]]:
    """du_lieu: hồ sơ (dict) hoặc DataFrame pandas (tính hồ sơ tại đây). Trả về (đạt?, lỗi / cảnh báo dạng chuỗi)."""
    if not isinstance(du_lieu, dict):
        du_lieu = profile_pandas(du_lieu, hop_dong.find_contract(ten_bang, db_path))
    dat, loi = ket_noi.goi("gates.check", ten_bang=ten_bang, du_lieu=du_lieu, cong=cong, db_path=db_path)
    return bool(dat), list(loi)


def load_cached_profiles(cac_checksum, hd: Optional[dict], db_path: Optional[str] = None) -> dict:
    return ket_noi.goi("profiles.load", cac_checksum=list(cac_checksum), hop_dong=hd, db_path=db_path)


def save_profiles(theo_checksum: dict, hd: Optional[dict], db_path: Optional[str] = None) -> None:
    if theo_checksum:
        ket_noi.goi("profiles.save", theo_checksum=theo_checksum, hop_dong=hd, db_path=db_path)


def check_readiness(ten_bang: str, bang_ai, dau_vao: dict, db_path: Optional[str] = None,
                    nhom_xet_nghiem: Optional[dict] = None, ghi_nhan: bool = True) -> tuple[bool, list[str], dict]:
    """gate3: số liệu tổng hợp tính bằng Spark ở đây (governance_client.thong_ke_ai), nền tảng đánh giá và lưu báo cáo."""
    thong_ke = tinh_thong_ke(bang_ai, dau_vao, hop_dong.find_contract(ten_bang, db_path), nhom_xet_nghiem)
    dat, loi, bao_cao = ket_noi.goi("readiness.check", ten_bang=ten_bang, thong_ke=thong_ke, ghi_nhan=ghi_nhan,
                                    db_path=db_path)
    return bool(dat), list(loi), bao_cao


def get_readiness_reports(table: Optional[str] = None, limit: int = 50, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("readiness.reports", table=table, limit=limit, db_path=db_path)


def check_pipeline_drift(table_name: str, ho_so: dict, inputs: list[tuple[str, int]], db_path: Optional[str] = None,
                         phan_cung_dau_vao: Optional[Callable[[dict], Optional[tuple[dict, dict, str]]]] = None
                         ) -> tuple[bool, list[str]]:
    """
    Gọi TRƯỚC khi ghi phiên bản mới của bảng. Hai bước: hỏi nền tảng có cần so TỪNG PHẦN không (code / hợp đồng đổi
    mà đầu vào cả bảng cũng đổi); cần thì tự tính hồ sơ phần có đầu vào y hệt bằng `phan_cung_dau_vao(phiên bản trước)`
    trên dữ liệu của mình (nền tảng không đọc dữ liệu), rồi gửi kèm để nền tảng kết luận. Trả về (được ghi?, mô tả lệch).
    """
    code = get_code_version()
    phan = None
    if phan_cung_dau_vao is not None:
        truoc = ket_noi.goi("drift.previous_for_subset", table_name=table_name, inputs=list(inputs),
                            code_version=code, db_path=db_path)
        if truoc is not None:
            phan = phan_cung_dau_vao(truoc)
    dat, lech = ket_noi.goi("drift.check", table_name=table_name, ho_so=ho_so, inputs=list(inputs), code_version=code,
                            phan=None if phan is None else list(phan), db_path=db_path)
    return bool(dat), list(lech)


def get_latest_schema(table_name: str, db_path: Optional[str] = None) -> tuple[int, Optional[dict]]:
    phien_ban, schema = ket_noi.goi("schema.latest", table_name=table_name, db_path=db_path)
    return phien_ban, schema


def get_schema_history(table_name: str, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("schema.history", table_name=table_name, db_path=db_path)


def get_schema_approvals(table_name: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("schema.approvals", table_name=table_name, db_path=db_path)


def approve_rename(nguoi_duyet: str, table_name: str, cot_nguon: str, cot_dich: str, ly_do: str = "",
                   db_path: Optional[str] = None) -> int:
    """Duyệt đổi tên cột (người duyệt lấy từ token đăng nhập khi gọi từ dashboard)."""
    return ket_noi.goi("schema.approve_rename", nguoi_duyet=nguoi_duyet, table_name=table_name, cot_nguon=cot_nguon,
                       cot_dich=cot_dich, ly_do=ly_do, db_path=db_path)


def approve_code_version(nguoi_duyet: str, code_version: str, ly_do: str = "", db_path: Optional[str] = None) -> None:
    ket_noi.goi("drift.approve_code", nguoi_duyet=nguoi_duyet, code_version=code_version, ly_do=ly_do,
                db_path=db_path)


def approve_config_version(nguoi_duyet: str, config_version: str, ly_do: str = "",
                           db_path: Optional[str] = None) -> None:
    ket_noi.goi("drift.approve_config", nguoi_duyet=nguoi_duyet, config_version=config_version, ly_do=ly_do,
                db_path=db_path)


def get_code_approvals(db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("drift.code_approvals", db_path=db_path)


def get_config_approvals(db_path: Optional[str] = None) -> list[dict]:
    return ket_noi.goi("drift.config_approvals", db_path=db_path)

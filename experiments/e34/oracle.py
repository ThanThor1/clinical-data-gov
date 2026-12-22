"""
Quyết định phân quyền MONG ĐỢI, viết lại độc lập từ luật ghi trong catalog_access/policies.yaml và contracts/*.yaml. Không import
catalog_access / governance: nếu dùng chung code thì phép so luôn đúng.

Luật đọc từ chú thích đầu tệp policies.yaml:
    allowed_tiers       tầng được vào; can_read / can_write: được đọc / ghi ở các tầng đó
    can_view_sensitive  false -> cột nhạy cảm (sensitive: true trong hợp đồng) bị ẩn khi đọc
    own_hospital_only   chỉ bảng *_hospital_<mã> của chính tài khoản benh_vien_<mã>
    users, user_patterns (khớp sau users), default_role cho tài khoản không có trong danh sách
"""

import glob
import os
import re

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
TEP_CHINH_SACH = os.path.join(ROOT, "catalog_access", "policies.yaml")
THU_MUC_HOP_DONG = os.path.join(ROOT, "contracts")


def _mau(chuoi: str) -> re.Pattern:
    """Mẫu tên có dấu * -> biểu thức chính quy khớp cả chuỗi."""
    return re.compile("".join(".*" if c == "*" else re.escape(c) for c in str(chuoi)) + r"\Z")


def doc_chinh_sach(tep: str = TEP_CHINH_SACH) -> dict:
    with open(tep, encoding="utf-8") as f:
        return yaml.safe_load(f)


def doc_hop_dong(thu_muc: str = THU_MUC_HOP_DONG) -> list[dict]:
    kq = []
    for tep in sorted(glob.glob(os.path.join(thu_muc, "*.yaml"))):
        with open(tep, encoding="utf-8") as f:
            hd = yaml.safe_load(f)
        kq.append({"tang": hd["tier"], "mau": [_mau(m) for m in hd["applies_to"]],
                   "nhay_cam": [c for c, luat in hd["columns"].items() if luat.get("sensitive") is True]})
    return kq


def vai_tro_cua(tai_khoan: str, chinh_sach: dict) -> str:
    if tai_khoan in chinh_sach["users"]:
        return chinh_sach["users"][tai_khoan]
    for mau, vai_tro in (chinh_sach.get("user_patterns") or {}).items():
        if _mau(mau).match(tai_khoan):
            return vai_tro
    return chinh_sach["default_role"]


def quyet_dinh(chinh_sach: dict, hop_dong: list[dict], tai_khoan: str, bang: str, hanh_dong: str) -> dict:
    """{"vai_tro", "tang", "cho_phep", "an": [cột phải ẩn], "ly_do"} cho hanh_dong 'read' / 'write'."""
    vai_tro = vai_tro_cua(tai_khoan, chinh_sach)
    luat = chinh_sach["roles"][vai_tro]
    hd = next(h for h in hop_dong if any(m.match(bang) for m in h["mau"]))
    ly_do = ""
    if hd["tang"] not in luat["allowed_tiers"]:
        ly_do = f"tầng {hd['tang']} không thuộc allowed_tiers"
    elif luat.get("own_hospital_only"):
        vien_tk, vien_bang = re.fullmatch(r"benh_vien_(.+)", tai_khoan), re.fullmatch(r".+_hospital_([^_]+)", bang)
        if not (vien_tk and vien_bang and vien_tk.group(1) == vien_bang.group(1)):
            ly_do = "own_hospital_only: bảng không thuộc viện của tài khoản"
    if not ly_do and not luat[{"read": "can_read", "write": "can_write"}[hanh_dong]]:
        ly_do = f"vai trò không được {hanh_dong}"
    cho_phep = not ly_do
    an = hd["nhay_cam"] if cho_phep and hanh_dong == "read" and not luat.get("can_view_sensitive") else []
    return {"vai_tro": vai_tro, "tang": hd["tang"], "cho_phep": cho_phep, "an": list(an), "ly_do": ly_do}


def dong_kiem_toan(tai_khoan: str, bang: str, hanh_dong: str, qd: dict, doc_that: bool, cot_co: list[str] = ()) -> list[tuple]:
    """
    Các dòng sổ kiểm toán phải có sau MỘT lần hỏi quyền: (ai, làm gì, bảng, kết quả). Đọc thật mà có cột bị ẩn -> thêm một
    dòng mask với đúng các cột nhạy cảm có trong bảng.
    """
    dong = [(tai_khoan, f"{hanh_dong}:{qd['tang']}", bang, "ALLOWED" if qd["cho_phep"] else "DENIED")]
    an = sorted(set(qd["an"]) & set(cot_co))
    if doc_that and qd["cho_phep"] and an:
        dong.append((tai_khoan, "mask:" + ",".join(an), bang, "SUCCESS"))
    return dong


def chuan_dong(dong: tuple) -> tuple:
    """Thứ tự cột trong 'mask:a,b' không mang nghĩa: sắp lại trước khi so."""
    ai, lam_gi, bang, ket_qua = dong
    if lam_gi.startswith("mask:"):
        lam_gi = "mask:" + ",".join(sorted(lam_gi[len("mask:"):].split(",")))
    return ai, lam_gi, bang, ket_qua

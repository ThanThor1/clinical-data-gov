"""
Quản trị kho cấu hình qua giao diện (trang "Cấu hình" của dashboard, thao tác config.* của governance-api).

Kho cấu hình (governance/config_store.py) giữ ba loại tài liệu có phiên bản: hợp đồng, sổ nguồn, phân quyền. Module
này thêm các luật cho người sửa qua giao diện:

- Chỉ vai trò `data_engineer` được xem và sửa cấu hình. Mọi lần ghi, kể cả bị từ chối, đều ghi sổ audit.
- `kiem_tra` dùng đúng các bước kiểm tra mà `ghi` chạy trước khi lưu. Nút "Kiểm tra" và nút "Lưu" vì thế luôn cho cùng
  kết luận.
- Mật khẩu băm của phân quyền KHÔNG BAO GIỜ rời máy chủ. Khi đọc `policies.yaml`, mục `passwords` bị cắt khỏi nội dung.
  Khi lưu, máy chủ ghép lại mục đó từ phiên bản hiện hành. Thêm người dùng, đổi vai trò, đặt lại mật khẩu đi qua các
  hàm riêng (`dat_nguoi_dung`, `dat_mat_khau`, `xoa_nguoi_dung`); máy chủ tự băm mật khẩu.
- Phân quyền không được tự khóa mình: phải còn vai trò `data_engineer` và ít nhất một tài khoản `data_engineer` có mật
  khẩu.

Các hàm sửa `users` / `passwords` sửa thẳng trên văn bản YAML để giữ nguyên chú thích của người viết.
"""

from __future__ import annotations

import copy
import re
from typing import Optional

import yaml

from catalog_access import access, audit
from governance import config_store

VAI_TRO_QUAN_TRI = "data_engineer"
TEN_PHAN_QUYEN = "policies.yaml"
MAT_KHAU_TOI_THIEU = 8
_MAU_TEN_TAI_LIEU = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]*\.ya?ml$")
_MAU_TAI_KHOAN = re.compile(r"^[a-z0-9][a-z0-9_.\-]{1,39}$")
_CHU_THICH_MAT_KHAU = ("# Mật khẩu đăng nhập: CHỈ lưu băm PBKDF2 (catalog_access/auth.py). Đặt / đổi trên trang "
                       "Cấu hình của dashboard, mục Người dùng; không sửa tay.")


# ---------------------------------------------------------------------------
# Quyền
# ---------------------------------------------------------------------------

def yeu_cau_quan_tri(nguoi: str, hanh_dong: str, db_path: Optional[str] = None, viec: str = "quản trị cấu hình",
                     bang: str = "") -> None:
    """
    Chỉ `data_engineer` được làm `viec` (quản trị cấu hình, duyệt phiên bản code / cấu hình, chấp nhận rủi ro, duyệt
    đổi tên cột); người khác -> ghi audit DENIED rồi PermissionError.
    """
    if access.get_role_info(nguoi).get("role") != VAI_TRO_QUAN_TRI:
        audit.log_event(ai=nguoi, hanh_dong=hanh_dong, bang=bang, ket_qua="DENIED", db_path=db_path)
        raise PermissionError(f"'{nguoi}' không có quyền {viec} (cần vai trò {VAI_TRO_QUAN_TRI})")


# ---------------------------------------------------------------------------
# Mục passwords trong văn bản policies.yaml
# ---------------------------------------------------------------------------

def _khoi_cap_cao(dong: list[str], khoa: str) -> Optional[tuple[int, int]]:
    """(đầu, cuối) của khối khóa cấp cao `khoa:` trong các dòng: từ dòng khóa tới trước khóa cấp cao kế tiếp."""
    dau = next((i for i, d in enumerate(dong) if re.match(rf"^{re.escape(khoa)}\s*:", d)), None)
    if dau is None:
        return None
    cuoi = dau + 1
    while cuoi < len(dong) and (not dong[cuoi].strip() or dong[cuoi][0] in " \t#"):
        cuoi += 1
    # Chú thích / dòng trống ở cuối khối thuộc về khóa kế tiếp
    while cuoi > dau + 1 and (not dong[cuoi - 1].strip() or dong[cuoi - 1].lstrip().startswith("#")) \
            and not dong[cuoi - 1].startswith((" ", "\t")):
        cuoi -= 1
    return dau, cuoi


def an_mat_khau(noi_dung: str) -> str:
    """Cắt mục `passwords` (kèm khối chú thích liền trên nó) khỏi văn bản policies.yaml."""
    dong = noi_dung.splitlines()
    khoi = _khoi_cap_cao(dong, "passwords")
    if khoi is None:
        return noi_dung
    dau, cuoi = khoi
    while dau > 0 and dong[dau - 1].startswith("#"):
        dau -= 1
    con = dong[:dau] + dong[cuoi:]
    return "\n".join(con).rstrip() + "\n"


def doc_mat_khau(noi_dung: str) -> dict[str, str]:
    du_lieu = yaml.safe_load(noi_dung) or {}
    return dict(du_lieu.get("passwords") or {})


def gan_mat_khau(noi_dung: str, mat_khau: dict[str, str]) -> str:
    """Văn bản không có mục passwords + mục passwords mới ở cuối (chỉ tài khoản còn trong `users`)."""
    than = an_mat_khau(noi_dung)
    nguoi_dung = (yaml.safe_load(than) or {}).get("users") or {}
    giu = {ten: bam for ten, bam in mat_khau.items() if ten in nguoi_dung}
    if not giu:
        return than
    khoi = "\n".join([_CHU_THICH_MAT_KHAU, "passwords:"] + [f"  {ten}: {bam}" for ten, bam in sorted(giu.items())])
    return than.rstrip() + "\n\n" + khoi + "\n"


# ---------------------------------------------------------------------------
# Mục users trong văn bản policies.yaml
# ---------------------------------------------------------------------------

def _dat_dong_users(noi_dung: str, ten: str, vai_tro: Optional[str]) -> str:
    """Gán `ten: vai_tro` trong khối users (vai_tro None -> xóa dòng). Giữ nguyên các dòng khác."""
    dong = noi_dung.splitlines()
    khoi = _khoi_cap_cao(dong, "users")
    if khoi is None:
        dong += ["", "users:"]
        khoi = (len(dong) - 1, len(dong))
    dau, cuoi = khoi
    mau = re.compile(rf"^(\s+)[\"']?{re.escape(ten)}[\"']?\s*:")
    vi_tri = next((i for i in range(dau + 1, cuoi) if mau.match(dong[i])), None)
    if vai_tro is None:
        if vi_tri is not None:
            del dong[vi_tri]
        return "\n".join(dong) + "\n"
    if vi_tri is not None:
        dong[vi_tri] = f"{mau.match(dong[vi_tri]).group(1)}{ten}: {vai_tro}"
    else:
        thut = next((re.match(r"^(\s+)\S", dong[i]).group(1) for i in range(dau + 1, cuoi)
                     if re.match(r"^\s+[^\s#]", dong[i])), "  ")
        cuoi_co_noi_dung = max([i for i in range(dau, cuoi) if dong[i].strip()], default=dau)
        dong.insert(cuoi_co_noi_dung + 1, f"{thut}{ten}: {vai_tro}")
    return "\n".join(dong) + "\n"


# ---------------------------------------------------------------------------
# Kiểm tra
# ---------------------------------------------------------------------------

def _kiem_tra_ten(kind: str, name: str) -> None:
    if kind not in config_store.LOAI:
        raise ValueError(f"Loại cấu hình không hợp lệ: {kind}")
    if kind == "policies":
        if name != TEN_PHAN_QUYEN:
            raise ValueError(f"Phân quyền chỉ có một tài liệu: {TEN_PHAN_QUYEN}")
    elif not _MAU_TEN_TAI_LIEU.match(name or ""):
        raise ValueError("Tên tài liệu chỉ gồm chữ, số, '_', '-', '.', và kết thúc bằng .yaml (ví dụ raw_patient.yaml)")
    elif kind == "sources" and not name.endswith(".yaml"):
        raise ValueError("Tên tài liệu nguồn phải kết thúc bằng .yaml")


def _kiem_tra_phan_quyen(du_lieu: dict, mat_khau: dict[str, str]) -> list[str]:
    """Lỗi của phân quyền (đã ghép mật khẩu). Trả về cảnh báo (không chặn lưu)."""
    from catalog_access.auth import THUAT_TOAN

    vai_tro = du_lieu.get("roles")
    if not isinstance(vai_tro, dict) or not vai_tro:
        raise ValueError("Thiếu mục 'roles' (danh sách vai trò)")
    for ten, quyen in vai_tro.items():
        if not isinstance(quyen, dict):
            raise ValueError(f"Vai trò '{ten}' phải là một bảng quyền")
        for khoa in ("can_read", "can_write", "can_view_sensitive", "can_view_audit", "own_hospital_only"):
            if khoa in quyen and not isinstance(quyen[khoa], bool):
                raise ValueError(f"Vai trò '{ten}': {khoa} phải là true hoặc false")
        if not isinstance(quyen.get("allowed_tiers", []), list):
            raise ValueError(f"Vai trò '{ten}': allowed_tiers phải là danh sách")
    if VAI_TRO_QUAN_TRI not in vai_tro:
        raise ValueError(f"Không được bỏ vai trò '{VAI_TRO_QUAN_TRI}': trang Cấu hình cần vai trò này")
    nguoi_dung = du_lieu.get("users") or {}
    if not isinstance(nguoi_dung, dict):
        raise ValueError("Mục 'users' phải là bảng tài khoản: vai trò")
    for ten, vt in {**nguoi_dung, **(du_lieu.get("user_patterns") or {})}.items():
        if vt not in vai_tro:
            raise ValueError(f"Tài khoản '{ten}' gán vai trò '{vt}' không có trong roles")
    if du_lieu.get("default_role", "guest") not in vai_tro:
        raise ValueError(f"default_role '{du_lieu.get('default_role', 'guest')}' không có trong roles")
    for ten, bam in mat_khau.items():
        if not str(bam).startswith(THUAT_TOAN + "$"):
            raise ValueError(f"Băm mật khẩu của '{ten}' sai dạng")
    if not any(vt == VAI_TRO_QUAN_TRI and ten in mat_khau for ten, vt in nguoi_dung.items()):
        raise ValueError(f"Phải còn ít nhất một tài khoản '{VAI_TRO_QUAN_TRI}' có mật khẩu, nếu không không ai "
                         "đăng nhập để sửa cấu hình được nữa")
    canh_bao = []
    chua_co = sorted(t for t in nguoi_dung if t not in mat_khau and t != "pipeline_service")
    if chua_co:
        canh_bao.append(f"Chưa có mật khẩu, chưa đăng nhập được: {', '.join(chua_co)} (đặt ở mục Người dùng)")
    return canh_bao


def _chuan_bi(kind: str, name: str, content: str, db_path: Optional[str]) -> tuple[str, list[str]]:
    """
    Kiểm tra nội dung người sửa gửi lên, trả về (nội dung sẽ lưu, cảnh báo). Sai -> ValueError.
    Phân quyền: nội dung gửi lên không được chứa mục passwords; nội dung lưu = gửi lên + mật khẩu hiện hành.
    """
    from governance import contracts, sources

    _kiem_tra_ten(kind, name)
    try:
        du_lieu = yaml.safe_load(content)
    except yaml.YAMLError as loi:
        vi_tri = getattr(loi, "problem_mark", None)
        o_dau = f" (dòng {vi_tri.line + 1}, cột {vi_tri.column + 1})" if vi_tri else ""
        raise ValueError(f"YAML sai cú pháp{o_dau}: {getattr(loi, 'problem', None) or loi}") from None
    if not isinstance(du_lieu, dict):
        raise ValueError("Nội dung phải là một bảng khóa: giá trị (YAML mapping)")
    canh_bao: list[str] = []
    if kind == "contracts":
        contracts._chuan_hoa_hop_dong(copy.deepcopy(du_lieu), name)
        canh_bao.append("Hợp đồng đổi thì phiên bản cấu hình đổi: lần chạy pipeline sau sẽ dựng lại toàn bộ.")
    elif kind == "sources":
        hien_hanh = config_store.current_documents("sources", db_path)
        sources.parse_sources({**hien_hanh, name: content})
    else:
        if "passwords" in du_lieu:
            raise ValueError("Không sửa mật khẩu trong YAML: dùng mục Người dùng để đặt lại mật khẩu")
        goc = config_store.get_document("policies", TEN_PHAN_QUYEN, db_path=db_path)
        content = gan_mat_khau(content, doc_mat_khau(goc["content"]) if goc else {})
        canh_bao += _kiem_tra_phan_quyen(yaml.safe_load(content), doc_mat_khau(content))
    return content, canh_bao


# ---------------------------------------------------------------------------
# Thao tác của API (tham số `nguoi` do API điền từ token)
# ---------------------------------------------------------------------------

def lich_su(nguoi: str, kind: str, name: Optional[str] = None, db_path: Optional[str] = None) -> list[dict]:
    """Lịch sử phiên bản (mới nhất trước), không kèm nội dung."""
    yeu_cau_quan_tri(nguoi, f"config_history:{kind}", db_path)
    return config_store.document_history(kind, name, db_path)


def xem(nguoi: str, kind: str, name: str, version: Optional[int] = None,
        db_path: Optional[str] = None) -> Optional[dict]:
    """Một phiên bản (mặc định hiện hành). Phân quyền: đã cắt mục passwords."""
    yeu_cau_quan_tri(nguoi, f"config_get:{kind}/{name}", db_path)
    tai_lieu = config_store.get_document(kind, name, version, db_path)
    if tai_lieu and kind == "policies":
        tai_lieu["content"] = an_mat_khau(tai_lieu["content"])
    return tai_lieu


def kiem_tra(nguoi: str, kind: str, name: str, content: str, db_path: Optional[str] = None) -> dict:
    """Kiểm tra như khi lưu, không lưu: {"hop_le", "loi", "canh_bao", "khong_doi"}."""
    yeu_cau_quan_tri(nguoi, f"config_validate:{kind}/{name}", db_path)
    try:
        noi_dung, canh_bao = _chuan_bi(kind, name, content, db_path)
    except ValueError as loi:
        return {"hop_le": False, "loi": str(loi), "canh_bao": [], "khong_doi": False}
    return {"hop_le": True, "loi": "", "canh_bao": canh_bao, "khong_doi": _giong_hien_hanh(kind, name, noi_dung, db_path)}


def _giong_hien_hanh(kind: str, name: str, noi_dung: str, db_path: Optional[str]) -> bool:
    """Nội dung sẽ lưu không khác bản hiện hành (phân quyền: so phần ngoài mật khẩu và chính các băm)."""
    hien_hanh = config_store.get_document(kind, name, db_path=db_path)
    if not hien_hanh or hien_hanh["deleted"]:
        return False
    if kind == "policies":
        return (an_mat_khau(hien_hanh["content"]) == an_mat_khau(noi_dung)
                and doc_mat_khau(hien_hanh["content"]) == doc_mat_khau(noi_dung))
    return hien_hanh["content"] == noi_dung


def ghi(nguoi: str, kind: str, name: str, content: str, note: str = "", db_path: Optional[str] = None) -> dict:
    """
    Lưu phiên bản mới (kiểm tra như `kiem_tra`; sai -> ValueError, không lưu). Nội dung trùng bản hiện hành -> không
    tạo phiên bản (version None). Trả về {"version", "config_version", "dung_lai", "canh_bao"}.
    """
    from governance import provenance

    yeu_cau_quan_tri(nguoi, f"config_put:{kind}/{name}", db_path)
    if not (note or "").strip():
        raise ValueError("Cần ghi lý do sửa")
    noi_dung, canh_bao = _chuan_bi(kind, name, content, db_path)
    if _giong_hien_hanh(kind, name, noi_dung, db_path):
        return {"version": None, "config_version": None, "dung_lai": False, "canh_bao": []}
    phien_ban = config_store.put_document(kind, name, noi_dung, nguoi, note.strip(), db_path)
    audit.log_event(ai=nguoi, hanh_dong=f"config_put:{kind}/{name}", bang="", ket_qua="SUCCESS", db_path=db_path)
    return {"version": phien_ban,
            "config_version": provenance.get_config_version() if kind == "contracts" else None,
            "dung_lai": kind == "contracts" and phien_ban is not None,
            "canh_bao": [c for c in canh_bao if not c.startswith("Hợp đồng đổi")]}


def _phan_quyen_hien_hanh(db_path: Optional[str]) -> str:
    goc = config_store.get_document("policies", TEN_PHAN_QUYEN, db_path=db_path)
    if goc is None or goc["deleted"]:
        raise FileNotFoundError("Chưa có cấu hình phân quyền trong kho cấu hình")
    return goc["content"]


def _luu_phan_quyen(nguoi: str, noi_dung: str, ly_do: str, hanh_dong: str, db_path: Optional[str]) -> int:
    _kiem_tra_phan_quyen(yaml.safe_load(noi_dung), doc_mat_khau(noi_dung))
    phien_ban = config_store.put_document("policies", TEN_PHAN_QUYEN, noi_dung, nguoi, ly_do, db_path)
    audit.log_event(ai=nguoi, hanh_dong=hanh_dong, bang="", ket_qua="SUCCESS", db_path=db_path)
    return phien_ban


def nguoi_dung(nguoi: str, db_path: Optional[str] = None) -> dict:
    """Tài khoản, vai trò, có mật khẩu chưa (không kèm băm); kèm danh sách vai trò để chọn."""
    yeu_cau_quan_tri(nguoi, "config_users", db_path)
    du_lieu = yaml.safe_load(_phan_quyen_hien_hanh(db_path)) or {}
    mat_khau = du_lieu.get("passwords") or {}
    vai_tro = du_lieu.get("roles") or {}
    return {"tai_khoan": [{"ten": ten, "vai_tro": vt, "ten_vai_tro": (vai_tro.get(vt) or {}).get("display_name", vt),
                           "co_mat_khau": ten in mat_khau}
                          for ten, vt in sorted((du_lieu.get("users") or {}).items())],
            "vai_tro": {ten: (q or {}).get("display_name", ten) for ten, q in vai_tro.items()},
            "mau_ten": dict(du_lieu.get("user_patterns") or {})}


def _kiem_tra_mat_khau(mat_khau: str) -> None:
    if len(mat_khau or "") < MAT_KHAU_TOI_THIEU:
        raise ValueError(f"Mật khẩu phải có ít nhất {MAT_KHAU_TOI_THIEU} ký tự")


def dat_nguoi_dung(nguoi: str, ten: str, vai_tro: str, mat_khau: str = "", ly_do: str = "",
                   db_path: Optional[str] = None) -> dict:
    """Thêm tài khoản hoặc đổi vai trò (kèm đặt mật khẩu nếu có). Trả về {"version", "moi"}."""
    from catalog_access.auth import hash_password

    ten = (ten or "").strip().lower()
    yeu_cau_quan_tri(nguoi, f"config_user_set:{ten}", db_path)
    if not _MAU_TAI_KHOAN.match(ten):
        raise ValueError("Tên tài khoản: 2–40 ký tự thường, số, '_', '-', '.'; bắt đầu bằng chữ hoặc số")
    goc = _phan_quyen_hien_hanh(db_path)
    du_lieu = yaml.safe_load(goc) or {}
    if vai_tro not in (du_lieu.get("roles") or {}):
        raise ValueError(f"Vai trò '{vai_tro}' không có trong roles")
    moi = ten not in (du_lieu.get("users") or {})
    if moi and not mat_khau:
        raise ValueError("Tài khoản mới cần mật khẩu")
    if mat_khau:
        _kiem_tra_mat_khau(mat_khau)
    noi_dung = _dat_dong_users(an_mat_khau(goc), ten, vai_tro)
    bam = doc_mat_khau(goc)
    if mat_khau:
        bam[ten] = hash_password(mat_khau)
    noi_dung = gan_mat_khau(noi_dung, bam)
    if yaml.safe_load(noi_dung)["users"].get(ten) != vai_tro:
        raise ValueError("Không sửa được mục users của policies.yaml (định dạng lạ): sửa bằng ô YAML")
    mac_dinh = (f"Thêm tài khoản {ten} ({vai_tro})" if moi
                else f"Đổi vai trò {ten} thành {vai_tro}" + (" và đặt lại mật khẩu" if mat_khau else ""))
    phien_ban = _luu_phan_quyen(nguoi, noi_dung, (ly_do or "").strip() or mac_dinh, f"config_user_set:{ten}", db_path)
    return {"version": phien_ban, "moi": moi}


def dat_mat_khau(nguoi: str, ten: str, mat_khau: str, ly_do: str = "", db_path: Optional[str] = None) -> dict:
    """Đặt lại mật khẩu của một tài khoản đã có. Trả về {"version"}."""
    from catalog_access.auth import hash_password

    ten = (ten or "").strip().lower()
    yeu_cau_quan_tri(nguoi, f"config_user_password:{ten}", db_path)
    _kiem_tra_mat_khau(mat_khau)
    goc = _phan_quyen_hien_hanh(db_path)
    if ten not in ((yaml.safe_load(goc) or {}).get("users") or {}):
        raise ValueError(f"Không có tài khoản '{ten}'")
    bam = doc_mat_khau(goc)
    bam[ten] = hash_password(mat_khau)
    noi_dung = gan_mat_khau(goc, bam)
    phien_ban = _luu_phan_quyen(nguoi, noi_dung, (ly_do or "").strip() or f"Đặt lại mật khẩu của {ten}",
                                f"config_user_password:{ten}", db_path)
    return {"version": phien_ban}


def xoa_nguoi_dung(nguoi: str, ten: str, ly_do: str = "", db_path: Optional[str] = None) -> dict:
    """Xóa tài khoản (và mật khẩu của nó). Không tự xóa chính mình. Trả về {"version"}."""
    ten = (ten or "").strip().lower()
    yeu_cau_quan_tri(nguoi, f"config_user_remove:{ten}", db_path)
    if ten == nguoi:
        raise ValueError("Không tự xóa tài khoản đang đăng nhập")
    goc = _phan_quyen_hien_hanh(db_path)
    if ten not in ((yaml.safe_load(goc) or {}).get("users") or {}):
        raise ValueError(f"Không có tài khoản '{ten}'")
    noi_dung = gan_mat_khau(_dat_dong_users(an_mat_khau(goc), ten, None), doc_mat_khau(goc))
    phien_ban = _luu_phan_quyen(nguoi, noi_dung, (ly_do or "").strip() or f"Xóa tài khoản {ten}",
                                f"config_user_remove:{ten}", db_path)
    return {"version": phien_ban}

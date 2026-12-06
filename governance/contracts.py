"""
Đọc hợp đồng dữ liệu (data contract) từ kho cấu hình có phiên bản của nền tảng (governance/config_store.py,
bảng config_documents trong metadata-db; các file YAML trong thư mục contracts/ chỉ để nạp lần đầu).

Mỗi hợp đồng có trường `applies_to` là danh sách tên bảng, cho phép dùng mẫu `*`
(ví dụ "raw_patient_hospital_*" khớp với raw_patient_hospital_A, _B, _C).

Trường `tier` cho biết hợp đồng thuộc tầng nào; tầng ai_ready có thêm luật quyền riêng tư
(governance/privacy.py): chỉ được chứa đúng các cột khai báo và không được có cột định danh.

Trường `min_bad_rows` (mặc định 5): lỗi theo tỷ lệ chỉ BREAKING khi có ít nhất chừng ấy dòng lỗi.
Lô nhỏ (vài bệnh nhân) thì 1-2 ô trống đã vượt ngưỡng %, nên chỉ cảnh báo chứ không chặn oan.

Hợp đồng được đọc một lần rồi giữ trong bộ nhớ; có phiên bản mới trong kho thì lần đọc sau tự nạp lại.

Hợp đồng được theo dõi phiên bản NHƯ CODE: config_version() = SHA-256 (12 ký tự đầu) nội dung mọi hợp đồng hiện hành
(sắp xếp theo tên tệp), lưu kèm lần chạy / lô / phiên bản bảng (governance/provenance.py). Trường `version` gõ tay
trong YAML chỉ để hiển thị, không dùng để biết hợp đồng có đổi không.

Ngưỡng của phép biến đổi (cohort, cửa sổ thời gian, khoảng hợp lệ khi tính đặc trưng, ...) cũng nằm trong hợp đồng
(các mục `cohort`, `feature_rules`, `transform_rules`), đọc bằng contract_rule(). Mô tả lineage có số thì viết dạng
mẫu `{hd:<bảng>:<đường.dẫn>}` và điền bằng fill_contract_values() -> sửa số trong hợp đồng là mô tả đổi theo.

Biến môi trường CONTRACTS_DIR: đọc thẳng thư mục hợp đồng khác, không qua kho (test dùng bản tạm).

Chạy thử: python -m governance.contracts
"""

import copy
import fnmatch
import hashlib
import os
import re
from typing import Optional

import yaml

# Thư mục contracts/ nằm ở gốc repo (tính từ vị trí file này)
CONTRACTS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "contracts"))

# Các kiểu dữ liệu được phép khai báo trong hợp đồng
CAC_KIEU_HOP_LE = {"int", "float", "string", "category"}

# Giá trị mặc định cho một cột nếu hợp đồng không ghi
MAC_DINH_COT = {
    "required": False,
    "nullable": True,
    "max_null_pct": None,
    "min": None,
    "max": None,
    "allowed_values": None,
    "pattern": None,
    "sensitive": False,
    "semantics": None,
    "description": "",
}

CAC_TANG_HOP_LE = {"raw", "standardized", "ai_ready"}

# Số dòng lỗi tối thiểu để lỗi theo tỷ lệ bị coi là BREAKING (ghi đè bằng min_bad_rows trong hợp đồng)
MIN_DONG_LOI_MAC_DINH = 5

# Bộ nhớ đệm: thư mục -> (dấu vết các file YAML, danh sách hợp đồng đã chuẩn hóa, {tệp: sha256})
_BO_NHO_DEM: dict = {}

# Các mục luật biến đổi (ngưỡng số) được phép khai báo ở mức hợp đồng
CAC_MUC_LUAT = ("cohort", "feature_rules", "transform_rules")

# Khóa luật đã cảnh báo thiếu (chỉ in một lần mỗi tiến trình)
_DA_CANH_BAO: set = set()

_MAU_GIA_TRI = re.compile(r"\{hd:([A-Za-z0-9_*]+):([A-Za-z0-9_.]+)\}")


def thu_muc_hop_dong(contracts_dir: Optional[str] = None) -> str:
    """Thư mục hợp đồng ghi đè (tham số > biến môi trường CONTRACTS_DIR), không có -> contracts/ ở gốc repo (bản nạp
    lần đầu; cấu hình đang dùng nằm trong kho cấu hình của metadata-db)."""
    return os.path.abspath(contracts_dir or os.environ.get("CONTRACTS_DIR") or CONTRACTS_DIR)


def _chuan_hoa_hop_dong(hop_dong: dict, ten_file: str) -> dict:
    """Kiểm tra hợp đồng có đủ trường cần thiết và điền giá trị mặc định cho từng cột."""
    for truong in ("name", "applies_to", "owner", "version", "columns"):
        if truong not in hop_dong:
            raise ValueError(f"Hợp đồng '{ten_file}' thiếu trường bắt buộc '{truong}'")

    # applies_to có thể ghi 1 chuỗi hoặc 1 danh sách -> đưa về danh sách
    if isinstance(hop_dong["applies_to"], str):
        hop_dong["applies_to"] = [hop_dong["applies_to"]]
    if hop_dong.get("tier") is not None and hop_dong["tier"] not in CAC_TANG_HOP_LE:
        raise ValueError(f"Hợp đồng '{ten_file}': tầng '{hop_dong['tier']}' không hợp lệ "
                         f"(chỉ chấp nhận {sorted(CAC_TANG_HOP_LE)})")
    hop_dong["version"] = str(hop_dong["version"])
    hop_dong["min_bad_rows"] = int(hop_dong.get("min_bad_rows", MIN_DONG_LOI_MAC_DINH))
    if hop_dong["min_bad_rows"] < 1:
        raise ValueError(f"Hợp đồng '{ten_file}': min_bad_rows phải >= 1")

    cot_da_chuan_hoa = {}
    for ten_cot, luat in (hop_dong["columns"] or {}).items():
        luat = {**MAC_DINH_COT, **(luat or {})}
        if luat.get("type") not in CAC_KIEU_HOP_LE:
            raise ValueError(
                f"Hợp đồng '{ten_file}', cột '{ten_cot}': kiểu '{luat.get('type')}' không hợp lệ "
                f"(chỉ chấp nhận {sorted(CAC_KIEU_HOP_LE)})"
            )
        if luat["pattern"] is not None:
            try:
                re.compile(luat["pattern"])
            except re.error as loi:
                raise ValueError(f"Hợp đồng '{ten_file}', cột '{ten_cot}': pattern sai ({loi})") from loi
        cot_da_chuan_hoa[ten_cot] = luat
    hop_dong["columns"] = cot_da_chuan_hoa
    for muc in CAC_MUC_LUAT:
        luat_muc = hop_dong.get(muc) or {}
        if not isinstance(luat_muc, dict):
            raise ValueError(f"Hợp đồng '{ten_file}': mục '{muc}' phải là từ điển khóa -> số")
        for khoa, gia_tri in luat_muc.items():
            if isinstance(gia_tri, bool) or not isinstance(gia_tri, (int, float)):
                raise ValueError(f"Hợp đồng '{ten_file}': {muc}.{khoa} phải là số (đang là {gia_tri!r})")
        hop_dong[muc] = luat_muc
    hop_dong["file"] = ten_file
    return hop_dong


def _hop_dong_da_doc(contracts_dir: Optional[str] = None) -> list[dict]:
    """
    Danh sách hợp đồng đã chuẩn hóa, giữ trong bộ nhớ (KHÔNG sửa trực tiếp các dict trả về).
    Pipeline tra hợp đồng hàng nghìn lần mỗi lần chạy (mỗi lô vài lần) nên chỉ đọc lại YAML khi có
    file được thêm / xóa / sửa.
    """
    return _doc_thu_muc(contracts_dir)[1]


def _doc_thu_muc(contracts_dir: Optional[str] = None) -> tuple:
    """
    (nguồn, danh sách hợp đồng, {tên tệp: sha256 nội dung}) của cấu hình hợp đồng hiện hành, có bộ nhớ đệm.
    Nguồn: kho cấu hình có phiên bản trong metadata-db (governance/config_store.py); `contracts_dir` / biến môi trường
    CONTRACTS_DIR -> đọc thẳng thư mục đó.
    """
    from governance import config_store

    khoa, tai_lieu = config_store.documents("contracts", contracts_dir)
    da_luu = _BO_NHO_DEM.get(khoa)
    if da_luu is None or da_luu[0] is not tai_lieu:
        danh_sach, bam = [], {}
        for ten_file, noi_dung in tai_lieu.items():
            bam[ten_file] = hashlib.sha256(noi_dung.encode("utf-8")).hexdigest()
            danh_sach.append(_chuan_hoa_hop_dong(yaml.safe_load(noi_dung), ten_file))
        _BO_NHO_DEM[khoa] = da_luu = (tai_lieu, danh_sach, bam)
    return da_luu


def config_manifest(contracts_dir: Optional[str] = None) -> dict:
    """{tên tệp hợp đồng: SHA-256 (12 ký tự đầu) nội dung}, để biết tệp nào đổi giữa hai phiên bản cấu hình."""
    return {ten: bam[:12] for ten, bam in _doc_thu_muc(contracts_dir)[2].items()}


def config_version(contracts_dir: Optional[str] = None) -> str:
    """
    Phiên bản cấu hình = SHA-256 (12 ký tự đầu) của nội dung mọi contracts/*.yaml, sắp xếp theo tên tệp
    (kèm tên tệp, để đổi tên / thêm / xóa hợp đồng cũng đổi phiên bản). Không dựa vào trường `version` gõ tay.
    """
    bam = hashlib.sha256()
    for ten, bam_tep in sorted(_doc_thu_muc(contracts_dir)[2].items()):
        bam.update(f"{ten}:{bam_tep}\n".encode("utf-8"))
    return bam.hexdigest()[:12]


def changed_files(manifest_cu: dict, manifest_moi: dict) -> list[str]:
    """Các tệp hợp đồng thêm / xóa / sửa giữa hai manifest (config_manifest)."""
    return sorted(ten for ten in set(manifest_cu) | set(manifest_moi) if manifest_cu.get(ten) != manifest_moi.get(ten))


def contract_rule(ten_bang: str, duong_dan: str, mac_dinh=None, contracts_dir: Optional[str] = None):
    """
    Giá trị luật trong hợp đồng của `ten_bang` theo đường dẫn chấm, ví dụ "cohort.min_age", "columns.bmi.min".
    Hợp đồng / khóa thiếu (hoặc trống) -> `mac_dinh` và in cảnh báo (một lần mỗi khóa), để pipeline vẫn chạy như cũ.
    """
    gia_tri = _tra_duong_dan(_tim_hop_dong(ten_bang, contracts_dir), duong_dan)
    if gia_tri is None:
        if (ten_bang, duong_dan) not in _DA_CANH_BAO:
            _DA_CANH_BAO.add((ten_bang, duong_dan))
            print(f"CẢNH BÁO: hợp đồng {ten_bang} thiếu '{duong_dan}', dùng giá trị mặc định {mac_dinh}")
        return mac_dinh
    return copy.deepcopy(gia_tri)


def _tra_duong_dan(hop_dong: Optional[dict], duong_dan: str):
    """Đi theo đường dẫn chấm trong hợp đồng; khóa đầu không có ở mức hợp đồng thì thử trong columns."""
    if hop_dong is None:
        return None
    phan = duong_dan.split(".")
    nut = hop_dong if phan[0] in hop_dong or phan[0] not in hop_dong["columns"] else hop_dong["columns"]
    for khoa in phan:
        if not isinstance(nut, dict) or khoa not in nut:
            return None
        nut = nut[khoa]
    return nut


def _dinh_dang_so(gia_tri) -> str:
    return f"{gia_tri:g}" if isinstance(gia_tri, float) else str(gia_tri)


def fill_contract_values(mau: str, contracts_dir: Optional[str] = None) -> str:
    """
    Điền các chỗ `{hd:<bảng>:<đường.dẫn>}` trong chuỗi bằng giá trị trong hợp đồng, ví dụ
    "ngoài [{hd:standardized_patients:height_cm.min}, {hd:standardized_patients:height_cm.max}] cm".
    Khóa không có trong hợp đồng -> để '?' (mô tả lineage không được gõ số tay).
    """
    def thay(khop):
        gia_tri = _tra_duong_dan(_tim_hop_dong(khop.group(1), contracts_dir), khop.group(2))
        return "?" if gia_tri is None else _dinh_dang_so(gia_tri)

    return _MAU_GIA_TRI.sub(thay, mau)


def load_contracts(contracts_dir: Optional[str] = None) -> list[dict]:
    """Đọc tất cả file *.yaml trong thư mục hợp đồng, trả về danh sách hợp đồng (bản sao, sửa thoải mái)."""
    return copy.deepcopy(_hop_dong_da_doc(contracts_dir))


def find_contract(ten_bang: str, contracts_dir: Optional[str] = None) -> Optional[dict]:
    """
    Tìm hợp đồng áp dụng cho `ten_bang`.
    Ưu tiên hợp đồng ghi đúng tên bảng; nếu không có thì dùng hợp đồng có mẫu `*` khớp.
    Không tìm thấy -> trả về None. Trả về bản sao (sửa thoải mái).
    """
    hop_dong = _tim_hop_dong(ten_bang, contracts_dir)
    return None if hop_dong is None else copy.deepcopy(hop_dong)


def _tim_hop_dong(ten_bang: str, contracts_dir: Optional[str] = None) -> Optional[dict]:
    """Như find_contract nhưng trả về bản trong bộ nhớ đệm (KHÔNG sửa), cho các lần tra cứu chỉ đọc."""
    hop_dong_list = _hop_dong_da_doc(contracts_dir)

    # 1. Khớp chính xác tên bảng
    for hop_dong in hop_dong_list:
        if ten_bang in hop_dong["applies_to"]:
            return hop_dong

    # 2. Khớp theo mẫu (ví dụ raw_patient_hospital_*)
    for hop_dong in hop_dong_list:
        for mau in hop_dong["applies_to"]:
            if fnmatch.fnmatchcase(ten_bang, mau):
                return hop_dong
    return None


def get_sensitive_columns(hop_dong: dict) -> list[str]:
    """Danh sách cột nhạy cảm (sensitive: true) của hợp đồng, dùng cho register_dataset."""
    return [ten for ten, luat in hop_dong["columns"].items() if luat.get("sensitive")]


def get_required_columns(hop_dong: dict) -> list[str]:
    """Danh sách cột bắt buộc (required: true) của hợp đồng."""
    return [ten for ten, luat in hop_dong["columns"].items() if luat.get("required")]


def contract_label(hop_dong: Optional[dict]) -> str:
    """Nhãn ngắn của hợp đồng để lưu kèm catalog / provenance, ví dụ 'raw_patient v1.0'."""
    return f"{hop_dong['name']} v{hop_dong['version']}" if hop_dong else ""


def catalog_metadata(ten_bang: str, contracts_dir: Optional[str] = None) -> dict:
    """
    Thông tin lấy từ hợp đồng để đăng ký catalog (register_dataset(..., **catalog_metadata(ten))):
    sensitive_columns, description, contract. Bảng chưa có hợp đồng -> các giá trị rỗng.
    """
    hop_dong = find_contract(ten_bang, contracts_dir)
    if hop_dong is None:
        return {"sensitive_columns": "", "description": "", "contract": ""}
    return {
        "sensitive_columns": ",".join(get_sensitive_columns(hop_dong)),
        "description": str(hop_dong.get("description") or ""),
        "contract": contract_label(hop_dong),
    }


if __name__ == "__main__":
    print(f"Thư mục hợp đồng: {thu_muc_hop_dong()} - phiên bản cấu hình {config_version()}\n")
    for hd in load_contracts():
        print(f"- {hd['name']} (v{hd['version']}, chủ sở hữu: {hd['owner']})")
        print(f"    áp dụng cho : {', '.join(hd['applies_to'])}")
        print(f"    cột bắt buộc: {', '.join(get_required_columns(hd))}")
        print(f"    cột nhạy cảm: {', '.join(get_sensitive_columns(hd)) or '(không có)'}")

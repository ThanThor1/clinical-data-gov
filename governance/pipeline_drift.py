"""
Phát hiện vi phạm governance do PIPELINE thay đổi (code biến đổi sai), không phải do dữ liệu nguồn.

Hợp đồng dữ liệu chỉ bắt được lỗi làm giá trị ra ngoài luật (sai kiểu, ngoài khoảng, ...). Một lỗi code tinh vi
vẫn có thể cho ra dữ liệu "đúng luật" nhưng sai nghĩa, ví dụ đổi cân nặng sang pound (70 kg -> 154, vẫn trong
[20, 400]) hay đảo nhãn tử vong (vẫn là 0/1). Cách bắt: mỗi phiên bản bảng đầu ra lưu kèm phiên bản code,
dấu vân tay đầu vào và hồ sơ đầu ra (governance/provenance.record_dataset_version). Trước khi ghi phiên bản mới:

    đã có phiên bản do CHÍNH code này tạo từ CÙNG đầu vào -> bỏ qua (chạy lại, kết quả đã được chấp nhận)
    code đã được duyệt là cố ý đổi đầu ra (approve_code_version) -> bỏ qua
    có phiên bản do code KHÁC tạo từ CÙNG đầu vào (tìm cả lịch sử, không chỉ phiên bản mới nhất)
        -> so với phiên bản đó; lệch -> BREAKING PIPELINE_OUTPUT_DRIFT, chặn không ghi (chắc chắn do code)
    không có, nhưng phiên bản mới nhất do code khác tạo (code và dữ liệu cùng đổi):
        bên gọi tách được PHẦN bảng có đầu vào y hệt phiên bản mới nhất (bảng standardized: các viện không có lô mới /
        bị sửa - kết quả một viện chỉ phụ thuộc lô của viện đó) -> so phần đó ở bản cũ và bản mới như "cùng đầu
        vào"; lệch -> BREAKING, chặn (chắc chắn do code, dù cùng lúc có lô mới)
        không tách được (mọi viện đều đổi, hoặc bảng AI-ready) -> so cả bảng với phiên bản mới nhất; lệch -> WARNING
        (không tách được nguyên nhân)
    phiên bản mới nhất do chính code này tạo -> bỏ qua (thay đổi do dữ liệu, đã có cổng kiểm tra)
  So: cột bị thêm / bớt / đổi kiểu; trung bình cột số lệch > 20%; % ô trống tăng > 10 điểm; số dòng khác (chỉ khi
  cùng đầu vào: cùng đầu vào thì code đúng phải ra cùng số dòng).

Phiên bản của pipeline là CẶP (phiên bản code, phiên bản cấu hình = băm contracts/*.yaml). Chỉ hợp đồng đổi (ví dụ
sửa ngưỡng cohort) mà CÙNG đầu vào (hoặc phần cùng đầu vào tách được, như trên), đầu ra lệch -> WARNING PIPELINE_OUTPUT_DRIFT kèm tên hợp đồng đã đổi, KHÔNG chặn:
đổi hợp đồng là cố ý, nhưng phải để lại dấu vết để người dùng bảng AI-ready biết đầu ra đổi vì sao. Code cũng đổi thì
xử lý như đổi code (ở trên). Bản ghi cũ chưa có phiên bản cấu hình ('') coi như cùng cấu hình.

Thay đổi đầu ra là CỐ Ý (sửa lỗi, thêm nguồn ...) thì kỹ sư dữ liệu duyệt phiên bản code / phiên bản cấu hình trên
dashboard (trang Sự cố & vi phạm, tab "Duyệt thay đổi code") hoặc bằng lệnh:
    python -m governance.pipeline_drift --duyet <phiên bản code> --nguoi engineer_alice --ly-do "..."
    python -m governance.pipeline_drift --duyet-cau-hinh <phiên bản cấu hình> --nguoi engineer_alice --ly-do "..."
"""

import argparse
import json
import os
import sys
from typing import Callable, Optional, Sequence

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from catalog_access import log_event
from catalog_access.init_db import get_db_connection, now_str
from governance.provenance import (config_changes, get_code_version, get_config_version, input_fingerprint,
                                   tom_tat_ho_so)
from governance.violation_engine import report_violation

NGUONG_LECH_TRUNG_BINH = 0.20
NGUONG_TANG_O_TRONG = 10.0

# Tắt bộ phát hiện (chỉ dùng trong thực nghiệm E2 để đo khi KHÔNG có bộ phát hiện thì lỗi lọt vào bao nhiêu dòng):
# gán thẳng biến này khi API chạy trong tiến trình; governance-api chạy riêng thì khởi động với PIPELINE_DRIFT_CHECK=0.
BAT_KIEM_TRA = os.environ.get("PIPELINE_DRIFT_CHECK", "1") != "0"


def compare_outputs(cu: dict, moi: dict, cung_dau_vao: bool) -> list[tuple[Optional[str], str]]:
    """So hồ sơ đầu ra cũ và mới (dạng tom_tat_ho_so). Trả về [(cột hoặc None, mô tả lệch)]."""
    lech = []
    if cung_dau_vao and cu["so_dong"] != moi["so_dong"]:
        lech.append((None, f"số dòng {cu['so_dong']} -> {moi['so_dong']} dù cùng đầu vào"))
    for cot in cu["cot"]:
        if cot not in moi["cot"]:
            lech.append((cot, f"cột '{cot}' không còn trong đầu ra"))
    for cot, tt in moi["cot"].items():
        tt_cu = cu["cot"].get(cot)
        if tt_cu is None:
            lech.append((cot, f"cột mới '{cot}' trong đầu ra"))
            continue
        if "unknown" not in (tt_cu["type"], tt["type"]) and tt_cu["type"] != tt["type"]:
            lech.append((cot, f"cột '{cot}' đổi kiểu {tt_cu['type']} -> {tt['type']}"))
        if tt["null_pct"] - tt_cu["null_pct"] > NGUONG_TANG_O_TRONG:
            lech.append((cot, f"cột '{cot}' trống {tt_cu['null_pct']}% -> {tt['null_pct']}%"))
        a, b = tt_cu.get("mean"), tt.get("mean")
        if a is not None and b is not None and abs(b - a) > NGUONG_LECH_TRUNG_BINH * max(abs(a), abs(b), 1e-9):
            lech.append((cot, f"cột '{cot}' trung bình {a:g} -> {b:g} ({(b - a) / abs(a) * 100 if a else float('inf'):+.0f}%)"))
    return lech


def _duyet(bang: str, hanh_dong: str, ten: str, nguoi_duyet: str, phien_ban: str, ly_do: str,
           db_path: Optional[str]) -> None:
    from governance.config_admin import yeu_cau_quan_tri

    yeu_cau_quan_tri(nguoi_duyet, hanh_dong, db_path, viec=f"duyệt {ten}")
    conn = get_db_connection(db_path)
    cot = "code_version" if bang == "code_approvals" else "config_version"
    conn.execute(f"INSERT INTO {bang} ({cot}, approved_by, reason, approved_at) VALUES (?, ?, ?, ?) "
                 f"ON CONFLICT({cot}) DO UPDATE SET approved_by = excluded.approved_by, reason = excluded.reason, "
                 "approved_at = excluded.approved_at", (phien_ban, nguoi_duyet, ly_do, now_str()))
    conn.commit()
    conn.close()
    log_event(ai=nguoi_duyet, hanh_dong=f"{hanh_dong}:{phien_ban}", bang="", ket_qua="SUCCESS", db_path=db_path)


def approve_code_version(nguoi_duyet: str, code_version: str, ly_do: str = "", db_path: Optional[str] = None) -> None:
    """Kỹ sư dữ liệu duyệt: phiên bản code này CỐ Ý đổi đầu ra -> bộ phát hiện không chặn nó nữa. Ghi audit."""
    _duyet("code_approvals", "approve_code_version", "phiên bản code", nguoi_duyet, code_version, ly_do, db_path)


def approve_config_version(nguoi_duyet: str, config_version: str, ly_do: str = "",
                           db_path: Optional[str] = None) -> None:
    """Duyệt: phiên bản cấu hình (hợp đồng) này CỐ Ý đổi đầu ra -> không ghi cảnh báo lệch nữa. Ghi audit."""
    _duyet("config_approvals", "approve_config_version", "phiên bản cấu hình", nguoi_duyet, config_version, ly_do,
           db_path)


def _cac_lan_duyet(bang: str, db_path: Optional[str]) -> list[dict]:
    conn = get_db_connection(db_path)
    dong = conn.execute(f"SELECT * FROM {bang} ORDER BY approved_at").fetchall()
    conn.close()
    return [dict(d) for d in dong]


def get_code_approvals(db_path: Optional[str] = None) -> list[dict]:
    """Các phiên bản code đã duyệt (code_version, approved_by, reason, approved_at), cũ trước."""
    return _cac_lan_duyet("code_approvals", db_path)


def get_config_approvals(db_path: Optional[str] = None) -> list[dict]:
    """Các phiên bản cấu hình (hợp đồng) đã duyệt (config_version, approved_by, reason, approved_at), cũ trước."""
    return _cac_lan_duyet("config_approvals", db_path)


def check_pipeline_drift(table_name: str, ho_so: dict, inputs: list[tuple[str, int]],
                         db_path: Optional[str] = None,
                         phan_cung_dau_vao: Optional[Callable[[dict], Optional[tuple[dict, dict, str]]]] = None,
                         code_version: Optional[str] = None, phan: Optional[Sequence] = None
                         ) -> tuple[bool, list[str]]:
    """
    Gọi TRƯỚC khi ghi phiên bản mới của `table_name` (hồ sơ đầu ra `ho_so`, đầu vào `inputs`).
    Trả về (được ghi?, danh sách mô tả lệch). Lệch thì ghi vi phạm PIPELINE_OUTPUT_DRIFT (xem đầu file).
    phan_cung_dau_vao(phiên bản trước) -> (hồ sơ cũ, hồ sơ mới, mô tả) | None: hồ sơ của PHẦN bảng có đầu vào y hệt
    phiên bản trước, ở bản cũ và bản mới (bảng standardized: các viện không có lô mới / bị sửa). Chỉ gọi khi code
    hoặc hợp đồng đổi mà tập đầu vào cả bảng cũng đổi: so trên phần đó như "cùng đầu vào" -> lệch là do code, chặn được.
    phan: kết quả phan_cung_dau_vao đã tính sẵn (qua API, xem previous_version_for_subset).
    code_version: phiên bản code của pipeline gọi tới; không truyền -> tính tại chỗ.
    """
    if phan is not None and phan_cung_dau_vao is None:
        da_tinh = tuple(phan)
        phan_cung_dau_vao = lambda _truoc: da_tinh  # noqa: E731
    if not BAT_KIEM_TRA:
        return True, []
    trang_thai = _so_voi_truoc(table_name, inputs, db_path, code_version)
    if trang_thai is None:
        return True, []
    truoc, code_moi, cau_hinh_moi, code_doi, cau_hinh_doi, cung_dau_vao = trang_thai
    # Đầu vào cả bảng đổi: so trên phần có đầu vào y hệt (nếu bên gọi tách được) - lệch ở đó chắc chắn do pipeline
    phan = phan_cung_dau_vao(dict(truoc)) if (not cung_dau_vao and phan_cung_dau_vao is not None) else None
    return _ket_luan(table_name, ho_so, db_path, truoc, code_moi, cau_hinh_moi, code_doi, cau_hinh_doi,
                     cung_dau_vao, phan)


def previous_version_for_subset(table_name: str, inputs: list[tuple[str, int]], db_path: Optional[str] = None,
                                code_version: Optional[str] = None) -> Optional[dict]:
    """
    Phiên bản trước mà check_pipeline_drift sẽ cần so TỪNG PHẦN (code / hợp đồng đổi và đầu vào cả bảng cũng đổi);
    None nếu không cần. Qua API: pipeline gọi hàm này trước, tự tính hồ sơ phần cùng đầu vào trên dữ liệu của mình
    (nền tảng không đọc dữ liệu), rồi gửi kết quả vào check_pipeline_drift(phan=...).
    """
    if not BAT_KIEM_TRA:
        return None
    trang_thai = _so_voi_truoc(table_name, inputs, db_path, code_version)
    if trang_thai is None or trang_thai[5]:
        return None
    return dict(trang_thai[0])


def _so_voi_truoc(table_name: str, inputs: list[tuple[str, int]], db_path: Optional[str],
                  code_version: Optional[str]) -> Optional[tuple]:
    """(phiên bản trước, code mới, cấu hình mới, code đổi?, cấu hình đổi?, cùng đầu vào?) hoặc None nếu không cần so."""
    code_moi = code_version or get_code_version()
    cau_hinh_moi = get_config_version()
    dau_vao = input_fingerprint(inputs, db_path)
    cau_lenh = ("SELECT id, table_version, file_path, code_version, config_version, input_fingerprint, profile_json "
                "FROM dataset_versions "
                "WHERE table_name = ? AND profile_json != ''")
    conn = get_db_connection(db_path)
    # Cùng cặp (code, cấu hình) và cùng đầu vào đã từng ghi -> chạy lại, kết quả đã được chấp nhận
    da_tai_lap = conn.execute(cau_lenh + " AND code_version = ? AND config_version IN (?, '') "
                              "AND input_fingerprint = ? LIMIT 1",
                              (table_name, code_moi, cau_hinh_moi, dau_vao)).fetchone() is not None
    duyet_code = conn.execute("SELECT 1 FROM code_approvals WHERE code_version = ?", (code_moi,)).fetchone() is not None
    duyet_cau_hinh = conn.execute("SELECT 1 FROM config_approvals WHERE config_version = ?",
                                  (cau_hinh_moi,)).fetchone() is not None
    truoc = (conn.execute(cau_lenh + " AND input_fingerprint = ? ORDER BY id DESC LIMIT 1",
                          (table_name, dau_vao)).fetchone()
             or conn.execute(cau_lenh + " ORDER BY id DESC LIMIT 1", (table_name,)).fetchone())
    conn.close()
    if truoc is None or da_tai_lap:
        return None
    code_doi = truoc["code_version"] != code_moi and not duyet_code
    cau_hinh_doi = truoc["config_version"] not in ("", cau_hinh_moi) and not duyet_cau_hinh
    cung_dau_vao = truoc["input_fingerprint"] == dau_vao
    if not code_doi and not cau_hinh_doi:
        return None
    return truoc, code_moi, cau_hinh_moi, code_doi, cau_hinh_doi, cung_dau_vao


def _ket_luan(table_name: str, ho_so: dict, db_path: Optional[str], truoc, code_moi: str, cau_hinh_moi: str,
              code_doi: bool, cau_hinh_doi: bool, cung_dau_vao: bool, phan) -> tuple[bool, list[str]]:
    if phan is not None:
        lech = compare_outputs(tom_tat_ho_so(phan[0]), tom_tat_ho_so(phan[1]), True)
        so_cung_dau_vao, cach_so = True, f"so trên {phan[2]} (đầu vào y hệt phiên bản trước)"
    elif code_doi or cung_dau_vao:
        # Chỉ hợp đồng đổi mà đầu vào cũng đổi: không so (đầu vào đổi thì đã có các cổng kiểm tra dữ liệu)
        lech = compare_outputs(json.loads(truoc["profile_json"]), tom_tat_ho_so(ho_so), cung_dau_vao)
        so_cung_dau_vao = cung_dau_vao
        cach_so = ("CÙNG đầu vào" if cung_dau_vao else
                   "đầu vào cũng đổi và không tách được phần cùng đầu vào để so")
    else:
        return True, []
    if not lech:
        return True, []
    hop_dong_doi = ""
    if cau_hinh_doi:
        tep = config_changes(truoc["config_version"], db_path)
        hop_dong_doi = (f"hợp đồng dữ liệu đổi {truoc['config_version']} -> {cau_hinh_moi}: "
                        + ", ".join(t.rsplit(".", 1)[0] for t in tep))
    if code_doi:
        chan = so_cung_dau_vao
        boi_canh = (f"code pipeline đổi {truoc['code_version']} -> {code_moi}, {cach_so} "
                    + ("nên lệch do code" if so_cung_dau_vao else "nên chưa chắc do code")
                    + (f"; {hop_dong_doi}" if hop_dong_doi else ""))
    else:
        # Đổi hợp đồng là cố ý: cảnh báo kèm tên hợp đồng, không chặn (duyệt bằng approve_config_version)
        chan = False
        boi_canh = f"{hop_dong_doi}, {cach_so} và cùng code nên lệch do hợp đồng (cố ý, không chặn)"
    for cot, mo_ta in lech:
        report_violation("PIPELINE_OUTPUT_DRIFT", "BREAKING" if chan else "WARNING", table_name,
                         f"{mo_ta} ({boi_canh})", column=cot, blocked=chan, db_path=db_path)
    return not chan, [mo_ta for _, mo_ta in lech]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Duyệt phiên bản code / cấu hình pipeline cố ý đổi đầu ra")
    nhom = parser.add_mutually_exclusive_group(required=True)
    nhom.add_argument("--duyet", help="phiên bản code (xem cột code_version trên dashboard)")
    nhom.add_argument("--duyet-cau-hinh", help="phiên bản cấu hình (băm contracts/*.yaml, cột config_version)")
    parser.add_argument("--nguoi", required=True, help="tài khoản người duyệt (vai trò data_engineer)")
    parser.add_argument("--ly-do", default="", help="lý do đổi đầu ra")
    tham_so = parser.parse_args()
    if tham_so.duyet:
        approve_code_version(tham_so.nguoi, tham_so.duyet, tham_so.ly_do)
        print(f"Đã duyệt phiên bản code {tham_so.duyet}")
    else:
        approve_config_version(tham_so.nguoi, tham_so.duyet_cau_hinh, tham_so.ly_do)
        print(f"Đã duyệt phiên bản cấu hình {tham_so.duyet_cau_hinh}")

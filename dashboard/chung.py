"""
Phần dùng chung của dashboard: đọc metadata QUA governance-api, nhãn dễ hiểu cho người xem, tiện ích vẽ sơ đồ.

Dashboard không mở metadata DB: mọi số liệu lấy từ governance-api (governance_client) bằng token của người đã
đăng nhập (app.py đặt nguồn token), nên API kiểm quyền và ghi audit đúng người xem.
Các trang ở dashboard/app_pages/ import module này (app.py đã thêm dashboard/ vào sys.path).
"""

import re
from typing import Optional

import pandas as pd
import streamlit as st

from governance_client.catalog import list_datasets
from governance_client.hop_dong import find_contract
from governance_client.provenance import get_batches, get_runs
from governance_client.quyen import get_role_info
from governance_client.vi_pham import get_violations

TEN_TANG = {"raw": "Raw", "standardized": "Standardized", "ai_ready": "AI-ready"}

TRANG_THAI_VI_PHAM = {"OPEN": "Đang mở", "RESOLVED": "Đã xử lý", "SUPERSEDED": "Đã ghi nhận lại",
                      "ACKNOWLEDGED": "Đã chấp nhận rủi ro"}
TRANG_THAI_LAN_CHAY = {"SUCCESS": "Thành công", "PARTIAL": "Một phần bị chặn", "BLOCKED": "Bị chặn",
                       "FAILED": "Lỗi", "RUNNING": "Đang chạy"}

# Loại lỗi -> (tên dễ hiểu, việc cần làm). Người xem không cần thuộc mã lỗi để biết phải làm gì.
LOI = {
    "SCHEMA_COLUMN_RENAMED": ("Bệnh viện đổi tên cột",
                              "Nếu nội dung cột không đổi: duyệt đổi tên ngay trên trang này. Nếu khác: yêu cầu viện gửi lại."),
    "SCHEMA_COLUMN_REMOVED": ("Bệnh viện xóa cột", "Yêu cầu viện gửi lại đợt dữ liệu đủ cột."),
    "SCHEMA_TYPE_CHANGED": ("Sai kiểu dữ liệu", "Kiểm tra định dạng file viện gửi (ví dụ số bị ghi kèm đơn vị)."),
    "SCHEMA_COLUMN_ADDED": ("Bệnh viện thêm cột", "Không cần làm gì; cột mới chưa được dùng."),
    "MISSING_REQUIRED_COLUMN": ("Thiếu cột bắt buộc", "Yêu cầu viện gửi lại đủ cột theo hợp đồng dữ liệu."),
    "NO_CONTRACT": ("Bảng chưa có hợp đồng dữ liệu", "Viết hợp đồng trên trang Cấu hình (Hợp đồng → + Tài liệu mới)."),
    "COMPLETENESS": ("Thiếu quá nhiều giá trị", "Liên hệ viện kiểm tra quy trình ghi nhận rồi gửi lại."),
    "CONFORMANCE": ("Giá trị sai định dạng", "Liên hệ viện sửa định dạng rồi gửi lại."),
    "PLAUSIBILITY": ("Giá trị phi lý (ngoài khoảng hợp lý)", "Liên hệ viện kiểm tra thiết bị / nhập liệu rồi gửi lại."),
    "PRIVACY_SENSITIVE_COLUMN": ("Lộ cột định danh ở tầng AI-ready", "Sửa pipeline: bỏ hoặc giả danh cột đó."),
    "PRIVACY_UNDECLARED_COLUMN": ("Cột lạ ở tầng AI-ready", "Khai báo cột trong hợp đồng hoặc bỏ khỏi pipeline."),
    "PROVENANCE_UNVERIFIED": ("Bảng bị sửa ngoài pipeline", "Chạy lại pipeline để tạo lại bảng từ dữ liệu gốc."),
    "PIPELINE_OUTPUT_DRIFT": ("Code pipeline đổi làm kết quả lệch",
                              "Sửa code; nếu cố ý đổi kết quả thì kỹ sư duyệt ở tab \"Duyệt thay đổi code\" "
                              "của trang Sự cố & vi phạm."),
    "RAW_BATCH_MODIFIED": ("File đã nhận bị gửi lại với nội dung khác",
                           "Xác nhận với viện đây là bản sửa có chủ đích. Bảng AI-ready đã dựng từ bản cũ: "
                           "mô hình đã huấn luyện trên đó cần đánh giá lại."),
    "UNSUBMITTED_RAW_FILE": ("Tệp raw không được báo gửi",
                             "Pipeline đã bỏ qua tệp. Xác minh ai ghi tệp; dữ liệu thật thì viện gửi lại qua API."),
    "SEMANTIC_MISMATCH": ("Nguồn định nghĩa cột khác hợp đồng", "Không cần sửa dữ liệu; người dùng phải biết khi phân tích."),
    "DISTRIBUTION_INCONSISTENCY": ("Phân phối lệch giữa các lô gửi",
                                   "Lệch nhiều (nghi sai đơn vị đo): liên hệ viện xác nhận đơn vị và gửi lại."),
    "LABEL_INTEGRITY": ("Nhãn không đáng tin", "Kiểm tra cách ánh xạ nhãn và dữ liệu kết cục của nguồn."),
    "DUPLICATE_RECORD": ("Bản ghi trùng", "Kiểm tra bước ghép bảng trong pipeline."),
    "MULTIPLE_STAYS": ("Một người nằm ICU nhiều lượt", "Khi chia train / test phải tách theo người (cột person_hash)."),
    "REIDENTIFICATION_RISK": ("Nguy cơ nhận ra bệnh nhân", "Gộp tuổi theo nhóm trước khi chia sẻ ra ngoài."),
    "LINEAGE_CHANGED": ("Bản đồ lineage đổi theo code",
                        "Xem cạnh thêm / bớt trong chi tiết: nếu không phải thay đổi cố ý thì kiểm tra lại code biến đổi."),
    "LINEAGE_INCOMPLETE": ("Cột không truy được về nguồn",
                           "Cột tạo từ hằng số hoặc nguồn chưa gửi cột đó: kiểm tra code biến đổi và dữ liệu nguồn."),
    "LINEAGE_STALE": ("Lineage trỏ tới cột không còn",
                      "Bản đồ cũ: chạy lại pipeline; vẫn còn thì xóa cạnh viết tay / đổi tên đã lỗi thời."),
    "LINEAGE_FALLBACK": ("Lineage đang dùng bản viết tay",
                         "Bật OpenLineage (OPENLINEAGE_ENABLED=1, có mạng lần đầu để tải jar) rồi chạy lại pipeline."),
    "UNREGISTERED_DATASET": ("Dữ liệu trong kho chưa vào danh mục",
                             "Dữ liệu được chép thẳng vào kho: đưa qua pipeline.ingest_raw (raw) hoặc xóa bảng ghi tay."),
}

MUC_DO = {"BREAKING": ("Chặn", "red"), "CRITICAL": ("Chặn", "red"), "WARNING": ("Cảnh báo", "orange"),
          "INFO": ("Thông tin", "blue")}
KET_QUA_KIEM_TRA = {"PASS": ("Đạt", "green", ":material/check_circle:"),
                    "WARNING": ("Cảnh báo", "orange", ":material/warning:"),
                    "BREAKING": ("Chặn", "red", ":material/block:"),
                    "SKIPPED": ("Bỏ qua", "gray", ":material/remove:"),
                    "INFO": ("Thông tin", "blue", ":material/info:")}


def ten_loi(ma: str) -> str:
    return LOI.get(ma, (ma, ""))[0]


def cach_xu_ly(ma: str) -> str:
    return LOI.get(ma, ("", ""))[1]


def huy_hieu_muc_do(muc: str) -> str:
    """Markdown badge cho mức độ, ví dụ ':red-badge[Chặn]'."""
    ten, mau = MUC_DO.get(muc, (muc, "gray"))
    return f":{mau}-badge[{ten}]"


# ---------------------------------------------------------------------------
# Người dùng hiện tại
# ---------------------------------------------------------------------------

def nguoi_dung() -> str:
    return st.session_state["nguoi_dung"]


def vai_tro() -> dict:
    """Vai trò của người đang đăng nhập (giữ trong phiên vài chục giây: menu hỏi nhiều lần mỗi lượt vẽ)."""
    luu = st.session_state.get("_vai_tro")
    if luu is None or luu[0] != nguoi_dung() or pd.Timestamp.now().timestamp() - luu[1] > 30:
        luu = (nguoi_dung(), pd.Timestamp.now().timestamp(), get_role_info(nguoi_dung()))
        st.session_state["_vai_tro"] = luu
    return luu[2]


# Các trang: tệp -> (tên trong menu, icon)
TRANG = {
    "tong_quan.py": ("Tổng quan", ":material/dashboard:"),
    "demo.py": ("Demo trực tiếp", ":material/science:"),
    "du_lieu_ai.py": ("Dữ liệu AI-ready", ":material/verified:"),
    "danh_muc.py": ("Danh mục dữ liệu", ":material/menu_book:"),
    "quyen_cua_toi.py": ("Quyền của tôi", ":material/lock_person:"),
    "su_co.py": ("Sự cố & vi phạm", ":material/report:"),
    "nguon_goc.py": ("Nguồn gốc (lineage)", ":material/account_tree:"),
    "lich_su.py": ("Lịch sử tạo dữ liệu", ":material/history:"),
    "audit.py": ("Nhật ký audit", ":material/receipt_long:"),
    "cau_hinh.py": ("Cấu hình", ":material/tune:"),
}


def trang_duoc_xem() -> set:
    """Các tệp trang tài khoản hiện tại được thấy trong menu (theo vai trò ở policies.yaml)."""
    v = vai_tro()
    doc_du_lieu = bool(v.get("can_read")) and any(t in v.get("allowed_tiers", [])
                                                  for t in ("raw", "standardized", "ai_ready"))
    tep = {"tong_quan.py", "danh_muc.py", "quyen_cua_toi.py"}
    if doc_du_lieu:
        tep |= {"du_lieu_ai.py", "su_co.py", "nguon_goc.py", "lich_su.py"}
    if v.get("can_view_audit"):
        tep.add("audit.py")
    if doc_du_lieu and v.get("can_write"):
        tep.add("demo.py")
    if v.get("role") == "data_engineer":            # sửa hợp đồng, nguồn, phân quyền (governance/config_admin.py)
        tep.add("cau_hinh.py")
    return tep


def lien_ket(tep: str, nhan: str, **kw) -> None:
    """Liên kết sang trang khác - chỉ hiện nếu tài khoản được xem trang đó."""
    if tep in trang_duoc_xem():
        st.page_link(f"app_pages/{tep}", label=nhan, icon=TRANG[tep][1], **kw)


def ten_vai_tro() -> str:
    v = vai_tro()
    return v.get("display_name", v["role"])


# ---------------------------------------------------------------------------
# Đọc metadata qua governance-api
# ---------------------------------------------------------------------------

COT_VI_PHAM = ["id", "error_type", "severity", "hospital", "affected_table", "affected_ai_table", "action", "details",
               "timestamp", "run_id", "batch", "status", "resolved_at", "resolved_run_id", "resolution", "signature"]


def vi_pham() -> pd.DataFrame:
    """Mọi vi phạm, mới nhất trước."""
    df = pd.DataFrame(get_violations())
    return df.reindex(columns=COT_VI_PHAM) if df.empty else df[[c for c in COT_VI_PHAM if c in df.columns]]


def lan_chay(limit: int = 200) -> list[dict]:
    return get_runs(limit=limit)


def lan_chay_co_lo(cac_lan: list[dict]) -> tuple[Optional[dict], list[dict]]:
    """Lần chạy gần nhất có đọc lô dữ liệu raw (lần chuẩn hóa), kèm các lô của nó."""
    for r in cac_lan:
        lo = get_batches(r["run_id"])
        if lo:
            return r, lo
    return None, []


def gop_vien(ten_bang: str) -> str:
    """'raw_patient_hospital_146' -> 'raw_patient_hospital_*' (gộp các bệnh viện khi vẽ sơ đồ)."""
    return re.sub(r"_hospital_[^.]+$", "_hospital_*", ten_bang)


def tu_dien_cot(ten_bang: str) -> Optional[pd.DataFrame]:
    """Từ điển cột theo hợp đồng dữ liệu của bảng (None nếu chưa có hợp đồng)."""
    hop_dong = find_contract(ten_bang)
    if not hop_dong:
        return None
    dong = []
    for cot, luat in hop_dong["columns"].items():
        khoang = ""
        if luat["min"] is not None or luat["max"] is not None:
            khoang = f"[{'' if luat['min'] is None else luat['min']}, {'' if luat['max'] is None else luat['max']}]"
        dong.append({
            "Cột": cot,
            "Mô tả": luat["description"],
            "Kiểu": luat["type"],
            "Bắt buộc": bool(luat["required"]),
            "Nhạy cảm": bool(luat["sensitive"]),
            "Khoảng hợp lý": khoang,
            "Giá trị cho phép": ", ".join(map(str, luat["allowed_values"] or [])) or (luat["pattern"] or ""),
            "% trống tối đa": luat["max_null_pct"],
        })
    return pd.DataFrame(dong)


# ---------------------------------------------------------------------------
# Sơ đồ Graphviz
# ---------------------------------------------------------------------------

MAU_TANG = {"nguon": "#e4e4e7", "raw": "#dbeafe", "standardized": "#fef3c7", "ai_ready": "#d1fae5"}
TEN_CUM = {"nguon": "Dữ liệu gốc của nguồn", "raw": "Raw (theo bệnh viện)", "standardized": "Standardized",
           "ai_ready": "AI-ready"}


def _tang_theo_ten(bang: str) -> str:
    if bang.startswith("ai_ready_"):
        return "ai_ready"
    if bang.startswith("standardized_"):
        return "standardized"
    return "raw"


@st.cache_data(ttl=10, show_spinner=False)
def bang_tang() -> dict:
    """Tên bảng -> tầng theo catalog: một lời gọi API cho cả sơ đồ thay vì hỏi từng nút (catalog như nhau với mọi
    người xem nên dùng chung bộ nhớ đệm)."""
    return {d["name"]: d["tier"] for d in list_datasets()}


def tang_cua_bang(bang: str, theo_catalog: Optional[dict] = None) -> str:
    """Tầng của bảng: 'nguon' cho dữ liệu gốc của nguồn; tra catalog trước, chưa đăng ký thì đoán theo tiền tố."""
    if bang.startswith("nguon_"):
        return "nguon"
    if theo_catalog is None:
        theo_catalog = bang_tang()
    return theo_catalog.get(bang) or _tang_theo_ten(bang)


def so_do_dot(canh: list[tuple[str, str]], nhan_nut=lambda n: n, tang_cua=tang_cua_bang, noi_bat=()) -> str:
    """Chuỗi DOT (Graphviz) từ danh sách cạnh; nút xếp theo cụm tầng từ trái sang phải."""
    nut = sorted({n for c in canh for n in c})
    dong = ['digraph G {', 'rankdir=LR; bgcolor="transparent"; nodesep=0.3; ranksep=0.9;',
            'node [shape=box, style="rounded,filled", fontname="Helvetica", fontsize=11, color="#a1a1aa", '
            'margin="0.15,0.08"];',
            'edge [color="#a1a1aa", arrowsize=0.6];']
    for tang in ("nguon", "raw", "standardized", "ai_ready"):
        trong = [n for n in nut if tang_cua(n) == tang]
        if not trong:
            continue
        dong.append(f'subgraph cluster_{tang} {{ label="{TEN_CUM[tang]}"; fontname="Helvetica"; fontsize=11; '
                    'fontcolor="#52525b"; color="#d4d4d8"; style="rounded,dashed";')
        for n in trong:
            vien = ', penwidth=2, color="#0f766e"' if n in noi_bat else ""
            dong.append(f'"{n}" [label="{nhan_nut(n)}", fillcolor="{MAU_TANG[tang]}"{vien}];')
        dong.append("}")
    for a, b in sorted(set(canh)):
        dong.append(f'"{a}" -> "{b}";')
    dong.append("}")
    return "\n".join(dong)


# ---------------------------------------------------------------------------
# Theo dõi lần chạy pipeline (tự làm mới, dùng ở thanh bên và trang Demo)
# ---------------------------------------------------------------------------

THOI_GIAN_CHAY_THUONG = 100          # giây: một lần chạy đầy đủ trên laptop (run_eval E3), để ước lượng tiến độ


def lan_chay_dang_dien_ra() -> Optional[dict]:
    """Lần chạy đang RUNNING (do dashboard, lịch hay dòng lệnh khởi động) bắt đầu trong 30 phút qua."""
    import van_hanh

    nen = van_hanh.dang_chay()
    if nen:
        return {"giay": nen["giay"], "mo_ta": nen["ghi_chu"], "tu_dashboard": True}
    for r in lan_chay(limit=5):
        if r["status"] != "RUNNING":
            continue
        giay = (pd.Timestamp.now() - pd.to_datetime(r["started_at"])).total_seconds()
        if giay <= 30 * 60:
            return {"giay": int(giay), "mo_ta": r.get("note") or "", "tu_dashboard": False}
    return None


@st.fragment(run_every=3)
def theo_doi_pipeline(chi_tiet: bool = False) -> None:
    """
    Trạng thái pipeline, tự làm mới mỗi 3 giây. Khi lần chạy vừa xong: tải lại cả trang để mọi số liệu cập nhật.
    chi_tiet=True: kèm nhật ký của lần chạy (trang Demo).
    """
    import van_hanh

    dang = lan_chay_dang_dien_ra()
    truoc = st.session_state.get("_pipeline_dang_chay", False)
    st.session_state["_pipeline_dang_chay"] = bool(dang)
    if truoc and not dang:
        st.session_state["_thong_bao_pipeline"] = "Pipeline chạy xong, số liệu đã được cập nhật"
        st.rerun()
    if not dang:
        if not chi_tiet:
            cuoi = lan_chay(limit=1)
            if cuoi:
                r = cuoi[0]
                st.caption(f":material/check_circle: Pipeline đang nghỉ · lần chạy cuối {r['started_at'][5:16]} · "
                           f"{TRANG_THAI_LAN_CHAY.get(r['status'], r['status'])}")
        return
    with st.container(border=True):
        st.markdown(f":orange[:material/progress_activity:] **Pipeline đang chạy** · {dang['giay']} giây")
        st.progress(min(dang["giay"] / THOI_GIAN_CHAY_THUONG, 0.97),
                    text=dang["mo_ta"][:80] or "raw → standardized → AI-ready")
        if chi_tiet and dang["tu_dashboard"]:
            st.code(van_hanh.nhat_ky() or "Đang khởi động Spark...", language=None, height=220)

"""
Dashboard quản trị dữ liệu lâm sàng đa bệnh viện (Streamlit, nhiều trang với st.navigation).

Mỗi trang trả lời câu hỏi của một nhóm người xem:
    Tổng quan              : hệ thống có ổn không, dữ liệu cho AI dùng được chưa, việc gì cần xử lý?   (mọi người)
    Demo trực tiếp         : gây một lỗi giả lập, chạy pipeline, xem hệ thống chặn rồi khôi phục       (kỹ sư dữ liệu)
    Dữ liệu AI-ready       : bảng AI-ready này có đáng tin không, rủi ro gì, lấy từ đâu?            (nhà nghiên cứu)
    Danh mục dữ liệu       : có những bảng nào, của ai, cột nào nhạy cảm?                            (mọi người)
    Quyền của tôi          : tôi được xem gì? (đọc thử một bảng qua lớp phân quyền)                  (mọi người)
    Sự cố & vi phạm        : cái gì đang hỏng, ở viện / lô nào, ảnh hưởng bảng AI nào, làm gì?       (kỹ sư dữ liệu)
    Nguồn gốc (lineage)    : biến này đến từ đâu, cột này hỏng thì ảnh hưởng gì?
    Lịch sử tạo (provenance): bảng được tạo khi nào, từ lô nào, có bị sửa ngoài pipeline không?
    Nhật ký audit          : ai đã làm gì, sổ có bị sửa không?                                         (kỹ sư dữ liệu)
Trang hiện theo vai trò (catalog_access/policies.yaml). Đăng nhập bằng mật khẩu (catalog_access/auth.py); mọi lần
đọc dữ liệu đi qua catalog_access.read_table nên được kiểm tra quyền và ghi sổ audit.

Chạy (từ gốc repo, để đọc theme ở .streamlit/config.toml): streamlit run dashboard/app.py
"""

import os
import sys

import streamlit as st

THU_MUC = os.path.dirname(os.path.abspath(__file__))
for duong_dan in (os.path.dirname(THU_MUC), THU_MUC):           # gốc repo (các gói của dự án) + dashboard/ (chung.py)
    if duong_dan not in sys.path:
        sys.path.insert(0, duong_dan)

from catalog_access.access import get_role_info, load_policies  # noqa: E402
from catalog_access.auth import authenticate  # noqa: E402
from catalog_access.init_db import init_database  # noqa: E402

st.set_page_config(page_title="Quản trị dữ liệu lâm sàng", page_icon=":material/health_and_safety:", layout="wide")

# DB cũ thì được nâng cấp, DB chưa có thì được tạo (không nạp dữ liệu giả)
init_database(seed_sample_data=False)

# ---------------------------------------------------------------------------
# Đăng nhập (mật khẩu băm PBKDF2 trong policies.yaml; đúng / sai đều ghi sổ audit)
# ---------------------------------------------------------------------------
if "nguoi_dung" not in st.session_state:
    _, giua, _ = st.columns([1, 1.2, 1])
    with giua:
        st.space("large")
        with st.container(border=True):
            st.title("Quản trị dữ liệu lâm sàng", icon=":material/health_and_safety:")
            st.caption("Dữ liệu ICU của nhiều bệnh viện: danh mục, nguồn gốc, cổng kiểm định chất lượng, "
                       "dữ liệu sẵn sàng cho AI và nhật ký kiểm toán.")
            with st.form("dang_nhap", border=False):
                ten_dang_nhap = st.text_input("Tài khoản", placeholder="ví dụ: engineer_alice")
                mat_khau = st.text_input("Mật khẩu", type="password")
                bam = st.form_submit_button("Đăng nhập", type="primary", width="stretch")
            if bam:
                if authenticate(ten_dang_nhap, mat_khau):
                    st.session_state["nguoi_dung"] = ten_dang_nhap.strip().lower()
                    st.rerun()
                st.error("Sai tài khoản hoặc mật khẩu. Lần thử đã được ghi vào sổ audit.")
            st.caption("Bạn thấy trang và cột dữ liệu nào tùy theo vai trò của tài khoản.")
    st.stop()

# ---------------------------------------------------------------------------
# Menu theo vai trò
# ---------------------------------------------------------------------------
import chung  # noqa: E402

nguoi_dung = st.session_state["nguoi_dung"]
vai_tro = get_role_info(nguoi_dung, load_policies())
duoc_xem = chung.trang_duoc_xem()


def trang(tep: str, **kw) -> st.Page:
    ten, icon = chung.TRANG[tep]
    return st.Page(f"app_pages/{tep}", title=ten, icon=icon, **kw)


cac_trang = {"": [trang("tong_quan.py", default=True)] + [trang(t) for t in ("demo.py",) if t in duoc_xem],
             "Dữ liệu": [trang(t) for t in ("du_lieu_ai.py", "danh_muc.py", "quyen_cua_toi.py") if t in duoc_xem],
             "Quản trị": [trang(t) for t in ("su_co.py", "nguon_goc.py", "lich_su.py", "audit.py") if t in duoc_xem]}
trang_hien_tai = st.navigation({k: v for k, v in cac_trang.items() if v})

with st.sidebar:
    chung.theo_doi_pipeline()                    # tự làm mới: đang chạy / lần chạy cuối; xong thì tải lại trang
    with st.container(border=True):
        st.markdown(f":material/account_circle: **{nguoi_dung}**")
        st.caption(vai_tro.get("display_name", vai_tro["role"]))
        if st.button("Đăng xuất", icon=":material/logout:", width="stretch"):
            del st.session_state["nguoi_dung"]
            st.rerun()

if "_thong_bao_pipeline" in st.session_state:
    st.toast(st.session_state.pop("_thong_bao_pipeline"), icon=":material/check_circle:")

trang_hien_tai.run()

"""Quyền của tôi: quyền của tài khoản đang đăng nhập, đọc thử một bảng qua lớp phân quyền (có ghi audit)."""

import pandas as pd
import streamlit as st

import chung
from governance_client.catalog import get_dataset, list_datasets
from governance_client.loi import AccessDenied
from governance_client.quyen import load_policies
from governance_client.kho import read_table

vt = chung.vai_tro()
chung.dau_trang("Quyền của tôi", ":material/lock_person:", f"Tài khoản **{chung.nguoi_dung()}**, vai trò **{chung.ten_vai_tro()}**. {vt.get('description', '')}")

tang = vt.get("allowed_tiers", [])
cac_quyen = [(f"Đọc {chung.TEN_TANG[t]}", t in tang and vt.get("can_read"), "Được phép", "Không được phép")
             for t in ("raw", "standardized", "ai_ready")]
cac_quyen += [("Cột nhạy cảm", vt.get("can_view_sensitive"), "Được xem", "Bị ẩn"),
              ("Ghi và duyệt", vt.get("can_write"), "Được phép", "Chỉ đọc"),
              ("Sổ audit", vt.get("can_view_audit"), "Được xem", "Không được xem")]
for o, (nhan, duoc, co, khong) in zip(st.columns(6), cac_quyen, strict=True):
    with o.container(border=True, height="stretch"):
        st.markdown(f"**{nhan}**")
        st.markdown(f":green-badge[{co}]" if duoc else f":gray-badge[{khong}]")

tab_doc, tab_ma_tran = st.tabs(["Đọc thử dữ liệu", "Quyền của mọi vai trò"])

with tab_doc:
    st.markdown("Đọc một bảng bằng quyền của tài khoản này. Mỗi lần đọc được ghi vào sổ audit.")
    ds = list_datasets(as_df=True)
    co_file = ds[ds["file_path"].fillna("") != ""] if not ds.empty else ds
    if co_file.empty:
        st.caption("Chưa có bảng nào có file dữ liệu. Chạy `python run_demo.py --reset` trước.")
    else:
        co_file = co_file.assign(_t=co_file["tier"].map({"ai_ready": 0, "standardized": 1, "raw": 2})).sort_values(["_t", "name"])
        c1, c2 = st.columns([4, 1], vertical_alignment="bottom")
        with c1:
            bang = st.selectbox("Bảng", list(co_file["name"]),
                                format_func=lambda n: f"{n} ({chung.TEN_TANG.get(co_file.set_index('name').at[n, 'tier'])})")
        with c2:
            doc = st.button("Đọc dữ liệu", type="primary", icon=":material/play_arrow:", width="stretch")
        if doc:
            try:
                df = read_table(chung.nguoi_dung(), bang)
                nhay_cam = [c for c in (get_dataset(bang) or {}).get("sensitive_columns", "").split(",") if c]
                bi_an = [c for c in nhay_cam if c not in df.columns]
                st.success(f"{chung.nguoi_dung()} đọc {bang}: {len(df):,} dòng. Lần đọc đã được ghi vào sổ audit.",
                           title="ĐƯỢC PHÉP", icon=":material/check_circle:")
                if bi_an:
                    st.warning(f"Vai trò không được xem cột nhạy cảm, đã ẩn: {', '.join(bi_an)}", icon=":material/visibility_off:")
                st.dataframe(df.head(50), hide_index=True, alt=f"50 dòng đầu của {bang}")
            except AccessDenied as loi:
                st.error(f"{loi.reason}. Lần thử đã được ghi vào sổ audit.", title="TỪ CHỐI TRUY CẬP", icon=":material/block:")
            except FileNotFoundError as loi:
                st.warning(f"Không tìm thấy file dữ liệu: {loi}")

with tab_ma_tran:
    st.markdown("So sánh quyền giữa các vai trò trong hệ thống.")
    dong = []
    for ma, tt in load_policies().get("roles", {}).items():
        d = {"Vai trò": tt.get("display_name", ma)}
        for t in ("raw", "standardized", "ai_ready"):
            quyen = [q for q, co in (("đọc", tt.get("can_read")), ("ghi", tt.get("can_write"))) if co]
            d[chung.TEN_TANG[t]] = " + ".join(quyen) if t in tt.get("allowed_tiers", []) and quyen else "không"
        d["Cột nhạy cảm"] = "thấy" if tt.get("can_view_sensitive") else "ẩn"
        d["Sổ audit"] = "xem" if tt.get("can_view_audit") else "không"
        dong.append(d)
    st.dataframe(pd.DataFrame(dong), hide_index=True, alt="Ma trận phân quyền")
    st.caption("Nguồn: catalog_access/policies.yaml. Tài khoản không có trong danh sách nhận vai trò Khách.")

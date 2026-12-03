"""Nhật ký audit: ai đã làm gì, lúc nào, trên bảng nào, kết quả ra sao? Sổ có bị sửa không?"""

import streamlit as st

import chung
from catalog_access.access import can_view_audit
from catalog_access.audit import get_audit_logs, verify_audit_chain

st.title("Nhật ký audit", icon=":material/receipt_long:")
st.caption("Mọi hành động (đăng nhập, đọc dữ liệu, cổng kiểm định, duyệt thay đổi) được ghi kèm chuỗi băm "
           "HMAC-SHA256: mỗi dòng băm cả dòng trước, nên sửa, xóa hay chèn dòng đều làm đứt chuỗi.")

chung.huong_dan("Xem dòng trên cùng: sổ có **toàn vẹn** không", "Lọc theo **kết quả**, **người dùng** hoặc **lần chạy**",
                "Dòng tô đỏ là bị từ chối / bị chặn")

toan_ven = verify_audit_chain()
if toan_ven["ok"]:
    st.success(f"{toan_ven['ly_do']}: {toan_ven['so_dong']:,} dòng, không dòng nào bị sửa, xóa hay chèn.",
               title="Sổ audit toàn vẹn", icon=":material/verified_user:")
else:
    st.error(toan_ven["ly_do"], title="Sổ audit bị can thiệp", icon=":material/gpp_bad:")

if not can_view_audit(chung.nguoi_dung()):
    st.warning(f"Vai trò {chung.ten_vai_tro()} không được xem nội dung sổ audit (policies.yaml: can_view_audit).",
               icon=":material/lock:")
    st.stop()

f1, f2, f3 = st.columns([1.4, 1.4, 1.2], vertical_alignment="bottom")
with f1:
    ket_qua = st.pills("Kết quả", ["ALLOWED", "DENIED", "BLOCKED", "SUCCESS", "FAILED"], selection_mode="multi",
                       key="au_kq")
with f2:
    ai = st.text_input("Người dùng", placeholder="ví dụ: researcher_bob", key="au_ai")
with f3:
    run = st.selectbox("Lần chạy", ["Tất cả"] + [r["run_id"] for r in chung.lan_chay()], key="au_run")

df = get_audit_logs(limit=2000, actor=ai.strip() or None, run_id=None if run == "Tất cả" else run, as_df=True)
if ket_qua and not df.empty:
    df = df[df["ket_qua"].isin(ket_qua)]
if df.empty:
    st.caption("Không có dòng nào theo bộ lọc.")
    st.stop()
st.caption(f"{len(df):,} dòng mới nhất theo bộ lọc · tô đỏ: bị từ chối / bị chặn")
st.dataframe(df.style.apply(lambda r: ["background-color: rgba(239, 68, 68, 0.12)"
                                       if r["ket_qua"] in ("DENIED", "BLOCKED", "FAILED") else ""] * len(r), axis=1),
             hide_index=True, height=520, alt="Sổ audit",
             column_order=["thoi_gian", "ai", "lam_gi", "bang_nao", "ket_qua", "run_id"],
             column_config={"thoi_gian": "Thời gian", "ai": "Ai", "lam_gi": "Làm gì", "bang_nao": "Bảng",
                            "ket_qua": "Kết quả", "run_id": "Lần chạy"})

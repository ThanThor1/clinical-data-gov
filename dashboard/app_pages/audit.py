"""Nhật ký audit: hành động của người dùng và pipeline, kết quả, tính toàn vẹn của sổ."""

import streamlit as st

import chung
from governance_client.quyen import can_view_audit, get_audit_logs, verify_audit_chain

chung.dau_trang("Nhật ký audit", ":material/receipt_long:", "Các lần đăng nhập, đọc dữ liệu qua hệ thống, kiểm định và duyệt thay đổi.",
                "Mỗi dòng được băm HMAC-SHA256 cùng với dòng trước. Sửa, chèn hoặc xóa dòng ở giữa làm đứt chuỗi; "
                "xóa dòng cuối thì bộ đếm phát hiện.\n\n"
                "**Giới hạn:** chưa phát hiện được khi người có quyền ghi vào cơ sở dữ liệu xóa các dòng cuối và sửa cả "
                "bộ đếm.")

toan_ven = verify_audit_chain()
if toan_ven["ok"]:
    st.success(f"Đã kiểm tra {toan_ven['so_dong']:,} dòng, không phát hiện dòng nào bị sửa, xóa hay chèn.",
               title="Sổ audit toàn vẹn", icon=":material/verified_user:")
else:
    st.error(toan_ven["ly_do"], title="Sổ audit bị can thiệp", icon=":material/gpp_bad:")

if not can_view_audit(chung.nguoi_dung()):
    st.warning(f"Vai trò {chung.ten_vai_tro()} không được xem nội dung sổ audit (policies.yaml: can_view_audit).",
               icon=":material/lock:")
    st.stop()

f1, f2, f3 = st.columns([2.6, 1.2, 1.6], vertical_alignment="bottom")
with f1:
    ket_qua = st.pills("Kết quả", ["ALLOWED", "DENIED", "BLOCKED", "SUCCESS", "FAILED"], selection_mode="multi",
                       format_func=chung.KET_QUA_AUDIT.get, key="au_kq")
with f2:
    ai = st.text_input("Người dùng", placeholder="Tên tài khoản", key="au_ai")
with f3:
    cac_lan = {r["run_id"]: f"{chung.gio(r['started_at'])} · {r['note']}" for r in chung.lan_chay()}
    run = st.selectbox("Lần chạy", ["Tất cả", *cac_lan], format_func=lambda r: cac_lan.get(r, r), key="au_run")

df = get_audit_logs(limit=2000, actor=ai.strip() or None, run_id=None if run == "Tất cả" else run, as_df=True)
if ket_qua and not df.empty:
    df = df[df["ket_qua"].isin(ket_qua)]
if df.empty:
    st.markdown("Không có dòng nào theo bộ lọc.")
    st.stop()
st.caption(f"{len(df):,} dòng, mới nhất xếp trước. Dòng tô đỏ: bị từ chối, bị chặn hoặc lỗi.")
df = chung.doi_gio(df, "thoi_gian").assign(hanh_dong=df["lam_gi"].map(chung.ten_hanh_dong),
                                           ket_qua=df["ket_qua"].map(lambda k: chung.KET_QUA_AUDIT.get(k, k)))
st.dataframe(chung.to_mau_dong(df, "ket_qua", dict.fromkeys(("Từ chối", "Bị chặn", "Lỗi"), "Chặn")),
             hide_index=True, height=520, alt="Sổ audit",
             column_order=["thoi_gian", "ai", "hanh_dong", "bang_nao", "ket_qua", "run_id"],
             column_config={"thoi_gian": st.column_config.DatetimeColumn("Thời gian", format="DD/MM/YYYY HH:mm:ss"),
                            "ai": "Người dùng", "hanh_dong": st.column_config.TextColumn("Hành động", width="medium"), "bang_nao": "Bảng",
                            "ket_qua": "Kết quả", "run_id": "Mã lần chạy"})

"""Tổng quan: hệ thống có ổn không, dữ liệu cho AI dùng được chưa, việc gì cần xử lý ngay?"""

import altair as alt
import pandas as pd
import streamlit as st

import chung
from catalog_access.audit import verify_audit_chain
from catalog_access.catalog import list_datasets
from governance.readiness import get_readiness_reports

cac_lan = chung.lan_chay()
vp = chung.vi_pham()
toan_ven = verify_audit_chain()
datasets = list_datasets(as_df=True)
lan_chuan_hoa, cac_lo = chung.lan_chay_co_lo(cac_lan)
bao_cao_ai = {}
for r in get_readiness_reports(limit=50):
    bao_cao_ai.setdefault(r["table_name"], r["report"])

st.title("Tổng quan", icon=":material/dashboard:")
if not cac_lan:
    st.info("Chạy `python run_demo.py --reset` để nạp dữ liệu và chạy pipeline lần đầu.",
            title="Chưa có lần chạy pipeline nào", icon=":material/info:")
    st.stop()
lan_cuoi = cac_lan[0]
st.caption(f"Theo lần chạy pipeline gần nhất · {lan_cuoi['started_at']} · "
           f"{chung.TRANG_THAI_LAN_CHAY.get(lan_cuoi['status'], lan_cuoi['status'])}")

# ---------------------------------------------------------------------------
# Kết luận một câu
# ---------------------------------------------------------------------------
dang_mo = vp[vp["status"] == "OPEN"]
chan_mo = dang_mo[dang_mo["severity"].isin(["BREAKING", "CRITICAL"])]
ai_bi_chan = [b for b, bc in bao_cao_ai.items() if not bc["dat"]]
lo_bi_chan = [b for b in cac_lo if b["status"] == "BLOCKED"]
if ai_bi_chan:
    st.error(f"Bảng {', '.join(ai_bi_chan)} không qua kiểm định AI-ready (gate3) ở lần tạo gần nhất. Người dùng vẫn "
             "đọc phiên bản đạt trước đó; cần xử lý sự cố trước khi cập nhật.",
             title="Dữ liệu AI-ready mới nhất bị chặn", icon=":material/gpp_bad:")
elif not chan_mo.empty:
    st.warning(f"{len(chan_mo)} sự cố đang chặn dữ liệu: các lô / bảng lỗi không được đưa lên tầng trên. "
               "Dữ liệu AI-ready hiện tại vẫn an toàn để dùng.",
               title="Đã chặn dữ liệu hỏng, cần xử lý", icon=":material/shield:")
else:
    st.success("Mọi lô dữ liệu và bảng AI-ready đều qua kiểm định. Không có sự cố nào đang mở.",
               title="Hệ thống ổn định", icon=":material/verified_user:")

# ---------------------------------------------------------------------------
# Lối tắt theo nhiệm vụ (chỉ hiện việc tài khoản làm được; rê chuột để xem mô tả)
# ---------------------------------------------------------------------------
NHIEM_VU = [
    ("demo.py", "Demo: gây lỗi và xem hệ thống chặn", "Làm hỏng dữ liệu một viện, chạy pipeline, khôi phục."),
    ("du_lieu_ai.py", "Kiểm tra dữ liệu cho AI", "Bảng AI-ready có dùng được không, cần lưu ý gì, tải datasheet."),
    ("su_co.py", "Xử lý sự cố", "Dữ liệu nào bị chặn, ở viện / lô nào, cần làm gì; duyệt đổi tên cột."),
    ("danh_muc.py", "Tìm một bảng", "Bảng nào ở đâu, của ai, theo hợp đồng nào, cột nào nhạy cảm."),
    ("nguon_goc.py", "Truy nguồn gốc một biến", "Biến AI-ready lấy từ cột nào của viện nào, qua biến đổi gì."),
    ("lich_su.py", "Kiểm tra dữ liệu có bị sửa", "Bảng tạo từ lô nào; so checksum với mọi file nguồn."),
    ("quyen_cua_toi.py", "Quyền của tôi", "Tôi đọc được tầng nào, cột nào bị ẩn; đọc thử một bảng."),
    ("audit.py", "Ai đã làm gì", "Nhật ký mọi thao tác, có chuỗi băm chống sửa."),
]
with st.container(horizontal=True, gap="small"):
    for tep, ten, mo_ta in [v for v in NHIEM_VU if v[0] in chung.trang_duoc_xem()]:
        with st.container(border=True, width="content", vertical_alignment="center"):
            chung.lien_ket(tep, ten, help=mo_ta)

# ---------------------------------------------------------------------------
# Chỉ số chính
# ---------------------------------------------------------------------------
st.subheader("Tình trạng hiện tại", icon=":material/monitor_heart:")
dat_ai = sum(bc["dat"] for bc in bao_cao_ai.values())
c1, c2, c3, c4 = st.columns(4)
c1.metric("Lô dữ liệu qua cổng", f"{len(cac_lo) - len(lo_bi_chan):,} / {len(cac_lo):,}" if cac_lo else "–",
          border=True, height="stretch",
          help="Lần chuẩn hóa gần nhất: mỗi bệnh viện gửi dữ liệu theo đợt (lô). Lô vi phạm hợp đồng bị chặn ở "
               "gate1 / gate2, không lên tầng standardized.")
c2.metric("Bảng AI-ready đạt kiểm định", f"{dat_ai} / {len(bao_cao_ai)}" if bao_cao_ai else "–",
          border=True, height="stretch",
          help="gate3 kiểm tra cả bộ dữ liệu: nhãn, phân phối giữa các viện, trùng người, nguy cơ định danh lại.")
c3.metric("Sự cố đang chặn dữ liệu", f"{len(chan_mo):,}", border=True, height="stretch",
          help="Vi phạm mức Chặn chưa được xử lý (mọi lần chạy).")
c4.metric("Sổ audit", "Toàn vẹn" if toan_ven["ok"] else "Bị can thiệp", border=True, height="stretch",
          help=f"{toan_ven['so_dong']:,} dòng, chuỗi băm HMAC-SHA256: sửa / xóa / chèn dòng đều bị phát hiện.")

# ---------------------------------------------------------------------------
# Việc cần xử lý  |  Dữ liệu AI-ready
# ---------------------------------------------------------------------------
trai, phai = st.columns([3, 2], gap="large")
with trai:
    st.subheader("Việc cần xử lý", icon=":material/task_alt:")
    if chan_mo.empty:
        st.caption("Không có sự cố nào đang chặn dữ liệu.")
    else:
        for loai, nhom in chan_mo.groupby("error_type", sort=False):
            with st.container(border=True):
                st.markdown(f"{chung.huy_hieu_muc_do('BREAKING')} **{chung.ten_loi(loai)}** · {len(nhom)} sự cố")
                noi = sorted({(b or t) for t, b in zip(nhom["affected_table"], nhom["batch"], strict=True)})
                st.caption("Ở: " + ", ".join(noi[:3]) + (f" và {len(noi) - 3} nơi khác" if len(noi) > 3 else ""))
                st.markdown(f":material/build: {chung.cach_xu_ly(loai)}")
    so_canh_bao = int((dang_mo["severity"] == "WARNING").sum())
    if so_canh_bao:
        st.caption(f"Ngoài ra có {so_canh_bao:,} cảnh báo: dữ liệu vẫn được cho qua, chỉ ghi lại để người dùng biết.")
    chung.lien_ket("su_co.py", "Xem tất cả sự cố và cách xử lý")

with phai:
    st.subheader("Dữ liệu AI-ready", icon=":material/verified:")
    if not bao_cao_ai:
        st.caption("Chưa có báo cáo kiểm định AI-ready (gate3).")
    for bang, bc in sorted(bao_cao_ai.items()):
        with st.container(border=True):
            trang_thai = ":green-badge[:material/check: Đạt]" if bc["dat"] else ":red-badge[:material/block: Bị chặn]"
            st.markdown(f"**{bang}** {trang_thai}")
            duong = sum(r["so_duong"] for r in bc["theo_nguon"])
            st.caption(f"{bc['so_dong']:,} dòng · nhãn dương {duong / bc['so_dong'] * 100:.1f}% · "
                       f"{bc['so_canh_bao']} điều cần lưu ý · kiểm định lúc {bc['thoi_gian']}"
                       if bc["so_dong"] else "Không có dòng nào")
    if bao_cao_ai:
        chung.lien_ket("du_lieu_ai.py", "Xem chi tiết và datasheet")

# ---------------------------------------------------------------------------
# Biểu đồ: sự cố theo lần chạy  |  sự cố đang mở theo loại
# ---------------------------------------------------------------------------
MAU_MUC = alt.Scale(domain=["Chặn", "Cảnh báo"], range=["#DC2626", "#F59E0B"])
trai, phai = st.columns([3, 2], gap="large")
with trai:
    st.subheader("Lỗi chặn ở mỗi lần chạy", icon=":material/bar_chart:")
    theo_lan = chung.doc_sql(
        "SELECT r.run_id, r.started_at, r.note, r.status, COUNT(v.id) AS so FROM pipeline_runs r "
        "LEFT JOIN violations v ON v.run_id = r.run_id AND v.severity IN ('BREAKING', 'CRITICAL') "
        "WHERE r.status != 'RUNNING' GROUP BY r.run_id ORDER BY r.started_at DESC LIMIT 12")
    if theo_lan.empty:
        st.caption("Chưa có dữ liệu.")
    else:
        theo_lan["luc"] = theo_lan["started_at"].str[5:16]
        theo_lan["ket_qua"] = theo_lan["status"].map(lambda s: chung.TRANG_THAI_LAN_CHAY.get(s, s))
        st.altair_chart(
            alt.Chart(theo_lan).mark_bar(color="#DC2626", cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
                x=alt.X("luc:N", title=None, sort=sorted(theo_lan["luc"]), axis=alt.Axis(labelAngle=-40)),
                y=alt.Y("so:Q", title="Số lỗi chặn", axis=alt.Axis(tickMinStep=1)),
                tooltip=[alt.Tooltip("started_at:N", title="Lần chạy"), alt.Tooltip("note:N", title="Mô tả"),
                         alt.Tooltip("ket_qua:N", title="Kết quả"), alt.Tooltip("so:Q", title="Số lỗi chặn")],
            ).properties(height=260),
            alt="Số lỗi chặn ở 12 lần chạy gần nhất")
        st.caption("Rê chuột lên cột để xem lần chạy đó làm gì. Cột cao bất thường = có dữ liệu hỏng vừa bị chặn. "
                   "Cảnh báo (cho qua, chỉ ghi lại) không tính ở đây.")
with phai:
    st.subheader("Đang mở, theo loại", icon=":material/donut_small:")
    if dang_mo.empty:
        st.caption(":green[:material/check_circle:] Không có sự cố nào đang mở.")
    else:
        theo_loai = (dang_mo[dang_mo["severity"].isin(["BREAKING", "WARNING"])]
                     .assign(loai=lambda d: d["error_type"].map(chung.ten_loi),
                             muc=lambda d: d["severity"].map(lambda m: chung.MUC_DO[m][0]))
                     .groupby(["loai", "muc"]).size().reset_index(name="so"))
        st.altair_chart(
            alt.Chart(theo_loai).mark_bar(cornerRadiusEnd=3).encode(
                y=alt.Y("loai:N", title=None, sort="-x", axis=alt.Axis(labelLimit=220)),
                x=alt.X("sum(so):Q", title="Số vi phạm"),
                color=alt.Color("muc:N", title=None, scale=MAU_MUC, legend=None),
                tooltip=[alt.Tooltip("loai:N", title="Sự cố"), alt.Tooltip("muc:N", title="Mức"),
                         alt.Tooltip("sum(so):Q", title="Số vi phạm")],
            ).properties(height=260),
            alt="Sự cố đang mở theo loại")

# ---------------------------------------------------------------------------
# Dữ liệu đi qua hệ thống
# ---------------------------------------------------------------------------
st.subheader("Dữ liệu đi qua hệ thống", icon=":material/conversion_path:")
st.caption("Mỗi tầng chỉ nhận dữ liệu đã qua cổng kiểm định của tầng trước.")
so_tang = datasets["tier"].value_counts() if not datasets.empty else pd.Series(dtype=int)
he_thong = datasets.loc[datasets["source_system"].fillna("") != "", "source_system"].nunique() if not datasets.empty else 0
so_vien = datasets.loc[datasets["tier"] == "raw", "hospital"].nunique() if not datasets.empty else 0
dong_std = datasets.loc[datasets["name"] == "standardized_patients", "row_count"]
dong_ai = datasets.loc[datasets["tier"] == "ai_ready", "row_count"].fillna(0)

with st.container(horizontal=True, vertical_alignment="center", gap="small"):
    st.metric("Nguồn gửi", f"{so_vien} viện", border=True, help=f"{he_thong} hệ thống nguồn khác định dạng")
    st.markdown(":material/arrow_forward:  \n:small[chia đợt]", width="content", text_alignment="center")
    st.metric("Raw", f"{int(so_tang.get('raw', 0)):,} bảng", border=True, help="CSV gốc, giữ nguyên như viện gửi")
    st.markdown(":material/arrow_forward:  \n:small[gate1 + gate2]", width="content", text_alignment="center")
    st.metric("Standardized", f"{int(dong_std.iloc[0]):,} lượt ICU" if len(dong_std) and pd.notna(dong_std.iloc[0])
              else "–", border=True, help="Đã chuẩn hóa tên cột, kiểu, đơn vị; lưu Delta Lake")
    st.markdown(":material/arrow_forward:  \n:small[gate3]", width="content", text_alignment="center")
    st.metric("AI-ready", f"{int(dong_ai.max()):,} dòng" if len(dong_ai) else "–", border=True,
              help="Đã giả danh mã bệnh nhân, qua kiểm định mức bộ dữ liệu")

# ---------------------------------------------------------------------------
# Lần chạy gần đây
# ---------------------------------------------------------------------------
st.subheader("Lần chạy gần đây", icon=":material/schedule:")
runs = pd.DataFrame(cac_lan[:8])
runs["status"] = runs["status"].map(lambda s: chung.TRANG_THAI_LAN_CHAY.get(s, s))
st.dataframe(runs[["started_at", "status", "note", "run_id"]], hide_index=True, alt="Các lần chạy pipeline gần đây",
             column_config={"started_at": "Bắt đầu", "status": "Kết quả", "note": st.column_config.TextColumn(
                 "Mô tả", width="large"), "run_id": "Mã lần chạy"})

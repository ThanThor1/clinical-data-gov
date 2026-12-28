"""Tổng quan: tình trạng hệ thống, luồng dữ liệu qua ba tầng, việc cần xử lý, các lần chạy gần đây."""

import altair as alt
import pandas as pd
import streamlit as st

import chung
from governance_client.catalog import list_datasets
from governance_client.cong import get_readiness_reports
from governance_client.provenance import blocking_counts_by_run
from governance_client.quyen import verify_audit_chain

cac_lan = chung.lan_chay()
vp = chung.vi_pham()
toan_ven = verify_audit_chain()
datasets = list_datasets(as_df=True)
lan_chuan_hoa, cac_lo = chung.lan_chay_co_lo(cac_lan)
bao_cao_ai = {}
for r in get_readiness_reports(limit=50):
    bao_cao_ai.setdefault(r["table_name"], r["report"])

chung.dau_trang(
    "Tổng quan", ":material/dashboard:",
    f"Số liệu theo lần chạy pipeline lúc **{chung.gio(cac_lan[0]['started_at'])}**." if cac_lan
    else "Chưa có lần chạy pipeline nào. Đang hiển thị dữ liệu hiện có trong kho.",
    "**Lô dữ liệu:** một tệp bệnh viện gửi trong một đợt.\n\n"
    "**gate1:** kiểm tra cấu trúc của lô (tên cột, kiểu dữ liệu) theo hợp đồng.\n\n"
    "**gate2:** kiểm tra giá trị của lô (thiếu, sai định dạng, ngoài khoảng hợp lý).\n\n"
    "**gate3:** kiểm tra cả bộ dữ liệu trước khi lên tầng AI-ready.\n\n"
    "**Chặn:** dữ liệu bị giữ lại. **Cảnh báo:** dữ liệu vẫn đi tiếp, vấn đề được ghi lại.")

# ---------------------------------------------------------------------------
# Kết luận một câu
# ---------------------------------------------------------------------------
dang_mo = vp[vp["status"] == "OPEN"]
chan_mo = dang_mo[dang_mo["severity"].isin(["BREAKING", "CRITICAL"])]
canh_bao_mo = dang_mo[dang_mo["severity"] == "WARNING"]
ai_bi_chan = [b for b, bc in bao_cao_ai.items() if not bc["dat"]]
lo_bi_chan = [b for b in cac_lo if b["status"] == "BLOCKED"]
if ai_bi_chan:
    st.error(f"{', '.join(ai_bi_chan)} không qua kiểm định gate3. Người dùng vẫn đọc phiên bản đạt trước đó.",
             title="Dữ liệu AI-ready mới nhất bị chặn", icon=":material/gpp_bad:")
elif not chan_mo.empty:
    st.warning(f"{len(chan_mo)} sự cố đang chặn dữ liệu. Dữ liệu AI-ready hiện tại vẫn an toàn để dùng.",
               title="Đã chặn dữ liệu hỏng, cần xử lý", icon=":material/shield:")
elif not cac_lan:
    huong_dan = ("Chưa có dữ liệu trong kho. Chạy `python reset_raw.py` (hoặc `python run_demo.py --reset`) rồi chạy pipeline."
                 if datasets.empty
                 else "Dữ liệu tầng Raw đã sẵn sàng. Vào **Demo trực tiếp** để bấm **Chạy pipeline** lần đầu.")
    st.info(huong_dan, title="Chưa có lần chạy pipeline nào", icon=":material/info:")
else:
    st.success("Mọi lô dữ liệu và bảng AI-ready đều qua kiểm định."
               + (f" Có {len(canh_bao_mo)} cảnh báo cần xem lại, không chặn dữ liệu." if len(canh_bao_mo) else ""),
               title="Hệ thống ổn định", icon=":material/verified_user:")

# ---------------------------------------------------------------------------
# Chỉ số chính
# ---------------------------------------------------------------------------
dat_ai = sum(bc["dat"] for bc in bao_cao_ai.values())
c1, c2, c3, c4 = st.columns(4)
chung.the_so(c1, "Lô dữ liệu qua cổng", f"{len(cac_lo) - len(lo_bi_chan):,} / {len(cac_lo):,}" if cac_lo else "–",
             "Chưa có lô nào" if not cac_lo else f"{len(lo_bi_chan)} lô bị chặn" if lo_bi_chan else "Không lô nào bị chặn")
chung.the_so(c2, "Bảng AI-ready đạt", f"{dat_ai} / {len(bao_cao_ai)}" if bao_cao_ai else "–",
             "Chưa kiểm định" if not bao_cao_ai else f"{len(ai_bi_chan)} bảng bị chặn" if ai_bi_chan else "Qua kiểm định gate3")
chung.the_so(c3, "Sự cố đang chặn", f"{len(chan_mo):,}", f"{len(canh_bao_mo)} cảnh báo đang mở")
chung.the_so(c4, "Sổ audit", "Toàn vẹn" if toan_ven["ok"] else "Bị sửa", f"Đã kiểm tra {toan_ven['so_dong']:,} dòng")

# ---------------------------------------------------------------------------
# Luồng dữ liệu: mỗi tầng một thẻ, cùng đơn vị (số bảng, tổng số dòng) để so được với nhau
# ---------------------------------------------------------------------------
chung.phan("Luồng dữ liệu", "Theo dõi dữ liệu đi từ bệnh viện tới bảng dùng cho AI, và cổng kiểm định ở mỗi chặng.")


def _tang(tang: str) -> tuple[str, str]:
    d = datasets[datasets["tier"] == tang] if not datasets.empty else datasets
    if d.empty:
        return "–", "Chưa có dữ liệu"
    return f"{len(d):,} bảng", f"{int(d['row_count'].fillna(0).sum()):,} dòng"


he_thong = datasets.loc[datasets["source_system"].fillna("") != "", "source_system"].nunique() if not datasets.empty else 0
so_vien = datasets.loc[datasets["tier"] == "raw", "hospital"].nunique() if not datasets.empty else 0
o = st.columns([4, 1.1, 4, 1.1, 4, 1.1, 4], vertical_alignment="center", gap="xsmall")
chung.the_so(o[0], "Nguồn gửi", f"{so_vien} đơn vị", f"{he_thong} hệ thống nguồn")
for cot, ten, tang in ((o[2], "Raw", "raw"), (o[4], "Standardized", "standardized"), (o[6], "AI-ready", "ai_ready")):
    chung.the_so(cot, ten, *_tang(tang))
for cot, buoc in ((o[1], "nạp"), (o[3], "gate1, gate2"), (o[5], "gate3")):
    cot.markdown(f":material/arrow_forward:  \n:small[{buoc}]", text_alignment="center")

# ---------------------------------------------------------------------------
# Việc cần xử lý | Bảng AI-ready
# ---------------------------------------------------------------------------
trai, phai = st.columns([3, 2], gap="medium")
with trai, st.container(border=True, height="stretch"):
    chung.phan("Việc cần xử lý", "Biết vấn đề nào cần xem trước.")
    if dang_mo.empty:
        st.markdown(":green[:material/check_circle:] Không có việc nào.")
    for loai, nhom in chan_mo.groupby("error_type", sort=False):
        noi = sorted({(b or t) for t, b in zip(nhom["affected_table"], nhom["batch"], strict=True)})
        st.markdown(f"{chung.huy_hieu_muc_do('BREAKING')} **{chung.ten_loi(loai)}** ({len(nhom)})  \n"
                    f"Nơi xảy ra: {', '.join(noi[:3])}" + (f" và {len(noi) - 3} nơi khác" if len(noi) > 3 else "")
                    + f"  \nCách xử lý: {chung.cach_xu_ly(loai)}")
    if not canh_bao_mo.empty:
        st.dataframe(canh_bao_mo.groupby("error_type").size().sort_values(ascending=False).rename("so").reset_index()
                     .assign(loai=lambda d: d["error_type"].map(chung.ten_loi)),
                     hide_index=True, alt="Cảnh báo đang mở theo loại", column_order=["loai", "so"],
                     column_config={"loai": st.column_config.TextColumn("Cảnh báo đang mở", width="large"),
                                    "so": st.column_config.NumberColumn("Số lượng", width="small")})
    chung.lien_ket("su_co.py", "Mở trang Sự cố")

with phai, st.container(border=True, height="stretch"):
    chung.phan("Bảng AI-ready", "Biết bảng nào đã sẵn sàng để dùng.")
    if not bao_cao_ai:
        st.markdown("Chưa có báo cáo kiểm định.")
    for bang, bc in sorted(bao_cao_ai.items()):
        trang_thai = ":green-badge[Đạt]" if bc["dat"] else ":red-badge[Bị chặn]"
        st.markdown(f"**{bang}** {trang_thai}  \n{bc['so_dong']:,} dòng"
                    + (f", {chung.so_luu_y(bc)} lưu ý khi dùng" if chung.so_luu_y(bc) else ""))
    if bao_cao_ai:
        chung.lien_ket("du_lieu_ai.py", "Mở báo cáo kiểm định")

# ---------------------------------------------------------------------------
# Lần chạy gần đây | Lỗi chặn theo lần chạy
# ---------------------------------------------------------------------------
if cac_lan:
    trai, phai = st.columns([3, 2], gap="medium")
    with trai, st.container(border=True, height="stretch"):
        chung.phan("Lần chạy gần đây", "Xem pipeline đã chạy những gì và kết quả ra sao.")
        runs = chung.doi_gio(pd.DataFrame(cac_lan[:8]), "started_at")
        runs["status"] = runs["status"].map(lambda s: chung.TRANG_THAI_LAN_CHAY.get(s, s))
        st.dataframe(runs[["started_at", "status", "note"]],
                     hide_index=True, alt="Các lần chạy pipeline gần đây",
                     column_config={"started_at": chung.cot_gio("Bắt đầu"), "status": "Kết quả",
                                    "note": st.column_config.TextColumn("Mô tả", width="large")})
    with phai, st.container(border=True, height="stretch"):
        chung.phan("Lỗi chặn theo lần chạy", "Nhận ra lần chạy có dữ liệu hỏng.")
        theo_lan = pd.DataFrame(blocking_counts_by_run(12), columns=["run_id", "started_at", "note", "status", "so"])
        theo_lan["luc"] = pd.to_datetime(theo_lan["started_at"]).dt.strftime("%d/%m %H:%M:%S")
        theo_lan["ket_qua"] = theo_lan["status"].map(lambda s: chung.TRANG_THAI_LAN_CHAY.get(s, s))
        st.altair_chart(
            alt.Chart(theo_lan).mark_bar(color="#DC2626", cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
                x=alt.X("luc:N", title=None, sort=list(theo_lan["luc"][::-1]), axis=alt.Axis(labelAngle=-45)),
                y=alt.Y("so:Q", title="Số lỗi", axis=alt.Axis(tickMinStep=1, format="d")),
                tooltip=[alt.Tooltip("luc:N", title="Lần chạy"), alt.Tooltip("note:N", title="Mô tả"),
                         alt.Tooltip("ket_qua:N", title="Kết quả"), alt.Tooltip("so:Q", title="Số lỗi chặn")],
            ).properties(height=290),
            alt="Số lỗi chặn ở 12 lần chạy gần nhất")

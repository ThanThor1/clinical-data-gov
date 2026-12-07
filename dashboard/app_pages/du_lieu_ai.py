"""Dữ liệu AI-ready: bảng này dùng được cho AI không, cần lưu ý gì, lấy từ đâu? (kết quả gate3 + datasheet)"""

import json

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import chung
from governance_client.cong import get_readiness_reports

st.title("Dữ liệu AI-ready", icon=":material/verified:")
st.caption("Tầng AI-ready gồm các bảng tổng quát (encounters, vitals, labs) đảm bảo hai điều: **danh tính được che** (mã bệnh nhân và mã người đã giả danh, không cột "
           "định danh, kiểm tra nguy cơ nhận ra người qua tuổi + giới) và **dữ liệu dùng tốt cho học máy** (nhãn đáng "
           "tin, không lô nào sai đơn vị, không trùng bản ghi, biết người nằm nhiều lượt để chia train / test). "
           "gate3 kiểm tra trên cả bộ dữ liệu, không chỉ từng dòng.")

tat_ca = get_readiness_reports(limit=500)
if not tat_ca:
    st.info("Chạy pipeline (`python run_demo.py --reset`) để tạo bảng AI-ready và báo cáo kiểm định.",
            title="Chưa có báo cáo kiểm định", icon=":material/info:")
    st.stop()

cac_bang = sorted({r["table_name"] for r in tat_ca}, reverse=True)
c1, c2 = st.columns([3, 2], vertical_alignment="bottom")
with c1:
    bang = st.segmented_control("Bảng", cac_bang, default=cac_bang[0], required=True, key="ai_bang")
cua_bang = [r for r in tat_ca if r["table_name"] == bang]
with c2:
    chon = st.selectbox("Lần kiểm định", range(len(cua_bang)), key="ai_lan",
                        format_func=lambda i: f"{cua_bang[i]['created_at']} · "
                                              f"{'Đạt' if cua_bang[i]['passed'] else 'Bị chặn'}"
                                              + (" (mới nhất)" if i == 0 else ""))
bc = cua_bang[chon]["report"]
ds = bc["datasheet"]
la_su_kien = ds.get("grain") == "event"            # vitals / labs: mỗi dòng một lần đo, không nhãn
co_nhan = bool(ds.get("nhan")) and not la_su_kien
kiem_tra = pd.DataFrame(bc["kiem_tra"])
theo_nguon = pd.DataFrame(bc["theo_nguon"])

# ---------------------------------------------------------------------------
# Kết luận
# ---------------------------------------------------------------------------
if bc["dat"]:
    st.success(f"Bảng đã được ghi lên tầng AI-ready. Có {bc['so_canh_bao']} điều cần lưu ý khi dùng (bên dưới).",
               title=f"{bang}: dùng được cho AI", icon=":material/check_circle:")
else:
    st.error(f"{bc['so_chan']} lỗi chặn; tầng AI-ready giữ nguyên phiên bản đạt trước đó.",
             title=f"{bang}: không qua kiểm định", icon=":material/block:")

so_dat = int((kiem_tra["ket_qua"] == "PASS").sum())
duong = int(theo_nguon["so_duong"].sum()) if len(theo_nguon) else 0
m1, m2, m3, m4 = st.columns(4)
m1.metric("Số dòng", f"{bc['so_dong']:,}", border=True, height="stretch",
          help="Mỗi dòng là một lần đo / một kết quả xét nghiệm" if la_su_kien else "Mỗi dòng là một lượt nằm ICU")
if co_nhan:
    m2.metric("Nhãn dương", f"{duong / bc['so_dong'] * 100:.1f}%" if bc["so_dong"] else "–", border=True,
              height="stretch", help=f"Tỷ lệ {ds['nhan']} = 1. {ds['dinh_nghia_nhan']}")
else:
    m2.metric("Nhãn", "Không có", border=True, height="stretch",
              help="Bảng tổng quát: người dùng AI tự định nghĩa nhãn cho bài toán của mình")
m3.metric("Kiểm tra đạt", f"{so_dat} / {len(kiem_tra)}", border=True, height="stretch")
m4.metric("Lỗi chặn", bc["so_chan"], border=True, height="stretch")

# ---------------------------------------------------------------------------
# Những điều cần biết (xếp lưới 2 cột gọn để các tab hiện ngay bên dưới)
# ---------------------------------------------------------------------------
st.subheader("Những điều cần biết trước khi dùng", icon=":material/lightbulb:")
thu_tu = {"BREAKING": 0, "WARNING": 1, "INFO": 2}
can_biet = kiem_tra[kiem_tra["ket_qua"].isin(thu_tu)].assign(_t=lambda d: d["ket_qua"].map(thu_tu)).sort_values("_t").reset_index(drop=True)
if can_biet.empty:
    st.caption("Không có điểm nào cần lưu ý.")
else:
    cot_luu_y = st.columns(2, gap="medium")
    for idx, k in can_biet.iterrows():
        ten, mau, icon = chung.KET_QUA_KIEM_TRA[k["ket_qua"]]
        with cot_luu_y[idx % 2]:
            st.markdown(f":{mau}-badge[{icon} {ten}] **{k['ten']}** · {k['nhom']}  \n:gray[{k['chi_tiet']}]")

with st.container(horizontal=True):
    chung.lien_ket("nguon_goc.py", "Các biến lấy từ đâu?")
    chung.lien_ket("lich_su.py", "Bảng tạo từ những lô nào?")
    chung.lien_ket("quyen_cua_toi.py", "Đọc thử bảng này")

tab_kt, tab_nq, tab_nhan, tab_ds = st.tabs(
    [":material/checklist: Tất cả kiểm tra", ":material/compare_arrows: Phân phối giữa các lô",
     ":material/groups: Nhãn theo nhóm", ":material/description: Datasheet"])

with tab_kt:
    hien = kiem_tra.assign(ket_qua=kiem_tra["ket_qua"].map(lambda k: chung.KET_QUA_KIEM_TRA[k][0]))
    st.dataframe(hien[["nhom", "ten", "ket_qua", "chi_tiet"]], hide_index=True, alt="Kết quả các kiểm tra gate3",
                 column_config={"nhom": "Nhóm", "ten": "Kiểm tra", "ket_qua": "Kết quả",
                                "chi_tiet": st.column_config.TextColumn("Chi tiết", width="large")})
    st.caption("Chặn: bảng không được ghi lên AI-ready. Cảnh báo: vẫn ghi nhưng người dùng phải biết. "
               "Thông tin: mô tả đặc điểm bộ dữ liệu.")

with tab_nq:
    st.caption("So trung vị (theo bệnh nhân) của mỗi biến trong từng lô gửi với toàn hệ thống. Lệch từ 3 lần trở lên "
               "là dấu hiệu sai đơn vị đo (ví dụ glucose mg/dL so với mmol/L lệch 18 lần) nên bị chặn; lệch 2 lần chỉ "
               "cảnh báo. Khác biệt định nghĩa giữa các nguồn (SaO2, GCS, nhãn) được khai báo ở sổ nguồn và cảnh báo "
               "riêng (SEMANTIC_MISMATCH).")
    nq = pd.DataFrame(bc["nhat_quan"])
    if nq.empty:
        st.caption(":green[:material/check_circle:] Không có lô nào lệch phân phối.")
    else:
        nq["muc"] = nq["muc"].map(lambda m: chung.MUC_DO[m][0])
        st.dataframe(nq, hide_index=True, alt="Các lô hoặc nguồn lệch phân phối",
                     column_config={"pham_vi": "Phạm vi", "doi_tuong": "Lô / nguồn", "bien": "Biến",
                                    "trung_vi": "Trung vị", "tham_chieu": "Phần còn lại",
                                    "lech_lan": st.column_config.NumberColumn("Lệch (lần)", format="%.1f×"),
                                    "so_benh_nhan": "Số bệnh nhân", "muc": "Mức"})

with tab_nhan:
    if la_su_kien:
        st.caption("Bảng chuỗi thời gian không có nhãn và không chia nhóm con; xem bảng ai_ready_encounters.")
    nc = pd.DataFrame(bc["nhom_con"])
    trai, phai = st.columns([3, 2], gap="large")
    with trai:
        if not nc.empty:
            nc["ty_le"] = (nc["so_duong"] / nc["so_dong"] * 100).round(1)
            chart = (alt.Chart(nc).mark_bar(cornerRadiusEnd=3)
                     .encode(y=alt.Y("nhom:N", title=None, sort=None), x=alt.X("ty_le:Q", title="% nhãn dương"),
                             color=alt.Color("chieu:N", title=None, legend=None),
                             row=alt.Row("chieu:N", title=None, header=alt.Header(labelAngle=0, labelAlign="left")),
                             tooltip=[alt.Tooltip("nhom:N", title="Nhóm"),
                                      alt.Tooltip("so_dong:Q", title="Số dòng", format=","),
                                      alt.Tooltip("ty_le:Q", title="% nhãn dương")])
                     .resolve_scale(y="independent").properties(height=alt.Step(20)))
            st.altair_chart(chart, alt="Tỷ lệ nhãn dương theo nguồn, giới và nhóm tuổi")
    with phai:
        if len(theo_nguon):
            st.dataframe(theo_nguon.assign(ty_le=(theo_nguon["so_duong"] / theo_nguon["so_dong"] * 100).round(2)),
                         hide_index=True, alt="Nhãn theo nguồn",
                         column_config={"nguon": "Nguồn", "so_dong": "Số dòng", "so_duong": "Nhãn = 1",
                                        "ty_le": st.column_config.NumberColumn("Tỷ lệ", format="%.2f%%")})
        if bc.get("k_anon"):
            ka = bc["k_anon"]
            st.markdown(f"**Nguy cơ định danh lại** (k = {ka['k']})")
            st.caption(f"{ka['dong_hiem']:,} dòng có tổ hợp {', '.join(ka['cot'])} xuất hiện dưới {ka['k']} lần"
                       + (f"; nếu gộp tuổi theo nhóm 5 năm còn {ka['dong_hiem_khi_gop_tuoi_5_nam']:,} dòng."
                          if "dong_hiem_khi_gop_tuoi_5_nam" in ka else "."))

with tab_ds:
    st.markdown(f"**Mục đích sử dụng.** {ds['muc_dich']}")
    if co_nhan:
        st.markdown(f"**Nhãn tham chiếu.** `{ds['nhan']}`: {ds['dinh_nghia_nhan']}")
    else:
        st.markdown("**Nhãn.** Bảng tổng quát, không có nhãn: người dùng AI tự định nghĩa nhãn và cửa sổ thời gian.")
    st.markdown(f"**Chủ sở hữu.** {ds['chu_so_huu']} · **Hợp đồng dữ liệu.** `{ds['hop_dong']}`")
    st.markdown("**Nguồn dữ liệu**")
    st.dataframe(pd.DataFrame(ds["nguon"]), hide_index=True, alt="Nguồn dữ liệu của bảng",
                 column_config={"ten": "Nguồn", "he_thong": "Hệ thống", "giay_phep": "Giấy phép",
                                "url": st.column_config.LinkColumn("Nơi tải"), "thoi_gian_thu_thap": "Thu thập",
                                "co_ma_nguoi": st.column_config.CheckboxColumn("Có mã người"),
                                "so_dong": "Số dòng", "so_duong": "Nhãn = 1"})
    if ds["han_che"]:
        st.markdown("**Hạn chế đã biết**")
        st.markdown("\n".join(f"- {h}" for h in ds["han_che"]))
    with st.expander("Từ điển cột", icon=":material/table_rows:"):
        st.dataframe(pd.DataFrame(ds["tu_dien"]), hide_index=True, alt="Từ điển cột",
                     column_config={"cot": "Cột", "kieu": "Kiểu", "khoang": "Khoảng hợp lý",
                                    "mo_ta": st.column_config.TextColumn("Mô tả", width="large")})
    st.download_button("Tải báo cáo và datasheet (JSON)", json.dumps(bc, ensure_ascii=False, indent=2),
                       file_name=f"datasheet_{bang}.json", mime="application/json", icon=":material/download:")

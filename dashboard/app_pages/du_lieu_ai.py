"""Dữ liệu AI-ready: kết quả kiểm định gate3, lưu ý khi dùng và datasheet của từng bảng."""

import ast
import json

import altair as alt
import pandas as pd
import streamlit as st

from dashboard import chung
from governance_client.cong import get_readiness_reports

chung.dau_trang(
    "Dữ liệu AI-ready", ":material/verified:", "Kết quả kiểm định và lưu ý khi dùng của từng bảng dành cho AI.",
    "gate3 kiểm tra cả bộ dữ liệu theo hai nhóm:\n\n"
    "**Danh tính được che:** mã bệnh nhân đã giả danh, không có cột định danh, có kiểm tra nguy cơ nhận ra người bệnh.\n\n"
    "**Dùng được cho học máy:** nhãn đáng tin, đơn vị đo thống nhất, không trùng bản ghi.\n\n"
    "**Chặn:** bảng không được ghi. **Cảnh báo:** vẫn ghi, người dùng cần biết. **Thông tin:** đặc điểm của dữ liệu.")

# Tên kiểm tra gate3 (phần đầu) -> việc người dùng bảng nên làm
NEN_LAM = {
    "Phân phối nhất quán": "Kiểm tra đơn vị đo và đặc điểm bệnh nhân của các lô này trước khi phân tích gộp.",
    "Một người nhiều lượt": "Khi chia tập train / test, tách theo người (cột person_hash).",
    "k-anonymity": "Gộp tuổi theo nhóm trước khi chia sẻ dữ liệu ra ngoài.",
    "Nhãn mâu thuẫn": "Loại hoặc kiểm tra lại các lượt này trước khi dùng nhãn.",
    "Nhãn thiếu": "Loại các lượt không có nhãn khi huấn luyện mô hình.",
    "Tỷ lệ nhãn dương": "Kiểm tra lại cách ánh xạ nhãn của nguồn này.",
    "Trùng bản ghi": "Chưa dùng bảng; chờ kỹ sư sửa bước ghép bảng.",
    "Không cột định danh": "Chưa dùng bảng; chờ kỹ sư bỏ cột định danh.",
}


def cau_han_che(h: str) -> str:
    """Câu có dấu hai chấm không đặt trong nháy ở hợp đồng YAML bị đọc thành dict, báo cáo lưu str(dict): ghép lại thành câu."""
    if not h.startswith("{"):
        return h
    try:
        return "; ".join(f"{k}: {v}" for k, v in ast.literal_eval(h).items())
    except (ValueError, SyntaxError, AttributeError):
        return h


def mo_ta_luu_y(k, nhat_quan: list[dict]) -> str:
    """Nội dung một lưu ý; lệch phân phối thì gom theo biến và đơn vị gửi thay vì liệt kê từng lô."""
    if not k["ten"].startswith("Phân phối nhất quán") or not nhat_quan:
        return k["chi_tiet"]
    nhom: dict = {}
    for x in nhat_quan:
        nhom.setdefault((x["bien"], x["doi_tuong"].split("/")[0]), []).append(x["lech_lan"])
    return "; ".join(f"Biến {bien} của {noi} lệch tới {max(lech):.1f} lần so với toàn hệ thống ({len(lech)} lô)"
                     for (bien, noi), lech in nhom.items()) + "."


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
                        format_func=lambda i: f"{chung.gio(cua_bang[i]['created_at'])} · "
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
    st.success(f"Có {chung.so_luu_y(bc)} lưu ý khi dùng, xem bên dưới." if chung.so_luu_y(bc)
               else "Không có cảnh báo nào.",
               title=f"{bang}: dùng được cho AI", icon=":material/check_circle:")
else:
    st.error(f"Có {bc['so_chan']} lỗi chặn. Tầng AI-ready giữ nguyên phiên bản đạt trước đó.",
             title=f"{bang}: không qua kiểm định", icon=":material/block:")

so_dat = int((kiem_tra["ket_qua"] == "PASS").sum())
duong = int(theo_nguon["so_duong"].sum()) if len(theo_nguon) else 0
m1, m2, m3, m4 = st.columns(4)
chung.the_so(m1, "Số dòng", f"{bc['so_dong']:,}", "Mỗi dòng một lần đo" if la_su_kien else "Mỗi dòng một lượt nằm ICU")
if co_nhan:
    chung.the_so(m2, "Nhãn dương", f"{duong / bc['so_dong'] * 100:.1f}%" if bc["so_dong"] else "–",
                 f"{ds['nhan']} = 1", help=ds["dinh_nghia_nhan"])
else:
    chung.the_so(m2, "Nhãn", "Không có", "Người dùng tự định nghĩa")
so_luu_y, so_bo_qua = chung.so_luu_y(bc), int((kiem_tra["ket_qua"] == "SKIPPED").sum())
chung.the_so(m3, "Kiểm tra đạt", f"{so_dat} / {len(kiem_tra)}", ", ".join([f"{so_luu_y} lưu ý"] * bool(so_luu_y) + [f"{so_bo_qua} bỏ qua"] * bool(so_bo_qua)) or "Đạt tất cả")
chung.the_so(m4, "Lỗi chặn", bc["so_chan"], "Bảng không được ghi" if bc["so_chan"] else "Bảng đã được ghi")

# ---------------------------------------------------------------------------
# Lưu ý khi dùng
# ---------------------------------------------------------------------------
thu_tu = {"BREAKING": 0, "WARNING": 1, "INFO": 2}
can_biet = kiem_tra[kiem_tra["ket_qua"].isin(thu_tu)].assign(_t=lambda d: d["ket_qua"].map(thu_tu)).sort_values("_t").reset_index(drop=True)
if not can_biet.empty:
    with st.container(border=True):
        chung.phan("Lưu ý khi dùng", "Những điểm cần biết để dùng bảng đúng cách.")
        for _, k in can_biet.iterrows():
            ten, mau, _icon = chung.KET_QUA_KIEM_TRA[k["ket_qua"]]
            c_muc, c_ten, c_nd = st.columns([1, 2.6, 5.4], gap="small")
            c_muc.markdown(f":{mau}-badge[{ten}]")
            c_ten.markdown(f"**{k['ten']}**")
            viec = next((v for dau, v in NEN_LAM.items() if k["ten"].startswith(dau)), "")
            c_nd.markdown(mo_ta_luu_y(k, bc["nhat_quan"]) + (f"  \n**Nên làm:** {viec}" if viec else ""))

with st.container(horizontal=True):
    chung.lien_ket("nguon_goc.py", "Nguồn gốc các biến")
    chung.lien_ket("lich_su.py", "Các lô tạo ra bảng")
    chung.lien_ket("quyen_cua_toi.py", "Đọc thử bảng này")

tab_kt, tab_nq, tab_nhan, tab_ds = st.tabs(
    ["Tất cả kiểm tra", "Phân phối giữa các lô", "Nhãn theo nhóm", "Datasheet"])

with tab_kt:
    st.markdown("Xem đầy đủ các mục gate3 đã kiểm tra trên bảng này.")
    hien = kiem_tra.assign(ket_qua=kiem_tra["ket_qua"].map(lambda k: chung.KET_QUA_KIEM_TRA[k][0]))
    st.dataframe(hien[["nhom", "ten", "ket_qua", "chi_tiet"]], hide_index=True, alt="Kết quả các kiểm tra gate3",
                 column_config={"nhom": "Nhóm", "ten": "Kiểm tra", "ket_qua": "Kết quả",
                                "chi_tiet": st.column_config.TextColumn("Chi tiết", width="large")})

with tab_nq:
    st.markdown("So trung vị của mỗi biến trong từng lô với toàn hệ thống. Lệch từ 2 lần: cảnh báo. Lệch từ 3 lần: chặn, "
                "vì thường do sai đơn vị đo.")
    nq = pd.DataFrame(bc["nhat_quan"])
    if nq.empty:
        st.markdown(":green[:material/check_circle:] Không có lô nào lệch phân phối.")
    else:
        nq["muc"] = nq["muc"].map(lambda m: chung.MUC_DO[m][0])
        st.dataframe(nq, hide_index=True, alt="Các lô hoặc nguồn lệch phân phối",
                     column_config={"pham_vi": "Phạm vi", "doi_tuong": "Lô / nguồn", "bien": "Biến",
                                    "trung_vi": "Trung vị", "tham_chieu": "Phần còn lại",
                                    "lech_lan": st.column_config.NumberColumn("Lệch (lần)", format="%.1f×"),
                                    "so_benh_nhan": "Số bệnh nhân", "muc": "Mức"})

with tab_nhan:
    if not la_su_kien:
        st.markdown("So sánh tỷ lệ nhãn giữa các nguồn, giới và nhóm tuổi để phát hiện chênh lệch bất thường.")
    if la_su_kien:
        st.markdown("Bảng chuỗi thời gian không có nhãn. Xem nhãn ở bảng ai_ready_encounters.")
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
            st.markdown(f"{ka['dong_hiem']:,} dòng có tổ hợp {', '.join(ka['cot'])} xuất hiện dưới {ka['k']} lần"
                       + (f"; nếu gộp tuổi theo nhóm 5 năm còn {ka['dong_hiem_khi_gop_tuoi_5_nam']:,} dòng."
                          if "dong_hiem_khi_gop_tuoi_5_nam" in ka else "."))

with tab_ds:
    st.markdown("Hồ sơ của bảng: mục đích, nguồn, giấy phép và hạn chế. Tải về được ở cuối trang.")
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
        st.markdown("\n".join(f"- {cau_han_che(h)}" for h in ds["han_che"]))
    with st.expander("Từ điển cột", icon=":material/table_rows:"):
        st.dataframe(pd.DataFrame(ds["tu_dien"]).assign(khoang=lambda d: d["khoang"].map(chung.mo_ta_khoang)), hide_index=True, alt="Từ điển cột",
                     column_config={"cot": "Cột", "kieu": "Kiểu", "khoang": "Khoảng hợp lý",
                                    "mo_ta": st.column_config.TextColumn("Mô tả", width="large")})
    st.download_button("Tải báo cáo và datasheet (JSON)", json.dumps(bc, ensure_ascii=False, indent=2),
                       file_name=f"datasheet_{bang}.json", mime="application/json", icon=":material/download:")

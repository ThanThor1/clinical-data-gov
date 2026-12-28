"""Demo trực tiếp: gây một lỗi giả lập ở một bệnh viện, chạy pipeline, xem hệ thống chặn đúng lô lỗi, rồi khôi phục."""

import streamlit as st

import chung
import van_hanh
from governance_client.cong import get_readiness_reports

chung.dau_trang("Demo trực tiếp", ":material/science:", "Gây lỗi giả lập ở một bệnh viện, chạy pipeline, xem hệ thống chặn lô lỗi rồi khôi phục.",
                "**gate1:** kiểm tra cấu trúc của lô (tên cột, kiểu dữ liệu).\n\n"
                "**gate2:** kiểm tra giá trị của lô.\n\n"
                "**gate3:** kiểm tra cả bộ dữ liệu trước khi lên AI-ready.\n\n"
                "Dữ liệu gốc được sao lưu trước khi gây lỗi và khôi phục được bất cứ lúc nào.")

if not chung.vai_tro().get("can_write"):
    st.info("Chỉ kỹ sư dữ liệu được gây lỗi giả lập và chạy pipeline.", icon=":material/lock:")
    st.stop()

chung.theo_doi_pipeline(chi_tiet=True)
dang_chay = chung.lan_chay_dang_dien_ra() is not None


@st.cache_data(ttl=600, show_spinner="Đang xếp hạng bệnh viện theo số bệnh nhân...")
def _vien_cho_loi() -> dict:
    return {loai: van_hanh.vien_cho_loi(loai) for loai in van_hanh.TINH_HUONG}


if "demo_thong_bao" in st.session_state:
    st.success(st.session_state.pop("demo_thong_bao"), icon=":material/check_circle:")

dang_loi = van_hanh.loi_dang_gay()
vien_cho = _vien_cho_loi()
if not any(vien_cho.values()):
    st.info("Tầng raw chưa có dữ liệu bệnh viện nào. Chạy `python run_demo.py --reset` trước.",
            title="Chưa có dữ liệu", icon=":material/info:")
    st.stop()

# ---------------------------------------------------------------------------
# Bước 1 (gây lỗi) và bước 2 (chạy pipeline) cạnh nhau
# ---------------------------------------------------------------------------
col_loi, col_chay = st.columns([2, 1], gap="medium")

with col_loi:
    with st.container(border=True, height="stretch"):
        chung.phan("Bước 1. Gây lỗi giả lập", "Chọn một lỗi thường gặp để thử hệ thống.")
        ten = {k: v[0] for k, v in van_hanh.TINH_HUONG.items()}
        loai = st.pills("Loại lỗi", list(ten), format_func=ten.get, default="doi_ten", required=True, key="demo_loai")
        ten_loi, mo_ta, cong, khong_gov = van_hanh.TINH_HUONG[loai]
        vien = vien_cho[loai]
        for nhan, noi_dung in (("Nơi gây lỗi", f"Bệnh viện {vien}, đợt gửi thứ 3"), ("Thay đổi", mo_ta),
                               ("Cổng phát hiện", van_hanh.TEN_CONG[cong]), ("Hậu quả nếu lọt", khong_gov)):
            c_nhan, c_nd = st.columns([1, 3.2], gap="small")
            c_nhan.markdown(f"**{nhan}**")
            c_nd.markdown(noi_dung)
        if vien in dang_loi:
            st.warning(f"Bệnh viện {vien} đang có lỗi giả lập. Khôi phục dữ liệu gốc trước khi gây lỗi khác.",
                       icon=":material/warning:")
        elif st.button(f"Làm hỏng dữ liệu viện {vien}", type="primary", icon=":material/bug_report:",
                       disabled=dang_chay):
            with st.spinner("Đang sửa file của đợt 3 (bản gốc được sao lưu)..."):
                van_hanh.gay_loi(loai, vien)
            st.session_state["demo_thong_bao"] = (f"Đã gây lỗi '{ten_loi}' cho viện {vien}. "
                                                  "Bước tiếp theo: chạy pipeline.")
            st.rerun()

with col_chay:
    with st.container(border=True, height="stretch"):
        chung.phan("Bước 2. Chạy pipeline", "Cho dữ liệu đi qua các cổng kiểm định.")
        so_nguon = len({b.rsplit("_hospital_", 1)[1] for b in chung.bang_tang() if "_hospital_" in b})
        st.markdown(f"Kiểm định và dựng lại dữ liệu của {so_nguon} đơn vị gửi. Thời gian khoảng 1,5 phút.")
        if st.button("Chạy pipeline", type="primary", icon=":material/play_arrow:", width="stretch",
                     disabled=dang_chay):
            mo_ta = ("dashboard: " + ", ".join(f"viện {v} {van_hanh.TINH_HUONG.get(l, ('lỗi',))[0].lower()}"
                                               for v, l in dang_loi.items())) if dang_loi else "dashboard: dữ liệu sạch"
            if van_hanh.chay_pipeline(mo_ta, chung.nguoi_dung()):
                st.session_state["_pipeline_dang_chay"] = True
                st.rerun()
        st.markdown("**Lỗi giả lập đang có**")
        if not dang_loi:
            st.markdown(":green[:material/check_circle:] Không có. Dữ liệu đúng như bệnh viện gửi.")
        for v, l in dang_loi.items():
            st.markdown(f":red-badge[Viện {v}] {van_hanh.TINH_HUONG.get(l, ('Lỗi gây từ run_demo hoặc dòng lệnh',))[0]}")
            if st.button("Khôi phục dữ liệu gốc", key=f"demo_go_{v}", icon=":material/restore:", width="stretch",
                         disabled=dang_chay):
                van_hanh.go_loi(v)
                st.session_state["demo_thong_bao"] = (f"Đã khôi phục dữ liệu gốc của viện {v}. Chạy pipeline để "
                                                      "lô qua cổng và sự cố chuyển sang Đã xử lý.")
                st.rerun()

# ---------------------------------------------------------------------------
# Bước 3: kết quả lần chạy gần nhất
# ---------------------------------------------------------------------------
with st.container(border=True):
    chung.phan("Bước 3. Xem kết quả", "Kiểm tra lô lỗi đã bị chặn và bảng AI-ready vẫn an toàn.")
    cac_lan = [r for r in chung.lan_chay(limit=20) if r["status"] != "RUNNING"]
    if not cac_lan:
        st.markdown("Chưa có lần chạy nào.")
        st.stop()
    r = cac_lan[0]
    from collections import Counter

    so_lo = Counter(b["status"] for b in chung.get_batches(r["run_id"]))
    vp = chung.vi_pham()
    vp_lan = vp[vp["run_id"] == r["run_id"]]
    chan = vp_lan[vp_lan["severity"].isin(["BREAKING", "CRITICAL"])]
    bao_cao = {x["table_name"]: x["report"] for x in get_readiness_reports(limit=20)
               if x["report"].get("run_id") == r["run_id"]}

    st.markdown(f"Lần chạy gần nhất: **{chung.gio(r['started_at'])}** · {chung.TRANG_THAI_LAN_CHAY.get(r['status'], r['status'])}"
                + (f" · {r['note']}" if r["note"] else ""))
    m1, m2, m3 = st.columns(3)
    bi_chan = so_lo.get("BLOCKED", 0)
    dat = sum(b["dat"] for b in bao_cao.values())
    chung.the_so(m1, "Lô qua cổng", f"{so_lo.get('ACCEPTED', 0):,}", "Được đưa lên Standardized")
    chung.the_so(m2, "Lô bị chặn", f"{bi_chan:,}", "Giữ lại ở tầng Raw" if bi_chan else "Không có lô lỗi")
    chung.the_so(m3, "Bảng AI-ready cập nhật", f"{dat} / {len(bao_cao)}" if bao_cao else "–",
                 "Chưa tới bước này" if not bao_cao else "Qua kiểm định gate3" if dat == len(bao_cao)
                 else "Bảng bị chặn giữ bản cũ")

    mau = "|".join(f"hospital_{v}/" for v in dang_loi)
    lien_quan = chan[chan["batch"].fillna("").str.contains(mau) | chan["details"].fillna("").str.contains(mau)
                     ] if dang_loi else chan.iloc[0:0]
    if not lien_quan.empty:
        st.markdown("**Lỗi giả lập đã bị chặn**")
    elif dang_loi:
        st.markdown("Lần chạy này không chặn lô nào của viện đang có lỗi: pipeline chưa chạy lại sau khi gây lỗi, "
                    "hoặc thay đổi đã được kỹ sư duyệt.")
    for _, v in lien_quan.iterrows():
        with st.container(border=True):
            st.markdown(f"{chung.huy_hieu_muc_do(v['severity'])} **{chung.ten_loi(v['error_type'])}**")
            st.markdown(f"**Nơi xảy ra:** {v['affected_table']}" + (f", lô {v['batch']}" if v["batch"] else "")
                        + f"  \n**Chi tiết:** {chung.de_doc(v['details'])}"
                        + (f"  \n**Bảng AI-ready được bảo vệ:** {v['affected_ai_table'].replace(',', ', ')}"
                           if v["affected_ai_table"] else "")
                        + f"  \n**Cách xử lý:** {chung.cach_xu_ly(v['error_type'])}")
    if not dang_loi and not chan.empty:
        st.markdown(f"Lần chạy này có {len(chan)} lỗi chặn khác, có sẵn trong dữ liệu thật.")
    with st.container(horizontal=True):
        chung.lien_ket("su_co.py", "Xử lý sự cố")
        chung.lien_ket("du_lieu_ai.py", "Báo cáo kiểm định")
        chung.lien_ket("lich_su.py", "Các lô của lần chạy")

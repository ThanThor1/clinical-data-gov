"""Demo trực tiếp: gây một lỗi giả lập ở một bệnh viện, chạy pipeline, xem hệ thống chặn đúng lô lỗi, rồi khôi phục."""

import pandas as pd
import streamlit as st

import chung
import van_hanh
from governance.readiness import get_readiness_reports

st.title("Demo trực tiếp", icon=":material/science:")
st.caption("Làm hỏng dữ liệu của một bệnh viện ngay trước mắt người xem, rồi để hệ thống tự phát hiện, chặn và chỉ ra "
           "bảng AI bị ảnh hưởng. Dữ liệu gốc luôn được sao lưu, khôi phục bằng một nút bấm.")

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
# Bước 1: tình huống
# ---------------------------------------------------------------------------
with st.container(border=True):
    st.subheader(":primary-badge[1] Chọn tình huống và làm hỏng dữ liệu", divider=False)
    ten = {k: v[0] for k, v in van_hanh.TINH_HUONG.items()}
    loai = st.segmented_control("Tình huống", list(ten), format_func=ten.get, default="doi_ten", required=True,
                                key="demo_loai", label_visibility="collapsed")
    ten_loi, mo_ta, cong, khong_gov = van_hanh.TINH_HUONG[loai]
    vien = vien_cho[loai]
    trai, phai = st.columns([3, 2], gap="large")
    with trai:
        st.markdown(f"**Bệnh viện {vien}**, đợt gửi thứ 3: {mo_ta}")
        st.markdown(f":material/shield: Cổng sẽ bắt: :blue-badge[{van_hanh.TEN_CONG[cong]}]")
        st.markdown(f":material/visibility_off: Nếu không có governance: :gray[{khong_gov}]")
    with phai:
        if vien in dang_loi:
            st.warning(f"Viện {vien} đang có lỗi giả lập. Khôi phục trước khi gây lỗi khác cho viện này.",
                       icon=":material/warning:")
        elif st.button(f"Làm hỏng dữ liệu viện {vien}", type="primary", icon=":material/bug_report:",
                       width="stretch", disabled=dang_chay):
            with st.spinner("Đang sửa file của đợt 3 (bản gốc được sao lưu)..."):
                van_hanh.gay_loi(loai, vien)
            st.session_state["demo_thong_bao"] = (f"Đã gây lỗi '{ten_loi}' cho viện {vien}. "
                                                  "Bước tiếp theo: chạy pipeline.")
            st.rerun()

    if dang_loi:
        st.markdown("**Dữ liệu raw đang có lỗi giả lập**")
        for v, l in dang_loi.items():
            with st.container(horizontal=True, vertical_alignment="center"):
                st.markdown(f":red-badge[:material/bug_report: Viện {v}] "
                            f"{van_hanh.TINH_HUONG.get(l, ('lỗi giả lập (gây từ run_demo / dòng lệnh)',))[0]}", width="stretch")
                if st.button("Khôi phục dữ liệu gốc", key=f"demo_go_{v}", icon=":material/restore:",
                             disabled=dang_chay):
                    van_hanh.go_loi(v)
                    st.session_state["demo_thong_bao"] = (f"Đã khôi phục dữ liệu gốc của viện {v}. Chạy pipeline để "
                                                          "lô qua cổng và sự cố tự chuyển sang Đã xử lý.")
                    st.rerun()
    else:
        st.caption(":green[:material/check_circle:] Dữ liệu raw hiện đúng như bệnh viện gửi (không có lỗi giả lập).")

# ---------------------------------------------------------------------------
# Bước 2: chạy pipeline
# ---------------------------------------------------------------------------
with st.container(border=True):
    st.subheader(":primary-badge[2] Chạy pipeline", divider=False)
    with st.container(horizontal=True, vertical_alignment="center"):
        st.markdown("Raw → gate1 + gate2 → standardized → gate3 → AI-ready, trên toàn bộ 187 nguồn gửi. Mất khoảng "
                    "1,5 phút; trong lúc chờ có thể sang trang khác, thanh bên trái báo tiến độ.", width="stretch")
        if st.button("Chạy pipeline", type="primary", icon=":material/play_arrow:", disabled=dang_chay):
            mo_ta = ("dashboard: " + ", ".join(f"viện {v} {van_hanh.TINH_HUONG.get(l, ('lỗi',))[0].lower()}"
                                               for v, l in dang_loi.items())) if dang_loi else "dashboard: dữ liệu sạch"
            if van_hanh.chay_pipeline(mo_ta, chung.nguoi_dung()):
                st.session_state["_pipeline_dang_chay"] = True
                st.rerun()

# ---------------------------------------------------------------------------
# Bước 3: kết quả lần chạy gần nhất
# ---------------------------------------------------------------------------
with st.container(border=True):
    st.subheader(":primary-badge[3] Xem hệ thống đã làm gì", divider=False)
    cac_lan = [r for r in chung.lan_chay(limit=20) if r["status"] != "RUNNING"]
    if not cac_lan:
        st.caption("Chưa có lần chạy nào.")
        st.stop()
    r = cac_lan[0]
    lo = pd.DataFrame(chung.doc_sql("SELECT status, COUNT(*) AS so FROM batch_ingestions WHERE run_id = ? "
                                    "GROUP BY status", (r["run_id"],)))
    so_lo = dict(zip(lo["status"], lo["so"], strict=True)) if not lo.empty else {}
    vp = chung.vi_pham()
    vp_lan = vp[vp["run_id"] == r["run_id"]]
    chan = vp_lan[vp_lan["severity"].isin(["BREAKING", "CRITICAL"])]
    bao_cao = {x["table_name"]: x["report"] for x in get_readiness_reports(limit=20)
               if x["report"].get("run_id") == r["run_id"]}

    st.markdown(f"Lần chạy **{r['started_at']}** · {chung.TRANG_THAI_LAN_CHAY.get(r['status'], r['status'])} · "
                f":gray[{r['note']}]")
    m1, m2, m3 = st.columns(3)
    m1.metric("Lô qua cổng", f"{so_lo.get('ACCEPTED', 0):,}", border=True, height="stretch")
    m2.metric("Lô bị chặn", f"{so_lo.get('BLOCKED', 0):,}", border=True, height="stretch",
              help="Lô vi phạm không lên tầng standardized; các lô khác vẫn đi tiếp")
    m3.metric("Bảng AI-ready được cập nhật",
              f"{sum(b['dat'] for b in bao_cao.values())} / {len(bao_cao)}" if bao_cao else "–", border=True,
              height="stretch", help="Bảng không qua gate3 thì giữ nguyên phiên bản đạt trước đó")

    mau = "|".join(f"hospital_{v}/" for v in dang_loi)
    lien_quan = chan[chan["batch"].fillna("").str.contains(mau) | chan["details"].fillna("").str.contains(mau)
                     ] if dang_loi else chan.iloc[0:0]
    if not lien_quan.empty:
        st.markdown("**Lỗi vừa gây đã bị chặn**")
    elif dang_loi:
        st.caption("Lần chạy gần nhất không chặn lô nào của viện đang có lỗi: lần chạy đó diễn ra trước khi gây lỗi "
                   "(bấm **Chạy pipeline**), hoặc thay đổi đã được kỹ sư duyệt.")
    for _, v in lien_quan.iterrows():
        with st.container(border=True):
            st.markdown(f"{chung.huy_hieu_muc_do(v['severity'])} **{chung.ten_loi(v['error_type'])}** · "
                        f"bảng `{v['affected_table']}`" + (f" · lô `{v['batch']}`" if v["batch"] else ""))
            st.caption(v["details"])
            if v["affected_ai_table"]:
                st.markdown(":material/arrow_downward: Bảng AI-ready được bảo vệ: "
                            + ", ".join(f"`{b}`" for b in v["affected_ai_table"].split(",")))
            st.markdown(f":material/build: {chung.cach_xu_ly(v['error_type'])}")
    if not dang_loi and not chan.empty:
        st.caption(f"Lần chạy này có {len(chan)} lỗi chặn khác (lỗi có sẵn của dữ liệu thật).")
    with st.container(horizontal=True):
        chung.lien_ket("su_co.py", "Xem và xử lý ở trang Sự cố")
        chung.lien_ket("du_lieu_ai.py", "Báo cáo AI-ready")
        chung.lien_ket("lich_su.py", "Lần chạy này tạo từ lô nào")

# ---------------------------------------------------------------------------
# Kịch bản trình bày
# ---------------------------------------------------------------------------
with st.expander("Kịch bản trình bày gợi ý (khoảng 5 phút)", icon=":material/slideshow:"):
    st.markdown("""
1. **Tổng quan**: hệ thống đang ổn, dữ liệu AI-ready đạt kiểm định.
2. Ở đây chọn **Bệnh viện đổi tên cột** → **Làm hỏng dữ liệu** → **Chạy pipeline**.
3. Khi chạy xong: lô của viện bị chặn, các viện khác vẫn đi tiếp, bảng AI bị ảnh hưởng được chỉ ra.
4. Sang **Sự cố & vi phạm** → bấm **Duyệt đổi tên cột** (nội dung cột không đổi, viện không phải gửi lại) → quay lại
   đây **Chạy pipeline** → sự cố chuyển **Đã xử lý**.
5. Chọn **Sai đơn vị đo** (glucose): từng dòng vẫn hợp lệ nên gate1 / gate2 cho qua, chỉ gate3 bắt được.
6. **Khôi phục dữ liệu gốc** → **Chạy pipeline** → mọi thứ trở lại bình thường.
7. Kết thúc ở **Nhật ký audit**: mọi thao tác vừa rồi đều được ghi lại, sổ không sửa được.
""")

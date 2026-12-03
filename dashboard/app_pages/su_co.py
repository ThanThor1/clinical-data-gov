"""Sự cố & vi phạm: cái gì đang hỏng, ở viện / lô nào, ảnh hưởng bảng AI nào, cần làm gì?"""

import re

import pandas as pd
import streamlit as st

import chung
from catalog_access.access import AccessDenied
from governance.schema_registry import approve_rename, get_schema_approvals
from governance.violation_engine import acknowledge_violations, get_acknowledgements, revoke_acknowledgement

# Mô tả vi phạm đổi tên cột (gates.py + schema_registry.py): "Cột 'admissionweight' bị đổi tên thành 'weight'"
MAU_DOI_TEN = re.compile(r"Cột '([^']+)' bị đổi tên thành '([^']+)'")
MAU_NEN = {"Chặn": "background-color: rgba(239, 68, 68, 0.12)", "Cảnh báo": "background-color: rgba(249, 115, 22, 0.08)"}

st.title("Sự cố & vi phạm", icon=":material/report:")
st.caption("Cổng kiểm định ghi lại mọi lần dữ liệu vi phạm hợp đồng, đổi cấu trúc, lệch phân phối hay mất nguồn gốc. "
           ":red-badge[Chặn] dữ liệu bị giữ lại, không lên tầng trên. :orange-badge[Cảnh báo] vẫn cho qua nhưng ghi lại.")
chung.huong_dan("Xem **loại sự cố** đang mở và việc cần làm",
                "**Bấm vào một loại** để lọc danh sách",
                "**Bấm vào một dòng** để xem chi tiết",
                "Cảnh báo đã xem xét và chấp nhận được: **chấp nhận rủi ro** để nó không làm phiền nữa")
CO_QUYEN_GHI = bool(chung.vai_tro().get("can_write"))
if "sc_thong_bao" in st.session_state:                      # kết quả thao tác ở lần chạy trước (trước st.rerun)
    st.success(st.session_state.pop("sc_thong_bao"), icon=":material/check_circle:")


def _chap_nhan(ids, ly_do):
    """Chấp nhận rủi ro cho các cảnh báo `ids`, rồi tải lại trang để danh sách cập nhật."""
    try:
        kq = acknowledge_violations(chung.nguoi_dung(), ids, ly_do)
    except (PermissionError, ValueError) as loi:
        st.error(f"Không chấp nhận được: {loi}")
        return
    st.session_state["sc_thong_bao"] = (f"Đã chấp nhận rủi ro cho {kq['chap_nhan']} cảnh báo (đã ghi sổ audit). "
                                        "Các lần chạy sau gặp lại đúng vấn đề này sẽ tự đóng.")
    st.rerun()

vp = chung.vi_pham()
vp["muc"] = vp["severity"].map(lambda m: chung.MUC_DO.get(m, (m,))[0])
vp["loai"] = vp["error_type"].map(chung.ten_loi)
# Cùng một vấn đề (cùng chữ ký) được ghi nhận ở bao nhiêu lần chạy
vp["so_lan"] = vp.groupby(vp["signature"].where(vp["signature"] != "", vp["id"].astype(str)))["id"].transform("size")
dang_mo = vp[vp["status"] == "OPEN"]
da_xu_ly = vp[vp["status"] == "RESOLVED"]
da_chap_nhan = vp[vp["status"] == "ACKNOWLEDGED"]
thoi_gian = (pd.to_datetime(da_xu_ly["resolved_at"], errors="coerce")
             - pd.to_datetime(da_xu_ly["timestamp"], errors="coerce")).dropna()

m1, m2, m3, m4 = st.columns(4)
m1.metric("Đang chặn dữ liệu", int((dang_mo["muc"] == "Chặn").sum()), border=True, height="stretch")
m2.metric("Cảnh báo đang mở", int((dang_mo["muc"] == "Cảnh báo").sum()), border=True, height="stretch")
m3.metric("Đã chấp nhận rủi ro", len(get_acknowledgements()), border=True, height="stretch",
          help="Số vấn đề (cảnh báo) kỹ sư đã xem xét và chấp nhận; lần chạy sau gặp lại sẽ tự đóng")
m4.metric("Đã xử lý", len(da_xu_ly), border=True, height="stretch",
          help="Lô / bảng lỗi qua cổng ở lần chạy sau (viện gửi lại, kỹ sư duyệt, hoặc sửa code)"
               + (f". Thời gian xử lý trung bình {thoi_gian.mean().total_seconds() / 60:.0f} phút" if len(thoi_gian) else ""))
so_doi_ten = int(((vp["error_type"] == "SCHEMA_COLUMN_RENAMED") & (vp["status"] == "OPEN")).sum())
if so_doi_ten:
    st.info(f"{so_doi_ten} lô bị chặn chỉ vì bệnh viện đổi tên cột. Nếu nội dung cột không đổi, duyệt ở mục "
            "**Duyệt đổi tên cột** cuối trang, bệnh viện không phải gửi lại.", icon=":material/drive_file_rename_outline:")

# ---------------------------------------------------------------------------
# Đang mở, gom theo loại: biết ngay phải làm gì
# ---------------------------------------------------------------------------
st.subheader("Đang mở, theo loại sự cố", icon=":material/category:")
loai_chon = None
if dang_mo.empty:
    st.caption(":green[:material/check_circle:] Không có sự cố nào đang mở.")
else:
    nhom = (dang_mo.groupby(["muc", "error_type"])
            .agg(so=("id", "size"), noi=("affected_table", "nunique")).reset_index()
            .assign(loai=lambda d: d["error_type"].map(chung.ten_loi),
                    viec=lambda d: d["error_type"].map(chung.cach_xu_ly),
                    _t=lambda d: (d["muc"] != "Chặn").astype(int))
            .sort_values(["_t", "so"], ascending=[True, False]))
    nhom = nhom.reset_index(drop=True)
    chon_nhom = st.dataframe(nhom.style.apply(lambda r: [MAU_NEN.get(r["muc"], "")] * len(r), axis=1), hide_index=True,
                 alt="Sự cố đang mở theo loại", column_order=["muc", "loai", "so", "noi", "viec"],
                 on_select="rerun", selection_mode="single-row", key="sc_nhom",
                 column_config={"muc": "Mức", "loai": "Sự cố", "so": "Số vi phạm", "noi": "Số bảng",
                                "viec": st.column_config.TextColumn("Việc cần làm", width="large")})
    if chon_nhom is not None and chon_nhom.selection.rows:
        g = nhom.iloc[chon_nhom.selection.rows[0]]
        loai_chon = g["error_type"]
        with st.container(border=True):
            st.markdown(f"**{g['loai']}** · {g['so']} {g['muc'].lower()} đang mở ở {g['noi']} bảng")
            st.markdown(f":material/build: {g['viec']}")
            if g["muc"] == "Chặn":
                st.caption("Lỗi chặn không chấp nhận rủi ro được: dữ liệu đang bị giữ lại, phải xử lý theo hướng dẫn trên.")
            elif not CO_QUYEN_GHI:
                st.caption(f"Vai trò {chung.ten_vai_tro()} không được chấp nhận rủi ro.")
            else:
                with st.form("sc_chap_nhan_nhom", border=False):
                    ly_do = st.text_input("Lý do chấp nhận rủi ro", key="sc_ly_do_nhom",
                                          placeholder="ví dụ: đã kiểm tra, đặc điểm thật của dữ liệu nguồn")
                    bam = st.form_submit_button(f"Chấp nhận rủi ro cho {g['so']} cảnh báo này",
                                                icon=":material/task_alt:")
                if bam:
                    _chap_nhan(dang_mo[(dang_mo["error_type"] == loai_chon) & (dang_mo["muc"] == "Cảnh báo")]["id"],
                               ly_do)

# ---------------------------------------------------------------------------
# Danh sách chi tiết
# ---------------------------------------------------------------------------
st.subheader("Danh sách", icon=":material/list:")
f1, f2, f3, f4 = st.columns([1.8, 1.1, 1.4, 1.4], vertical_alignment="bottom")
with f1:
    trang_thai = st.segmented_control("Trạng thái", ["Đang mở", "Đã chấp nhận", "Đã xử lý", "Tất cả"],
                                      default="Đang mở", required=True, key="sc_trang_thai")
with f2:
    muc = st.pills("Mức", ["Chặn", "Cảnh báo"], selection_mode="multi", default=["Chặn", "Cảnh báo"], key="sc_muc")
with f3:
    loai = st.selectbox("Loại sự cố", ["Tất cả"] + sorted(vp["loai"].unique()), key="sc_loai")
with f4:
    tim = st.text_input("Tìm bảng / lô / viện", placeholder="ví dụ: hospital_123", key="sc_tim")

loc = vp
if trang_thai == "Đang mở":
    loc = loc[loc["status"] == "OPEN"]
elif trang_thai == "Đã xử lý":
    loc = loc[loc["status"] == "RESOLVED"]
elif trang_thai == "Đã chấp nhận":
    loc = loc[loc["status"] == "ACKNOWLEDGED"]
loc = loc[loc["muc"].isin(muc or [])]
if loai != "Tất cả":
    loc = loc[loc["loai"] == loai]
if loai_chon:
    loc = loc[loc["error_type"] == loai_chon]
    st.caption(f":material/filter_alt: Đang lọc theo loại đã bấm ở trên: **{chung.ten_loi(loai_chon)}** "
               "(bấm lại dòng đó để bỏ lọc)")
if tim.strip():
    k = tim.strip().lower()
    loc = loc[loc["affected_table"].str.lower().str.contains(k, regex=False)
              | loc["batch"].str.lower().str.contains(k, regex=False)
              | loc["hospital"].str.lower().str.contains(k, regex=False)]
loc = (loc.assign(_t=(loc["muc"] != "Chặn").astype(int)).sort_values(["_t", "id"], ascending=[True, False])
       .drop(columns="_t"))

st.caption(f"{len(loc):,} vi phạm · lỗi chặn xếp trước")
if loc.empty:
    st.caption("Không có vi phạm nào theo bộ lọc.")
else:
    hien = loc.head(1000).assign(status=lambda d: d["status"].map(chung.TRANG_THAI_VI_PHAM)).reset_index(drop=True)
    chon = st.dataframe(hien.style.apply(lambda r: [MAU_NEN.get(r["muc"], "")] * len(r), axis=1), hide_index=True,
                 height=360, alt="Danh sách vi phạm", on_select="rerun", selection_mode="single-row", key="sc_ds",
                 column_order=["id", "muc", "loai", "affected_table", "batch", "affected_ai_table", "status",
                               "so_lan", "details", "timestamp", "error_type"],
                 column_config={"id": "#", "muc": "Mức", "loai": "Sự cố", "affected_table": "Bảng phát hiện",
                                "batch": "Lô", "affected_ai_table": "Bảng AI bị ảnh hưởng", "status": "Trạng thái",
                                "so_lan": st.column_config.NumberColumn(
                                    "Số lần gặp", help="Cùng vấn đề này đã được ghi nhận ở bao nhiêu lần chạy"),
                                "details": st.column_config.TextColumn("Chi tiết", width="large"),
                                "timestamp": "Thời gian", "error_type": "Mã lỗi"})

    dong = chon.selection.rows[0] if chon is not None and chon.selection.rows else 0
    if not (chon is not None and chon.selection.rows):
        st.caption(":material/touch_app: Đang xem dòng đầu tiên. Bấm một dòng khác trong bảng để xem chi tiết dòng đó.")
    v = loc.iloc[dong]
    with st.container(border=True):
        st.markdown(f"{chung.huy_hieu_muc_do(v['severity'])} :gray-badge[{chung.TRANG_THAI_VI_PHAM[v['status']]}] "
                    f"**{v['loai']}** :gray[({v['error_type']})]")
        st.markdown(v["details"])
        c1, c2 = st.columns(2)
        with c1:
            st.markdown(f"**Ở đâu:** {v['hospital']} · bảng `{v['affected_table']}`"
                        + (f" · lô `{v['batch']}`" if v["batch"] else ""))
            st.markdown("**Bảng AI-ready bị ảnh hưởng:** "
                        + (", ".join(f"`{b}`" for b in v["affected_ai_table"].split(",")) if v["affected_ai_table"]
                           else "không có"))
        with c2:
            st.markdown(f"**Việc cần làm:** {chung.cach_xu_ly(v['error_type'])}")
            st.markdown(f"**Ghi nhận:** {v['timestamp']}" + (f" · lần chạy `{v['run_id']}`" if v["run_id"] else ""))
            if v["resolution"]:
                st.markdown(f"**Đã xử lý:** {v['resolution']} ({v['resolved_at']})")
        with st.container(horizontal=True):
            chung.lien_ket("nguon_goc.py", "Cột này đi tới bảng AI nào?")
            chung.lien_ket("lich_su.py", "Lô này nằm trong lần chạy nào?")
        if v["status"] == "OPEN" and v["severity"] in ("WARNING", "INFO") and CO_QUYEN_GHI:
            with st.form("sc_chap_nhan_mot", border=False):
                c1, c2 = st.columns([4, 1.6], vertical_alignment="bottom")
                ly_do = c1.text_input("Lý do chấp nhận rủi ro", key="sc_ly_do_mot",
                                      placeholder="ví dụ: đặc điểm thật của quần thể bệnh nhân viện này")
                bam = c2.form_submit_button("Chấp nhận rủi ro", icon=":material/task_alt:", width="stretch")
            if bam:
                _chap_nhan([v["id"]], ly_do)

# ---------------------------------------------------------------------------
# Duyệt đổi tên cột: bệnh viện đổi tên hợp lệ -> không cần gửi lại dữ liệu
# ---------------------------------------------------------------------------
doi_ten = vp[(vp["error_type"] == "SCHEMA_COLUMN_RENAMED") & (vp["status"] == "OPEN")]
with st.expander(f"Duyệt đổi tên cột ({len(doi_ten)} đang chờ)", expanded=not doi_ten.empty,
                 icon=":material/drive_file_rename_outline:"):
    st.caption("Duyệt = xác nhận cột mới bệnh viện gửi chính là cột trong hợp đồng. Lần chạy sau pipeline tự đổi tên khi "
               "đọc, lô qua cổng và vi phạm chuyển sang Đã xử lý; bệnh viện không phải gửi lại.")
    if not chung.vai_tro().get("can_write"):
        st.info(f"Vai trò {chung.ten_vai_tro()} không được ghi dữ liệu nên không duyệt được thay đổi cấu trúc.",
                icon=":material/lock:")
    elif doi_ten.empty:
        st.caption("Không có đổi tên cột nào đang chờ duyệt.")
    else:
        lua_chon = {}
        for _, x in doi_ten.iterrows():
            khop = MAU_DOI_TEN.search(x["details"])
            if khop:
                lua_chon[f"#{x['id']} {x['affected_table']} ({x['batch']}): '{khop.group(2)}' = '{khop.group(1)}'"] = (
                    x["affected_table"], khop.group(2), khop.group(1))
        with st.form("duyet_doi_ten"):
            chon = st.selectbox("Đổi tên cần duyệt", list(lua_chon))
            ly_do = st.text_input("Lý do", "Bệnh viện đổi tên cột, nội dung không đổi")
            bam = st.form_submit_button("Duyệt đổi tên cột", type="primary", icon=":material/check:")
        if bam and chon:
            bang, cot_moi, cot_chuan = lua_chon[chon]
            try:
                ma_duyet = approve_rename(chung.nguoi_dung(), bang, cot_moi, cot_chuan, ly_do)
                st.success(f"Đã duyệt #{ma_duyet}: `{bang}.{cot_moi}` = `{cot_chuan}`. Chạy lại pipeline để lô qua cổng.",
                           icon=":material/check_circle:")
            except (AccessDenied, ValueError) as loi:
                st.error(f"Không duyệt được: {loi}")
    da_duyet = get_schema_approvals()
    if da_duyet:
        st.dataframe(pd.DataFrame(da_duyet), hide_index=True, alt="Các lần duyệt đổi tên cột",
                     column_order=["approved_at", "table_name", "source_column", "target_column", "approved_by", "reason"],
                     column_config={"approved_at": "Lúc duyệt", "table_name": "Bảng", "source_column": "Cột viện gửi",
                                    "target_column": "Cột hợp đồng", "approved_by": "Người duyệt", "reason": "Lý do"})

# ---------------------------------------------------------------------------
# Rủi ro đã chấp nhận: xem lại, bỏ chấp nhận khi cần
# ---------------------------------------------------------------------------
da_cn = pd.DataFrame(get_acknowledgements())
with st.expander(f"Rủi ro đã chấp nhận ({len(da_cn)})", icon=":material/task_alt:"):
    st.caption("Mỗi dòng là một vấn đề kỹ sư đã xem xét và chấp nhận. Bỏ chấp nhận thì lần chạy sau cảnh báo mở lại.")
    if da_cn.empty:
        st.caption("Chưa chấp nhận rủi ro cho cảnh báo nào.")
    else:
        da_cn["loai"] = da_cn["error_type"].map(chung.ten_loi)
        chon_cn = st.dataframe(da_cn, hide_index=True, on_select="rerun", selection_mode="single-row", key="sc_cn",
                               alt="Các rủi ro đã chấp nhận",
                               column_order=["acknowledged_at", "loai", "affected_table", "batch", "acknowledged_by",
                                             "reason", "so_lan_ghi_nhan"],
                               column_config={"acknowledged_at": "Lúc chấp nhận", "loai": "Sự cố",
                                              "affected_table": "Bảng", "batch": "Lô", "acknowledged_by": "Người chấp nhận",
                                              "reason": st.column_config.TextColumn("Lý do", width="large"),
                                              "so_lan_ghi_nhan": "Số lần gặp"})
        if CO_QUYEN_GHI and chon_cn is not None and chon_cn.selection.rows:
            a = da_cn.iloc[chon_cn.selection.rows[0]]
            if st.button(f"Bỏ chấp nhận #{a['id']} ({a['loai']})", icon=":material/undo:"):
                revoke_acknowledgement(chung.nguoi_dung(), int(a["id"]))
                st.session_state["sc_thong_bao"] = f"Đã bỏ chấp nhận #{a['id']}: lần chạy sau cảnh báo sẽ mở lại."
                st.rerun()

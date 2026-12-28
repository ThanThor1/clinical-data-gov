"""Sự cố & vi phạm: sự cố đang mở, nơi xảy ra, bảng AI-ready bị ảnh hưởng, cách xử lý và duyệt."""

import re

import pandas as pd
import streamlit as st

import chung
from governance_client.cong import (approve_code_version, approve_config_version, approve_rename, get_code_approvals,
                                    get_config_approvals, get_schema_approvals)
from governance_client.loi import AccessDenied
from governance_client.vi_pham import acknowledge_violations, get_acknowledgements, revoke_acknowledgement

# Mô tả vi phạm đổi tên cột (gates.py + schema_registry.py): "Cột 'admissionweight' bị đổi tên thành 'weight'"
MAU_DOI_TEN = re.compile(r"Cột '([^']+)' bị đổi tên thành '([^']+)'")
# Mô tả vi phạm lệch đầu ra (governance/pipeline_drift.py): code đổi (kể cả khi hợp đồng cũng đổi) hay chỉ hợp đồng đổi
CUM_CODE_DOI, CUM_HOP_DONG_DOI = "code pipeline đổi", "hợp đồng dữ liệu đổi"
TEN_LOAI_DUYET = {"code": "code", "hop_dong": "hợp đồng"}
MAU_MUC = {"Chặn": "Chặn", "Cảnh báo": "Cảnh báo"}
MUC_LOC = ["Chặn", "Cảnh báo", "Thông tin"]
NUT_TRANG_THAI = {"OPEN": "Đang mở", "ACKNOWLEDGED": "Đã chấp nhận", "RESOLVED": "Đã xử lý"}

chung.dau_trang("Sự cố & vi phạm", ":material/report:", "Các vấn đề cổng kiểm định phát hiện, nơi xảy ra và cách xử lý.",
                "**Chặn:** dữ liệu bị giữ lại, không lên tầng trên. Phải xử lý.\n\n"
                "**Cảnh báo:** dữ liệu vẫn đi tiếp, vấn đề được ghi lại. Kỹ sư có thể chấp nhận rủi ro.\n\n"
                "**Thông tin:** thay đổi được ghi lại để tra cứu, không cần xử lý.\n\n"
                "**Đã xử lý:** lô hoặc bảng đã qua cổng ở lần chạy sau.")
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


def _mo_bo_loc(trang_thai: str, muc: list) -> None:
    """Đổi bộ lọc tới nơi có sự cố, giữ loại đang chọn (gọi từ on_click nên sửa được trạng thái ô lọc)."""
    st.session_state.update(sc_trang_thai=trang_thai, sc_muc=muc, sc_tim="")


def _bao_bi_loc(cung_loai: pd.DataFrame) -> None:
    """Danh sách trống: nếu loại đang chọn có sự cố ở trạng thái / mức khác thì nói rõ ở đâu, kèm nút mở ra."""
    cung_loai = cung_loai[cung_loai["status"].isin(NUT_TRANG_THAI)]         # bỏ dòng đã được lần chạy sau ghi lại
    if cung_loai.empty:
        st.caption("Không có vi phạm nào theo bộ lọc.")
        return
    trang_thai = cung_loai["status"].map(NUT_TRANG_THAI)
    dem = cung_loai.groupby([trang_thai, "muc"]).size()
    st.info(", ".join(f"{so} sự cố ở trạng thái {tt}, mức {m}" for (tt, m), so in dem.items()) + ".",
            title="Loại này không có sự cố theo bộ lọc đang chọn", icon=":material/filter_alt:")
    st.button("Hiện các sự cố này", icon=":material/visibility:", on_click=_mo_bo_loc,
              args=(trang_thai.iloc[0] if trang_thai.nunique() == 1 else "Tất cả",
                    [m for m in MUC_LOC if m in set(cung_loai["muc"])]))


def _lech_theo_phien_ban(lech: pd.DataFrame) -> tuple[dict, list]:
    """
    Gom vi phạm lệch đầu ra theo phiên bản cần duyệt: ({(loại, phiên bản): [(vi phạm, lần chạy)]}, [mã vi phạm không
    tra được phiên bản]). Phiên bản lấy từ lần chạy đã ghi vi phạm (pipeline_runs), không tách từ mô tả.
    """
    lan_chay = {r["run_id"]: r for r in chung.lan_chay(limit=5000)} if len(lech) else {}
    nhom, khong_ro = {}, []
    for _, v in lech.iterrows():
        r = lan_chay.get(v["run_id"]) or {}
        loai = ("code" if CUM_CODE_DOI in v["details"] else "hop_dong" if CUM_HOP_DONG_DOI in v["details"] else None)
        phien_ban = r.get("code_version" if loai == "code" else "config_version")
        if loai and phien_ban:
            nhom.setdefault((loai, phien_ban), []).append((v, r))
        else:
            khong_ro.append(int(v["id"]))
    return nhom, khong_ro


def _duyet_phien_ban(loai: str, phien_ban: str, ly_do: str, da_xem: bool) -> None:
    """Gửi duyệt một phiên bản code / hợp đồng; thiếu lý do hoặc chưa tích đã xem thì không gửi."""
    if not ly_do.strip():
        st.error("Chưa gửi duyệt: phải ghi lý do.")
        return
    if not da_xem:
        st.error("Chưa gửi duyệt: phải xem hết các chỗ lệch rồi tích ô xác nhận.")
        return
    try:
        (approve_code_version if loai == "code" else approve_config_version)(chung.nguoi_dung(), phien_ban,
                                                                             ly_do.strip())
    except (AccessDenied, PermissionError, ValueError) as loi:
        st.error(f"Không duyệt được: {loi}")
        return
    st.session_state["sc_thong_bao"] = (
        f"Đã duyệt phiên bản {TEN_LOAI_DUYET[loai]} `{phien_ban}` (đã ghi sổ audit). "
        + ("Bộ lập lịch sẽ tự chạy lại; không bật lịch thì chạy lại pipeline bằng tay." if loai == "code"
           else "Vi phạm sẽ đóng ở lần chạy sau."))
    st.rerun()


vp = chung.vi_pham()
vp["muc"] = vp["severity"].map(lambda m: chung.MUC_DO.get(m, (m,))[0])
vp["loai"] = vp["error_type"].map(chung.ten_loi)
# Cùng một vấn đề (cùng chữ ký) được ghi nhận ở bao nhiêu lần chạy
vp["so_lan"] = vp.groupby(vp["signature"].where(vp["signature"] != "", vp["id"].astype(str)))["id"].transform("size")
dang_mo = vp[vp["status"] == "OPEN"]
da_xu_ly = vp[vp["status"] == "RESOLVED"]
thoi_gian = (pd.to_datetime(da_xu_ly["resolved_at"], errors="coerce")
             - pd.to_datetime(da_xu_ly["timestamp"], errors="coerce")).dropna()

so_chan, so_cb = int((dang_mo["muc"] == "Chặn").sum()), int((dang_mo["muc"] == "Cảnh báo").sum())
m1, m2, m3, m4 = st.columns(4)
chung.the_so(m1, "Đang chặn dữ liệu", so_chan, "Cần xử lý" if so_chan else "Không có")
chung.the_so(m2, "Cảnh báo đang mở", so_cb, "Nên xem lại" if so_cb else "Không có")
chung.the_so(m3, "Đã chấp nhận rủi ro", len(get_acknowledgements()), "Kỹ sư đã xem xét")
chung.the_so(m4, "Đã xử lý", len(da_xu_ly), f"Trung bình {thoi_gian.mean().total_seconds() / 60:.0f} phút" if len(thoi_gian)
             else "Chưa có")
so_doi_ten = int(((vp["error_type"] == "SCHEMA_COLUMN_RENAMED") & (vp["status"] == "OPEN")).sum())
if so_doi_ten:
    st.info(f"{so_doi_ten} lô bị chặn vì bệnh viện đổi tên cột. Nội dung cột không đổi thì duyệt ở tab "
            "**Duyệt đổi tên cột**, bệnh viện không phải gửi lại.", icon=":material/drive_file_rename_outline:")

doi_ten = vp[(vp["error_type"] == "SCHEMA_COLUMN_RENAMED") & (vp["status"] == "OPEN")]
da_cn = pd.DataFrame(get_acknowledgements())
lech_dau_ra, lech_khong_ro = _lech_theo_phien_ban(
    vp[(vp["error_type"] == "PIPELINE_OUTPUT_DRIFT") & (vp["status"] == "OPEN")])
da_duyet_pb = ([{**a, "loai": "code", "phien_ban": a["code_version"]} for a in get_code_approvals()]
               + [{**a, "loai": "hop_dong", "phien_ban": a["config_version"]} for a in get_config_approvals()])
khoa_da_duyet = {(a["loai"], a["phien_ban"]) for a in da_duyet_pb}

tab_ds, tab_duyet, tab_code, tab_cn = st.tabs([
    "Danh sách sự cố",
    f"Duyệt đổi tên cột ({len(doi_ten)})",
    f"Duyệt thay đổi code ({len(lech_dau_ra.keys() - khoa_da_duyet)})",
    f"Rủi ro đã chấp nhận ({len(da_cn)})",
])

with tab_ds:
    # -----------------------------------------------------------------------
    # Đang mở, gom theo loại: biết ngay phải làm gì
    # -----------------------------------------------------------------------
    chung.phan("Sự cố đang mở theo loại", "Bấm một dòng để xem cách xử lý và lọc danh sách bên dưới.")
    loai_chon = None
    if dang_mo.empty:
        st.markdown(":green[:material/check_circle:] Không có sự cố nào đang mở.")
    else:
        nhom = (dang_mo.groupby(["muc", "error_type"])
                .agg(so=("id", "size"), noi=("affected_table", "nunique")).reset_index()
                .assign(loai=lambda d: d["error_type"].map(chung.ten_loi),
                        viec=lambda d: d["error_type"].map(chung.cach_xu_ly),
                        _t=lambda d: (d["muc"] != "Chặn").astype(int))
                .sort_values(["_t", "so"], ascending=[True, False]))
        nhom = nhom.reset_index(drop=True)
        chon_nhom = st.dataframe(chung.to_mau_dong(nhom, "muc", MAU_MUC), hide_index=True,
                     alt="Sự cố đang mở theo loại", column_order=["muc", "loai", "so"],
                     on_select="rerun", selection_mode="single-row", key="sc_nhom",
                     column_config={"muc": "Mức", "loai": st.column_config.TextColumn("Sự cố", width="large"),
                                    "so": "Số lượng"})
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

    # -----------------------------------------------------------------------
    # Danh sách chi tiết + Khung chi tiết cạnh nhau (2 cột)
    # -----------------------------------------------------------------------
    chung.phan("Danh sách chi tiết", "Tìm đúng bảng, lô bị lỗi và xử lý từng sự cố.")
    f1, f2 = st.columns([3, 2], vertical_alignment="bottom")
    f3, f4 = st.columns([3, 2], vertical_alignment="bottom")
    with f1:
        trang_thai = st.segmented_control("Trạng thái", ["Đang mở", "Đã chấp nhận", "Đã xử lý", "Tất cả"],
                                          default="Đang mở", required=True, key="sc_trang_thai")
    with f2:
        muc = st.pills("Mức", MUC_LOC, selection_mode="multi", default=["Chặn", "Cảnh báo"], key="sc_muc")
    with f3:
        loai = st.selectbox("Loại sự cố", ["Tất cả"] + sorted(vp["loai"].unique()), key="sc_loai")
    with f4:
        tim = st.text_input("Tìm kiếm", placeholder="Tên bảng, lô hoặc viện", key="sc_tim")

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

    if not loc.empty:
        st.caption(f"{len(loc):,} vi phạm, lỗi chặn xếp trước. Bấm một dòng để xem chi tiết.")
    if loc.empty:
        _bao_bi_loc(vp[vp["loai"] == loai] if loai != "Tất cả" and not loai_chon else vp.iloc[0:0])
    else:
        col_bang, col_ct = st.columns([2, 1], gap="medium")
        with col_bang:
            hien = chung.doi_gio(loc.head(1000), "timestamp").assign(status=lambda d: d["status"].map(chung.TRANG_THAI_VI_PHAM)).reset_index(drop=True)
            chon = st.dataframe(chung.to_mau_dong(hien, "muc", MAU_MUC), hide_index=True,
                         alt="Danh sách vi phạm", on_select="rerun", selection_mode="single-row", key="sc_ds",
                         column_order=["muc", "loai", "affected_table", "timestamp"],
                         column_config={"id": "#", "muc": "Mức", "loai": "Sự cố", "affected_table": "Bảng",
                                        "batch": "Lô", "affected_ai_table": "Bảng AI bị ảnh hưởng", "status": "Trạng thái",
                                        "so_lan": st.column_config.NumberColumn(
                                            "Số lần gặp", help="Cùng vấn đề này đã được ghi nhận ở bao nhiêu lần chạy"),
                                        "details": st.column_config.TextColumn("Chi tiết", width="large"),
                                        "timestamp": st.column_config.DatetimeColumn("Thời gian", format="DD/MM HH:mm"), "error_type": "Mã lỗi"})
        with col_ct:
            dong = chon.selection.rows[0] if chon is not None and chon.selection.rows else 0
            v = loc.iloc[dong]
            with st.container(border=True):
                st.subheader(v["loai"], anchor=False)
                st.markdown(f"{chung.huy_hieu_muc_do(v['severity'])} :gray-badge[{chung.TRANG_THAI_VI_PHAM[v['status']]}]")
                st.markdown(chung.de_doc(v["details"]).replace("*", "\\*"))          # "raw_*" không thành chữ nghiêng
                st.markdown(f"**Nơi xảy ra**  \n{v['hospital']}, bảng {v['affected_table']}"
                            + (f"  \nLô {v['batch']}" if v["batch"] else ""))
                st.markdown(f"**Bảng AI-ready bị ảnh hưởng**  \n{(v['affected_ai_table'] or 'Không có').replace(',', ', ')}")
                st.markdown(f"**Cách xử lý**  \n{chung.cach_xu_ly(v['error_type'])}")
                st.caption(f"Mã lỗi: {v['error_type']} (#{v['id']})  \nGhi nhận: {chung.gio(v['timestamp'])}, "
                           f"đã gặp {v['so_lan']} lần" + (f"  \nLần chạy: {v['run_id']}" if v["run_id"] else ""))
                if v["resolution"]:
                    st.markdown(f"**Đã xử lý lúc {chung.gio(v['resolved_at'])}**  \n{v['resolution']}")
                with st.container(horizontal=True):
                    chung.lien_ket("nguon_goc.py", "Phân tích ảnh hưởng")
                    chung.lien_ket("lich_su.py", "Lịch sử của lô")
                if v["status"] == "OPEN" and v["severity"] in ("WARNING", "INFO") and CO_QUYEN_GHI:
                    with st.form("sc_chap_nhan_mot", border=False):
                        ly_do = st.text_input("Lý do chấp nhận rủi ro", key="sc_ly_do_mot",
                                              placeholder="ví dụ: đặc điểm thật của quần thể bệnh nhân viện này")
                        bam = st.form_submit_button("Chấp nhận rủi ro", icon=":material/task_alt:", width="stretch")
                    if bam:
                        _chap_nhan([v["id"]], ly_do)

with tab_duyet:
    st.markdown("Xác nhận cột mới chính là cột trong hợp đồng. Lần chạy sau, pipeline tự đổi tên và lô qua cổng.")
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
        st.dataframe(chung.doi_gio(pd.DataFrame(da_duyet), "approved_at"), hide_index=True, alt="Các lần duyệt đổi tên cột",
                     column_order=["approved_at", "table_name", "source_column", "target_column", "approved_by", "reason"],
                     column_config={"approved_at": chung.cot_gio("Lúc duyệt"), "table_name": "Bảng", "source_column": "Cột viện gửi",
                                    "target_column": "Cột hợp đồng", "approved_by": "Người duyệt", "reason": "Lý do"})

with tab_code:
    st.markdown("Chỉ duyệt khi thay đổi code hoặc hợp đồng là cố ý. Nếu kết quả lệch do lỗi thì sửa code.")
    if not CO_QUYEN_GHI:
        st.info(f"Vai trò {chung.ten_vai_tro()} không được ghi dữ liệu nên không duyệt được thay đổi code.",
                icon=":material/lock:")
    elif not lech_dau_ra and not lech_khong_ro:
        st.caption("Không có phiên bản code hay hợp đồng nào đang chờ duyệt.")
    else:
        for (loai_pb, phien_ban), cac_lech in lech_dau_ra.items():
            with st.container(border=True):
                st.markdown(f"**Phiên bản {TEN_LOAI_DUYET[loai_pb]}** `{phien_ban}` · {len(cac_lech)} chỗ lệch")
                for r in {r["run_id"]: r for _, r in cac_lech}.values():
                    st.markdown(f":material/schedule: Lần chạy {r['run_id']}, {chung.gio(r['started_at'])}")
                st.dataframe(pd.DataFrame([{"bang": v["affected_table"], "muc": v["muc"], "chi_tiet": v["details"]}
                                           for v, _ in cac_lech]),
                             hide_index=True, alt=f"Các chỗ lệch của phiên bản {phien_ban}",
                             column_config={"bang": "Bảng", "muc": "Mức",
                                            "chi_tiet": st.column_config.TextColumn("Chi tiết", width="large")})
                if (loai_pb, phien_ban) in khoa_da_duyet:
                    st.markdown(":green-badge[:material/check: Đã duyệt, chờ lần chạy sau]")
                    continue
                khoa = f"{loai_pb}_{phien_ban}"
                with st.form(f"sc_duyet_{khoa}", border=False):
                    ly_do = st.text_input("Lý do (bắt buộc)", key=f"sc_ly_do_{khoa}")
                    da_xem = st.checkbox("Tôi đã xem hết các chỗ lệch ở trên", key=f"sc_da_xem_{khoa}")
                    st.warning("Duyệt là cho qua phiên bản này với mọi bảng và mọi cột. Tầng AI-ready có thể chưa được so "
                               "vì lần chạy đã dừng trước đó.", icon=":material/warning:")
                    bam = st.form_submit_button(f"Duyệt phiên bản {TEN_LOAI_DUYET[loai_pb]}", type="primary",
                                                icon=":material/check:")
                if bam:
                    _duyet_phien_ban(loai_pb, phien_ban, ly_do, da_xem)
        if lech_khong_ro:
            st.caption("Không tra được phiên bản (không còn lần chạy tương ứng) của vi phạm "
                       + ", ".join(f"#{i}" for i in lech_khong_ro) + ": xem ở tab Danh sách sự cố.")
    if da_duyet_pb:
        st.dataframe(chung.doi_gio(pd.DataFrame(da_duyet_pb), "approved_at").assign(loai=lambda d: d["loai"].map(TEN_LOAI_DUYET))
                     .sort_values("approved_at", ascending=False),
                     hide_index=True, alt="Các lần duyệt phiên bản code / hợp đồng",
                     column_order=["approved_at", "loai", "phien_ban", "approved_by", "reason"],
                     column_config={"approved_at": chung.cot_gio("Lúc duyệt"), "loai": "Loại", "phien_ban": "Phiên bản",
                                    "approved_by": "Người duyệt", "reason": "Lý do"})

with tab_cn:
    st.markdown("Các cảnh báo kỹ sư đã chấp nhận. Chọn một dòng để bỏ chấp nhận; lần chạy sau cảnh báo sẽ mở lại.")
    if da_cn.empty:
        st.caption("Chưa chấp nhận rủi ro cho cảnh báo nào.")
    else:
        da_cn["loai"] = da_cn["error_type"].map(chung.ten_loi)
        chon_cn = st.dataframe(chung.doi_gio(da_cn, "acknowledged_at"), hide_index=True, on_select="rerun", selection_mode="single-row", key="sc_cn",
                               alt="Các rủi ro đã chấp nhận",
                               column_order=["acknowledged_at", "loai", "affected_table", "batch", "acknowledged_by",
                                             "reason", "so_lan_ghi_nhan"],
                               column_config={"acknowledged_at": chung.cot_gio("Lúc chấp nhận"), "loai": "Sự cố",
                                              "affected_table": "Bảng", "batch": "Lô", "acknowledged_by": "Người chấp nhận",
                                              "reason": st.column_config.TextColumn("Lý do", width="large"),
                                              "so_lan_ghi_nhan": "Số lần gặp"})
        if CO_QUYEN_GHI and chon_cn is not None and chon_cn.selection.rows:
            a = da_cn.iloc[chon_cn.selection.rows[0]]
            if st.button(f"Bỏ chấp nhận #{a['id']} ({a['loai']})", icon=":material/undo:"):
                revoke_acknowledgement(chung.nguoi_dung(), int(a["id"]))
                st.session_state["sc_thong_bao"] = f"Đã bỏ chấp nhận #{a['id']}: lần chạy sau cảnh báo sẽ mở lại."
                st.rerun()

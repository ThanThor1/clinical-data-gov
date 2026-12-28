"""Cấu hình: xem, sửa, kiểm tra, so sánh và khôi phục hợp đồng, sổ nguồn, phân quyền; quản lý tài khoản. (kỹ sư dữ liệu)

Mọi thao tác đi qua governance-api (config.*): API kiểm vai trò, kiểm tra nội dung như khi lưu, ghi phiên bản mới
kèm người sửa và lý do, ghi sổ audit. Mật khẩu băm không bao giờ về tới trình duyệt.
"""

import difflib

import pandas as pd
import streamlit as st

import chung
from governance_client import cau_hinh

chung.dau_trang("Cấu hình", ":material/tune:", "Hợp đồng dữ liệu, sổ đăng ký nguồn và phân quyền. Mỗi lần lưu tạo một phiên bản mới, khôi phục được.")

if chung.vai_tro().get("role") != "data_engineer":
    st.warning("Chỉ kỹ sư dữ liệu được xem và sửa cấu hình.", icon=":material/lock:")
    st.stop()

# Thông báo của lần lưu trước (đặt trước st.rerun)
for loai_tb, noi_dung in st.session_state.pop("_ch_thong_bao", []):
    getattr(st, loai_tb)(noi_dung, icon={"success": ":material/check_circle:", "info": ":material/info:",
                                          "warning": ":material/warning:"}.get(loai_tb))


def bao_sau_rerun(*thong_bao: tuple[str, str]) -> None:
    st.session_state["_ch_thong_bao"] = list(thong_bao)
    st.rerun()


def bao_ket_qua_luu(kq: dict, kind: str, ten: str) -> None:
    if kq["version"] is None:
        bao_sau_rerun(("info", f"{ten}: nội dung không khác bản hiện hành, không tạo phiên bản mới."))
    tb = [("success", f"Đã lưu {ten}: phiên bản mới v{kq['version']}.")]
    if kq.get("dung_lai"):
        tb.append(("info", "Hợp đồng đổi nên phiên bản cấu hình đổi: lần chạy pipeline sau sẽ dựng lại toàn bộ."))
    tb += [("warning", c) for c in kq.get("canh_bao") or []]
    bao_sau_rerun(*tb)


def so_sanh(cu: str, moi: str, ten_cu: str, ten_moi: str) -> None:
    """Các dòng thêm / bớt giữa hai nội dung."""
    dong = list(difflib.unified_diff(cu.splitlines(), moi.splitlines(), ten_cu, ten_moi, lineterm="", n=3))
    if not dong:
        st.caption("Hai bản giống hệt nhau.")
        return
    them = sum(1 for d in dong if d.startswith("+") and not d.startswith("+++"))
    bot = sum(1 for d in dong if d.startswith("-") and not d.startswith("---"))
    st.markdown(f":green-badge[+{them} dòng thêm] :red-badge[−{bot} dòng bớt]")
    st.code("\n".join(dong), language="diff")


def mo_ta_phien_ban(h: dict) -> str:
    return (f"v{h['version']} · {h['created_by']} · {chung.gio(h['created_at'])}" + (" · đã xóa" if h["deleted"] else "")
            + (f" · {h['note']}" if h.get("note") else ""))


ten_loai = {"contracts": "Hợp đồng", "sources": "Sổ nguồn", "policies": "Phân quyền"}
kind = st.segmented_control("Loại cấu hình", list(ten_loai), format_func=ten_loai.get, default="contracts",
                            key="ch_loai", required=True)

# ---------------------------------------------------------------------------
# Phân quyền: tài khoản bằng form, vai trò bằng YAML
# ---------------------------------------------------------------------------
if kind == "policies":
    phan = st.segmented_control("Phần", ["Người dùng", "Vai trò (YAML)"], default="Người dùng", key="ch_phan",
                                required=True, label_visibility="collapsed")
    if phan == "Người dùng":
        ds = cau_hinh.nguoi_dung()
        vai_tro = ds["vai_tro"]
        tk = pd.DataFrame(ds["tai_khoan"])
        st.dataframe(tk, hide_index=True, alt="Tài khoản và vai trò",
                     column_order=["ten", "ten_vai_tro", "vai_tro", "co_mat_khau"],
                     column_config={"ten": "Tài khoản", "ten_vai_tro": "Vai trò", "vai_tro": "Mã vai trò",
                                    "co_mat_khau": st.column_config.CheckboxColumn(
                                        "Có mật khẩu", help="Chưa có mật khẩu thì chưa đăng nhập dashboard được")})
        if ds["mau_ten"]:
            st.caption("Tài khoản theo mẫu tên (không liệt kê từng cái): "
                       + ", ".join(f"`{m}` → {vai_tro.get(v, v)}" for m, v in ds["mau_ten"].items()))
        cac_tk = [t["ten"] for t in ds["tai_khoan"]]

        c1, c2 = st.columns(2)
        with c1, st.container(border=True):
            chung.phan("Thêm tài khoản", "Cấp quyền truy cập cho người mới.")
            with st.form("ch_them", clear_on_submit=True, border=False):
                ten = st.text_input("Tên tài khoản", placeholder="ví dụ: engineer_binh")
                vt = st.selectbox("Vai trò", list(vai_tro), format_func=lambda v: f"{vai_tro[v]} ({v})")
                mk1 = st.text_input("Mật khẩu", type="password", help="Ít nhất 8 ký tự")
                mk2 = st.text_input("Nhập lại mật khẩu", type="password")
                ly_do = st.text_input("Lý do (không bắt buộc)")
                if st.form_submit_button("Thêm tài khoản", type="primary", icon=":material/person_add:"):
                    if mk1 != mk2:
                        st.error("Hai lần nhập mật khẩu không khớp.")
                    elif ten.strip().lower() in cac_tk:
                        st.error(f"Đã có tài khoản '{ten.strip().lower()}': đổi vai trò hoặc đặt lại mật khẩu ở bên "
                                 "cạnh.")
                    else:
                        try:
                            kq = cau_hinh.dat_nguoi_dung(ten, vt, mk1, ly_do)
                            bao_sau_rerun(("success", f"Đã thêm tài khoản {ten.strip().lower()} "
                                                      f"(phân quyền v{kq['version']})."))
                        except ValueError as loi:
                            st.error(str(loi))

        with c2, st.container(border=True):
            chung.phan("Đổi vai trò", "Thay đổi quyền của một tài khoản.")
            with st.form("ch_vai_tro", border=False):
                ten = st.selectbox("Tài khoản", cac_tk, key="ch_vt_tk")
                vt = st.selectbox("Vai trò mới", list(vai_tro), format_func=lambda v: f"{vai_tro[v]} ({v})",
                                  key="ch_vt_vt")
                ly_do = st.text_input("Lý do (không bắt buộc)", key="ch_vt_ld")
                if st.form_submit_button("Đổi vai trò", icon=":material/badge:"):
                    try:
                        kq = cau_hinh.dat_nguoi_dung(ten, vt, "", ly_do)
                        bao_sau_rerun(("success", f"{ten} giờ là {vai_tro[vt]} (phân quyền v{kq['version']})."
                                       if kq["version"] else f"{ten} vốn đã là {vai_tro[vt]}."))
                    except ValueError as loi:
                        st.error(str(loi))

        c3, c4 = st.columns(2)
        with c3, st.container(border=True):
            chung.phan("Đặt lại mật khẩu", "Dùng khi người dùng quên mật khẩu.")
            with st.form("ch_mat_khau", clear_on_submit=True, border=False):
                ten = st.selectbox("Tài khoản", cac_tk, key="ch_mk_tk")
                mk1 = st.text_input("Mật khẩu mới", type="password", help="Ít nhất 8 ký tự")
                mk2 = st.text_input("Nhập lại mật khẩu mới", type="password")
                if st.form_submit_button("Đặt lại mật khẩu", icon=":material/key:"):
                    if mk1 != mk2:
                        st.error("Hai lần nhập mật khẩu không khớp.")
                    else:
                        try:
                            kq = cau_hinh.dat_mat_khau(ten, mk1)
                            bao_sau_rerun(("success", f"Đã đặt mật khẩu mới cho {ten} "
                                                      f"(phân quyền v{kq['version']})."))
                        except ValueError as loi:
                            st.error(str(loi))

        with c4, st.container(border=True):
            chung.phan("Xóa tài khoản", "Thu hồi quyền truy cập của một người.")
            with st.form("ch_xoa", border=False):
                ten = st.selectbox("Tài khoản", [t for t in cac_tk if t != chung.nguoi_dung()], key="ch_xoa_tk")
                ly_do = st.text_input("Lý do (không bắt buộc)", key="ch_xoa_ld")
                chac = st.checkbox("Tôi chắc chắn muốn xóa tài khoản này")
                if st.form_submit_button("Xóa tài khoản", icon=":material/person_remove:"):
                    if not chac:
                        st.error("Đánh dấu ô xác nhận trước khi xóa.")
                    else:
                        try:
                            kq = cau_hinh.xoa_nguoi_dung(ten, ly_do)
                            bao_sau_rerun(("success", f"Đã xóa tài khoản {ten} (phân quyền v{kq['version']})."))
                        except ValueError as loi:
                            st.error(str(loi))
        st.caption("Mỗi thao tác trên lưu thành một phiên bản mới của policies.yaml, xem ở \"Vai trò (YAML)\" → "
                   "Lịch sử. Người đã đăng nhập giữ phiên tới khi token hết hạn (8 giờ); vai trò mới có hiệu lực ngay.")
        st.stop()

# ---------------------------------------------------------------------------
# Chọn tài liệu
# ---------------------------------------------------------------------------
MOI = "+ Tài liệu mới"
lich_su_loai = cau_hinh.lich_su(kind)
moi_nhat = {}
for h in lich_su_loai:                       # mới nhất trước
    moi_nhat.setdefault(h["name"], h)
cac_ten = sorted(moi_nhat)
if kind == "policies":
    ten = "policies.yaml"
else:
    lua_chon = cac_ten + [MOI]
    ten = st.selectbox("Tài liệu", lua_chon, key=f"ch_ten_{kind}",
                       format_func=lambda t: t + ("  (đã xóa)" if t in moi_nhat and moi_nhat[t]["deleted"] else ""))
    if ten == MOI:
        ten = st.text_input("Tên tài liệu mới", placeholder="ví dụ: raw_icu_notes.yaml", key=f"ch_ten_moi_{kind}")
        if not ten.strip():
            st.caption("Nhập tên tệp (kết thúc bằng .yaml) để bắt đầu soạn.")
            st.stop()
        ten = ten.strip()
        if ten in moi_nhat:
            st.error(f"Đã có tài liệu {ten}: chọn nó trong danh sách để sửa.")
            st.stop()

hien_hanh = cau_hinh.xem(kind, ten) if ten in moi_nhat else None
if hien_hanh:
    st.markdown(f":blue-badge[Phiên bản {hien_hanh['version']}] {hien_hanh['created_by']} sửa lúc "
                f"{chung.gio(hien_hanh['created_at'])}" + (f". Lý do: {hien_hanh['note']}" if hien_hanh.get("note") else ""))
    if hien_hanh["deleted"]:
        st.warning("Tài liệu này đang ở trạng thái đã xóa; lưu sẽ đưa nó trở lại.", icon=":material/delete:")
else:
    st.markdown(f"**{ten}** · :orange-badge[Chưa có phiên bản nào]")
noi_dung_goc = hien_hanh["content"] if hien_hanh else ""

viec = st.segmented_control("Việc", ["Sửa", "Lịch sử và so sánh"], default="Sửa", key="ch_viec", required=True,
                            label_visibility="collapsed")

# ---------------------------------------------------------------------------
# Sửa
# ---------------------------------------------------------------------------
if viec == "Sửa":
    if kind == "policies":
        st.caption("Mật khẩu không hiện ở đây và không sửa bằng YAML: dùng phần \"Người dùng\". Khi lưu, máy chủ giữ "
                   "nguyên các mật khẩu hiện có.")
    khoa_o = f"ch_o_{kind}_{ten}_{hien_hanh['version'] if hien_hanh else 0}"
    noi_dung = st.text_area("Nội dung YAML", value=noi_dung_goc, height=460, key=khoa_o)

    with st.container(horizontal=True, vertical_alignment="bottom"):
        bam_kiem_tra = st.button("Kiểm tra", icon=":material/fact_check:")
        bam_xem = st.button("Xem thay đổi", icon=":material/difference:", disabled=not hien_hanh)
        bam_hoan_tac = st.button("Bỏ thay đổi", icon=":material/undo:", disabled=noi_dung == noi_dung_goc)
    if bam_hoan_tac:
        st.session_state.pop(khoa_o, None)
        st.rerun()
    if bam_kiem_tra:
        kq = cau_hinh.kiem_tra(kind, ten, noi_dung)
        if not kq["hop_le"]:
            st.error(kq["loi"], title="Chưa lưu được", icon=":material/error:")
        elif kq["khong_doi"]:
            st.info("Hợp lệ, nhưng không khác bản hiện hành.", icon=":material/info:")
        else:
            st.success("Hợp lệ, lưu được.", icon=":material/check_circle:")
        for c in kq["canh_bao"]:
            st.warning(c, icon=":material/warning:")
    if bam_xem:
        so_sanh(noi_dung_goc, noi_dung, f"{ten} v{hien_hanh['version']} (hiện hành)", f"{ten} (đang sửa)")

    with st.form(f"ch_luu_{khoa_o}", border=True):
        ly_do = st.text_input("Lý do sửa", placeholder="ví dụ: nới ngưỡng thiếu giá trị của heart_rate lên 5%",
                              key=f"ch_ly_do_{khoa_o}")
        if kind == "contracts":
            st.caption("Lưu hợp đồng làm đổi phiên bản cấu hình: lần chạy pipeline sau sẽ dựng lại toàn bộ.")
        if st.form_submit_button("Lưu phiên bản mới", type="primary", icon=":material/save:"):
            if not ly_do.strip():
                st.error("Ghi lý do sửa trước khi lưu.")
            else:
                try:
                    bao_ket_qua_luu(cau_hinh.ghi(kind, ten, noi_dung, ly_do), kind, ten)
                except ValueError as loi:
                    st.error(str(loi), title="Chưa lưu được", icon=":material/error:")
    st.stop()

# ---------------------------------------------------------------------------
# Lịch sử, so sánh, khôi phục
# ---------------------------------------------------------------------------
cac_ban = [h for h in lich_su_loai if h["name"] == ten]
if not cac_ban:
    st.caption("Tài liệu chưa có phiên bản nào.")
    st.stop()
st.dataframe(chung.doi_gio(pd.DataFrame(cac_ban), "created_at"), hide_index=True, alt=f"Lịch sử phiên bản của {ten}",
             column_order=["version", "created_at", "created_by", "note", "deleted"],
             column_config={"version": st.column_config.NumberColumn("Phiên bản", format="v%d"),
                            "created_at": chung.cot_gio("Thời điểm"), "created_by": "Người sửa", "note": "Lý do",
                            "deleted": st.column_config.CheckboxColumn("Đã xóa")})

if len(cac_ban) >= 2:
    chung.phan("So sánh hai phiên bản", "Xem nội dung nào đã thay đổi.")
    so = [h["version"] for h in cac_ban]
    c1, c2 = st.columns(2)
    with c1:
        v_cu = st.selectbox("Bản cũ", so, index=1, format_func=lambda v: f"v{v}", key=f"ch_cu_{kind}_{ten}")
    with c2:
        v_moi = st.selectbox("Bản mới", so, index=0, format_func=lambda v: f"v{v}", key=f"ch_moi_{kind}_{ten}")
    so_sanh(cau_hinh.xem(kind, ten, v_cu)["content"], cau_hinh.xem(kind, ten, v_moi)["content"],
            f"{ten} v{v_cu}", f"{ten} v{v_moi}")

    chung.phan("Khôi phục bản cũ", "Quay lại nội dung trước khi sửa.")
    st.caption("Khôi phục không xóa lịch sử: nội dung bản cũ được lưu thành một phiên bản mới."
               + (" Mật khẩu không đổi theo bản cũ." if kind == "policies" else ""))
    with st.form(f"ch_khoi_phuc_{kind}_{ten}", border=True):
        v_kp = st.selectbox("Phiên bản", so[1:], format_func=lambda v: mo_ta_phien_ban(
            next(h for h in cac_ban if h["version"] == v)))
        ly_do = st.text_input("Lý do khôi phục", key=f"ch_ly_do_kp_{kind}_{ten}")
        if st.form_submit_button("Khôi phục thành phiên bản mới", icon=":material/restore:"):
            if not ly_do.strip():
                st.error("Ghi lý do khôi phục.")
            else:
                try:
                    cu = cau_hinh.xem(kind, ten, v_kp)["content"]
                    bao_ket_qua_luu(cau_hinh.ghi(kind, ten, cu, f"Khôi phục v{v_kp}: {ly_do.strip()}"), kind, ten)
                except ValueError as loi:
                    st.error(str(loi), title="Không khôi phục được", icon=":material/error:")
else:
    st.caption("Mới có một phiên bản: chưa có gì để so sánh hay khôi phục.")

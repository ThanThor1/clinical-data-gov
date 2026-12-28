"""Lịch sử tạo dữ liệu (provenance): phiên bản bảng, lô nguồn của từng phiên bản, kiểm tra checksum."""

import pandas as pd
import streamlit as st

import chung
from governance_client.provenance import (delta_history, format_trace, get_batches, get_dataset_versions,
                                          source_batches, trace_version, verify_version)
from governance_client.tiep_nhan import get_submissions

KET_QUA_LO = {"ACCEPTED": "Qua cổng", "BLOCKED": "Bị chặn", "SKIPPED": "Bỏ qua", "": "Chưa xử lý"}
SO_DONG_GUI = 500                    # số tệp gửi gần nhất hiện trong tab Đợt gửi
CO_QUYEN_GHI = bool(chung.vai_tro().get("can_write"))


def _bo_lo_rong(nut: dict) -> tuple[dict, int]:
    """(cây provenance không còn các lô 0 dòng, số lô đã bỏ). Chỉ để hiển thị, không đổi bản ghi provenance."""
    con_lai, so_bo = [], 0
    for con in nut["inputs"]:
        if "batch" not in con:
            con, bo = _bo_lo_rong(con)
            so_bo += bo
        elif con["batch"]["row_count"] == 0:
            so_bo += 1
            continue
        con_lai.append(con)
    return {**nut, "inputs": con_lai}, so_bo


def _ghi_chu_lo_rong(so_dong: pd.Series) -> None:
    """Giải thích các dòng có Số dòng = 0 trong bảng ngay phía trên."""
    if (so_lo := int((so_dong == 0).sum())):
        st.caption(f"{so_lo:,} tệp có 0 dòng: bệnh viện gửi tệp chỉ có dòng tiêu đề, không có số đo.")


MAU_KET_QUA = {"Bị chặn": "Chặn"}

chung.dau_trang("Lịch sử tạo dữ liệu (provenance)", ":material/history:", "Truy một phiên bản bảng về đúng các tệp nguồn và kiểm tra dữ liệu có bị sửa.",
                "Mỗi lần chạy, pipeline ghi lại từng lô nguồn (tệp, checksum SHA-256, số dòng, kết quả cổng) và từng "
                "phiên bản bảng đầu ra.\n\n**Kiểm tra checksum** tính lại mã băm của các tệp và so với mã đã ghi: khác "
                "nhau nghĩa là dữ liệu đã bị sửa ngoài pipeline.")

phien_ban = get_dataset_versions()
cac_lan = chung.lan_chay()
if not phien_ban:
    st.info("Chạy `python run_demo.py --reset` trước.", title="Chưa có phiên bản bảng nào", icon=":material/info:")
    st.stop()

cac_tab = st.tabs(["Phiên bản bảng", "Lần chạy và lô nguồn"]
                  + (["Đợt gửi của bệnh viện"] if CO_QUYEN_GHI else []))
tab_pb, tab_chay = cac_tab[:2]

with tab_pb:
    st.markdown("Chọn một phiên bản để xem nó được tạo từ đâu và xác nhận dữ liệu chưa bị sửa.")
    pb = pd.DataFrame(phien_ban)
    cac_bang = sorted(pb["table_name"].unique(), key=lambda b: (not b.startswith("ai_ready"), b))
    c1, c2 = st.columns([2, 3], vertical_alignment="bottom")
    with c1:
        bang = st.selectbox("Bảng", cac_bang, key="ls_bang")
    cua_bang = pb[pb["table_name"] == bang].reset_index(drop=True)
    with c2:
        i = st.selectbox("Phiên bản", range(len(cua_bang)), key="ls_pb",
                         format_func=lambda i: f"#{cua_bang.at[i, 'id']} · {chung.gio(cua_bang.at[i, 'created_at'])} · "
                                               f"{cua_bang.at[i, 'row_count']:,} dòng" + (" (mới nhất)" if i == 0 else ""))
    v = cua_bang.iloc[i]
    lo = source_batches(int(v["id"]))

    with st.container(border=True):
        st.subheader(f"{bang}, phiên bản #{v['id']}", anchor=False)
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Tạo lúc", pd.to_datetime(v["created_at"]).strftime("%d/%m %H:%M"), height="stretch",
                  help=str(v["created_at"]))
        m2.metric("Số dòng", f"{v['row_count']:,}", height="stretch")
        m3.metric("Lô nguồn", f"{len(lo):,}", height="stretch", help="Các file raw mà phiên bản này được tạo ra từ đó")
        m4.metric("Đơn vị gửi", len({b["hospital"] for b in lo}), height="stretch")
        st.caption(f"Mã lần chạy: {v['run_id']}  \nPhiên bản code: {v.get('code_version') or '–'}")
        if st.button("Kiểm tra checksum", type="primary", icon=":material/fact_check:"):
            kq = verify_version(int(v["id"]))
            if kq["ok"]:
                st.success(f"Toàn bộ {kq['da_kiem']} file khớp checksum đã ghi: dữ liệu không bị sửa sau khi tạo.",
                           icon=":material/verified:")
            else:
                st.error("\n".join(f"- {x}" for x in kq["van_de"]), title="Có file không còn khớp provenance",
                         icon=":material/gpp_bad:")

        with st.expander("Cây nguồn gốc", icon=":material/account_tree:"):
            goc = trace_version(int(v["id"]))
            gon, so_rong = _bo_lo_rong(goc)
            hien_rong = False
            if so_rong:
                hien_rong = st.toggle("Hiện lô 0 dòng", key="ls_lo_rong")
                st.caption(f"{so_rong:,} lô 0 dòng" + (" đang hiện" if hien_rong else " đang ẩn")
                           + ": bệnh viện gửi tệp chỉ có dòng tiêu đề, không có số đo.")
            cay = format_trace(goc if hien_rong else gon)
            if len(cay) > 80:
                cay = cay[:80] + [f"... (còn {len(cay) - 80} dòng)"]
            st.code("\n".join(cay), language=None)
        lich_su_delta = delta_history(v["file_path"])
        if lich_su_delta:
            with st.expander("Lịch sử phiên bản Delta Lake", icon=":material/restore:"):
                ls = chung.doi_gio(pd.DataFrame(lich_su_delta), "timestamp")
                st.dataframe(ls[[c for c in ("version", "timestamp", "operation", "engineInfo") if c in ls.columns]],
                             hide_index=True, alt="Lịch sử phiên bản Delta",
                             column_config={"version": "Phiên bản", "timestamp": chung.cot_gio("Lúc ghi"), "operation": "Thao tác",
                                            "engineInfo": "Công cụ"})

with tab_chay:
    st.markdown("Xem lại các lần pipeline đã chạy và kết quả của từng lô.")
    runs = pd.DataFrame(cac_lan)
    m1, m2, m3 = st.columns(3)
    so_ok, so_loi = int((runs["status"] == "SUCCESS").sum()), int(runs["status"].isin(["PARTIAL", "BLOCKED", "FAILED"]).sum())
    chung.the_so(m1, "Số lần chạy", len(runs), f"Gần nhất: {chung.gio(runs['started_at'].iloc[0])}" if len(runs) else "–")
    chung.the_so(m2, "Thành công", so_ok, "Mọi lô và bảng qua cổng")
    chung.the_so(m3, "Có dữ liệu bị chặn", so_loi, "Một phần hoặc toàn bộ")
    st.dataframe(chung.doi_gio(runs, "started_at").assign(
                     status=runs["status"].map(lambda s: chung.TRANG_THAI_LAN_CHAY.get(s, s))), hide_index=True,
                 height=240, alt="Các lần chạy pipeline",
                 column_order=["started_at", "status", "note", "actor", "run_id"],
                 column_config={"started_at": chung.cot_gio("Bắt đầu"), "status": "Kết quả", "note": st.column_config.TextColumn(
                     "Mô tả", width="large"), "actor": "Tài khoản", "code_version": "Phiên bản code", "run_id": "Mã lần chạy"})

    chung.phan("Các lô của một lần chạy", "Tìm lô nào qua cổng, lô nào bị chặn.")
    run = st.selectbox("Lần chạy", list(runs["run_id"]), key="ls_run",
                       format_func=lambda r: f"{chung.gio(runs.set_index('run_id').at[r, 'started_at'])} · "
                                             f"{runs.set_index('run_id').at[r, 'note']}")
    lo_run = pd.DataFrame(get_batches(run))
    if lo_run.empty:
        st.caption("Lần chạy này không đọc lô dữ liệu raw nào (ví dụ chỉ tạo tầng AI-ready).")
    else:
        dem = lo_run["status"].value_counts()
        st.markdown(f"{len(lo_run):,} lô · qua cổng {dem.get('ACCEPTED', 0):,} · bị chặn {dem.get('BLOCKED', 0):,} · "
                    f"bỏ qua {dem.get('SKIPPED', 0):,} (cùng đợt với lô bị chặn)")
        lo_run["status"] = lo_run["status"].map(KET_QUA_LO)
        lo_run["checksum"] = lo_run["checksum"].str[:16] + "…"
        st.dataframe(chung.to_mau_dong(lo_run, "status", MAU_KET_QUA),
                     hide_index=True, height=300, alt="Các lô dữ liệu của lần chạy",
                     column_order=["status", "table_name", "batch", "row_count", "contract", "mapping", "checksum",
                                   "source_file"],
                     column_config={"table_name": "Bảng", "batch": "Đợt gửi", "status": "Kết quả", "row_count": "Số dòng",
                                    "schema_version": "Cấu trúc", "contract": "Hợp đồng", "mapping": "Đổi tên đã duyệt",
                                    "checksum": "SHA-256", "source_file": "File nguồn"})
        _ghi_chu_lo_rong(lo_run["row_count"])

if CO_QUYEN_GHI:
    with cac_tab[2]:
        st.markdown("Kiểm tra tệp của một bệnh viện đã được nhận và qua kiểm định chưa.",
                    help="Kết quả gắn với đúng nội dung đã gửi. Tệp bị bản gửi sau thay thế trước khi pipeline chạy thì "
                         "vẫn là Chưa xử lý.")
        cac_vien = sorted({b.rsplit("_hospital_", 1)[1] for b, tang in chung.bang_tang().items()
                           if tang == "raw" and "_hospital_" in b})
        vien = st.selectbox("Bệnh viện", ["Tất cả"] + cac_vien, key="ls_gui_vien", width=300)
        gui = pd.DataFrame(get_submissions(limit=SO_DONG_GUI, hospital=None if vien == "Tất cả" else vien))
        if gui.empty:
            st.caption("Chưa có tệp nào được gửi.")
        else:
            gui["ket_qua"] = gui["ket_qua"].map(KET_QUA_LO)
            gui["resubmission"] = gui["resubmission"].astype(bool)
            dem = gui["ket_qua"].value_counts()
            st.caption(f"{len(gui):,} tệp" + (" gần nhất" if len(gui) == SO_DONG_GUI else "") + " · "
                       + " · ".join(f"{ten.lower()} {dem.get(ten, 0):,}" for ten in KET_QUA_LO.values()))
            st.dataframe(chung.to_mau_dong(chung.doi_gio(gui, "submitted_at"), "ket_qua", MAU_KET_QUA), hide_index=True, height=400,
                         alt="Các tệp bệnh viện đã gửi",
                         column_order=["submitted_at", "hospital", "batch", "table_name", "row_count", "submitted_by",
                                       "resubmission", "ket_qua"],
                         column_config={"submitted_at": chung.cot_gio("Lúc gửi"), "hospital": "Bệnh viện", "batch": "Đợt",
                                        "table_name": "Bảng", "row_count": "Số dòng", "submitted_by": "Người gửi",
                                        "resubmission": "Gửi lại", "ket_qua": "Kết quả"})
            _ghi_chu_lo_rong(gui["row_count"])

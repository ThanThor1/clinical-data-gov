"""Lịch sử tạo dữ liệu (provenance): bảng được tạo khi nào, từ những lô nào, có còn nguyên vẹn không?"""

import pandas as pd
import streamlit as st

import chung
import lake
from catalog_access.data_access import from_catalog_path, is_delta_table
from governance.provenance import (format_trace, get_batches, get_dataset_versions, source_batches, trace_version,
                                   verify_version)

st.title("Lịch sử tạo dữ liệu (provenance)", icon=":material/history:")
st.caption("Mỗi lần chạy pipeline ghi lại từng lô nguồn (file, checksum SHA-256, số dòng, kết quả cổng) và từng phiên "
           "bản bảng đầu ra. Nhờ đó truy được một bảng về đúng các file đã tạo ra nó và phát hiện sửa đổi ngoài pipeline.")

phien_ban = get_dataset_versions()
cac_lan = chung.lan_chay()
if not phien_ban:
    st.info("Chạy `python run_demo.py --reset` trước.", title="Chưa có phiên bản bảng nào", icon=":material/info:")
    st.stop()

tab_pb, tab_chay = st.tabs([":material/inventory_2: Nguồn gốc & Checksum phiên bản",
                            ":material/schedule: Các lần chạy & Lô nguồn"])

with tab_pb:
    pb = pd.DataFrame(phien_ban)
    cac_bang = sorted(pb["table_name"].unique(), key=lambda b: (not b.startswith("ai_ready"), b))
    c1, c2 = st.columns([2, 3], vertical_alignment="bottom")
    with c1:
        bang = st.selectbox("Bảng", cac_bang, key="ls_bang")
    cua_bang = pb[pb["table_name"] == bang].reset_index(drop=True)
    with c2:
        i = st.selectbox("Phiên bản", range(len(cua_bang)), key="ls_pb",
                         format_func=lambda i: f"#{cua_bang.at[i, 'id']} · {cua_bang.at[i, 'created_at']} · "
                                               f"{cua_bang.at[i, 'row_count']:,} dòng" + (" (mới nhất)" if i == 0 else ""))
    v = cua_bang.iloc[i]
    lo = source_batches(int(v["id"]))

    with st.container(border=True):
        st.subheader(f"{bang} · phiên bản #{v['id']}", icon=":material/inventory_2:")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Tạo lúc", pd.to_datetime(v["created_at"]).strftime("%d/%m %H:%M"), height="stretch",
                  help=str(v["created_at"]))
        m2.metric("Số dòng", f"{v['row_count']:,}", height="stretch")
        m3.metric("Lô nguồn", f"{len(lo):,}", height="stretch", help="Các file raw mà phiên bản này được tạo ra từ đó")
        m4.metric("Bệnh viện / nguồn gửi", len({b["hospital"] for b in lo}), height="stretch")
        st.caption(f"Lần chạy {v['run_id']} · phiên bản code {v.get('code_version') or '–'}")
        if st.button("Kiểm tra checksum của phiên bản và mọi file nguồn", type="primary", icon=":material/fact_check:"):
            kq = verify_version(int(v["id"]))
            if kq["ok"]:
                st.success(f"Toàn bộ {kq['da_kiem']} file khớp checksum đã ghi: dữ liệu không bị sửa sau khi tạo.",
                           icon=":material/verified:")
            else:
                st.error("\n".join(f"- {x}" for x in kq["van_de"]), title="Có file không còn khớp provenance",
                         icon=":material/gpp_bad:")

        with st.expander("Cây nguồn gốc", icon=":material/account_tree:"):
            cay = format_trace(trace_version(int(v["id"])))
            if len(cay) > 80:
                cay = cay[:80] + [f"... (còn {len(cay) - 80} dòng)"]
            st.code("\n".join(cay), language=None)
        duong_dan = from_catalog_path(v["file_path"])
        if is_delta_table(duong_dan):
            with st.expander("Lịch sử phiên bản Delta Lake (time travel)", icon=":material/restore:"):
                ls = pd.DataFrame(lake.delta_table(duong_dan).history())
                if "timestamp" in ls.columns:
                    ls["timestamp"] = pd.to_datetime(ls["timestamp"], unit="ms")
                st.dataframe(ls[[c for c in ("version", "timestamp", "operation", "engineInfo") if c in ls.columns]].head(20),
                             hide_index=True, alt="Lịch sử phiên bản Delta",
                             column_config={"version": "Phiên bản", "timestamp": "Lúc ghi", "operation": "Thao tác",
                                            "engineInfo": "Công cụ"})

with tab_chay:
    runs = pd.DataFrame(cac_lan)
    m1, m2, m3 = st.columns(3)
    m1.metric("Số lần chạy", len(runs), border=True, height="stretch")
    m2.metric("Thành công", int((runs["status"] == "SUCCESS").sum()), border=True, height="stretch")
    m3.metric("Có lô / bảng bị chặn", int(runs["status"].isin(["PARTIAL", "BLOCKED", "FAILED"]).sum()), border=True,
              height="stretch")
    st.dataframe(runs.assign(status=runs["status"].map(lambda s: chung.TRANG_THAI_LAN_CHAY.get(s, s))), hide_index=True,
                 height=240, alt="Các lần chạy pipeline",
                 column_order=["started_at", "status", "note", "actor", "code_version", "run_id"],
                 column_config={"started_at": "Bắt đầu", "status": "Kết quả", "note": st.column_config.TextColumn(
                     "Mô tả", width="large"), "actor": "Tài khoản", "code_version": "Phiên bản code", "run_id": "Mã lần chạy"})

    run = st.selectbox("Xem các lô của lần chạy", list(runs["run_id"]), key="ls_run",
                       format_func=lambda r: f"{r} · {runs.set_index('run_id').at[r, 'note']}")
    lo_run = pd.DataFrame(get_batches(run))
    if lo_run.empty:
        st.caption("Lần chạy này không đọc lô dữ liệu raw nào (ví dụ chỉ tạo tầng AI-ready).")
    else:
        dem = lo_run["status"].value_counts()
        st.caption(f"{len(lo_run):,} lô · qua cổng {dem.get('ACCEPTED', 0):,} · bị chặn {dem.get('BLOCKED', 0):,} · "
                   f"bỏ qua {dem.get('SKIPPED', 0):,} (cùng đợt với lô bị chặn)")
        lo_run["status"] = lo_run["status"].map({"ACCEPTED": "Qua cổng", "BLOCKED": "Bị chặn", "SKIPPED": "Bỏ qua"})
        lo_run["checksum"] = lo_run["checksum"].str[:16] + "…"
        st.dataframe(lo_run.style.apply(lambda r: ["background-color: rgba(239, 68, 68, 0.12)" if r["status"] == "Bị chặn"
                                                   else ""] * len(r), axis=1),
                     hide_index=True, height=300, alt="Các lô dữ liệu của lần chạy",
                     column_order=["table_name", "batch", "status", "row_count", "schema_version", "contract", "mapping",
                                   "checksum", "source_file"],
                     column_config={"table_name": "Bảng", "batch": "Đợt gửi", "status": "Kết quả", "row_count": "Số dòng",
                                    "schema_version": "Cấu trúc", "contract": "Hợp đồng", "mapping": "Đổi tên đã duyệt",
                                    "checksum": "SHA-256", "source_file": "File nguồn"})

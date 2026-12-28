"""Nguồn gốc (lineage): truy ngược nguồn của một biến AI-ready, phân tích ảnh hưởng của một cột nguồn."""

import networkx as nx
import streamlit as st

import chung
import pandas as pd

from governance_client.lineage import build_graph, get_affected_ai_tables, get_impact_paths, get_lineage_edges

chung.dau_trang(
    "Nguồn gốc dữ liệu (lineage)", ":material/account_tree:", "Đường đi của từng cột từ tệp của bệnh viện tới bảng AI-ready.",
    "Mỗi mũi tên là một bước biến đổi. Các bước giữa ba tầng do Spark tự ghi khi chạy (OpenLineage), nên sửa code "
    "biến đổi thì sơ đồ đổi theo.\n\n"
    "**Phụ thuộc gián tiếp:** cột chỉ dùng để lọc, nối hoặc gom nhóm, không tạo ra giá trị của biến.\n\n"
    "**Mã lượt nằm ICU:** là khóa ghép ba bảng raw. OpenLineage ghi khóa này là nguồn trực tiếp của mọi cột; trang này "
    "xếp vào phụ thuộc gián tiếp cho dễ đọc. Phân tích ảnh hưởng vẫn tính theo bản ghi gốc nên có thể báo rộng hơn thực tế.")

canh = pd.DataFrame(get_lineage_edges(),
                    columns=["source_table", "source_column", "target_table", "target_column", "transformation",
                             "kind", "origin"])
canh = chung.khoa_noi_la_gian_tiep(canh)
NGUON_GOC_CANH = {"openlineage": "Spark tự ghi", "source_registry": "Sổ đăng ký nguồn",
                  "manual": "Viết tay (dự phòng)"}
LOAI_CANH = {"direct": "Trực tiếp", "indirect": "Gián tiếp (lọc, nối, gom nhóm)"}
if canh.empty:
    st.info("Chạy `python run_demo.py --reset` để ghi lineage.", title="Chưa có lineage", icon=":material/info:")
    st.stop()
so_vien = canh["source_table"].str.extract(r"_hospital_(.+)$")[0].nunique()
do_thi = build_graph()
nx.set_edge_attributes(do_thi, {(f"{r.source_table}.{r.source_column}", f"{r.target_table}.{r.target_column}"): r.kind
                                for r in canh.itertuples()}, "edge_kind")
tang_catalog = chung.bang_tang()

tab_bien, tab_tac_dong, tab_tong, tab_bang = st.tabs(
    ["Truy ngược nguồn gốc", "Phân tích ảnh hưởng", "Sơ đồ tổng thể", "Bảng ánh xạ cột"])

with tab_bien:
    st.markdown("Chọn một biến để xem nó được tính từ cột nào của dữ liệu gốc.")
    cot_ai = sorted(n for n, d in do_thi.nodes(data=True)
                    if d.get("kind") == "column" and chung.tang_cua_bang(d["table"], tang_catalog) == "ai_ready")
    if not cot_ai:
        st.caption("Chưa có biến AI-ready nào trong lineage.")
    else:
        bang_ai = sorted({c.split(".")[0] for c in cot_ai}, reverse=True)
        c1, c2, c3 = st.columns([3.2, 2, 1.8], vertical_alignment="bottom")
        with c1:
            bang = st.segmented_control("Bảng AI-ready", bang_ai, default=bang_ai[0], required=True, key="ng_bang")
        with c2:
            cac_cot = [c.split(".", 1)[1] for c in cot_ai if c.startswith(bang + ".")]
            cot = st.selectbox("Biến", cac_cot, index=cac_cot.index("glucose_mean") if "glucose_mean" in cac_cot else 0,
                               key="ng_cot")
        with c3:
            gian_tiep = st.toggle("Phụ thuộc gián tiếp", key="ng_gian_tiep",
                                  help="Kèm cột dùng để lọc, nối, gom nhóm (ví dụ mã lượt nằm ICU dùng để ghép bảng). "
                                       "Mặc định chỉ hiện cột mà giá trị của biến được tính ra từ đó.")
        dich = f"{bang}.{cot}"
        do_thi_xem = do_thi if gian_tiep else nx.subgraph_view(
            do_thi, filter_edge=lambda a, b: do_thi.edges[a, b].get("edge_kind", "direct") == "direct"
            or do_thi.nodes[a].get("kind") == "table")
        tien_boi = nx.ancestors(do_thi_xem, dich) | {dich}
        con = do_thi_xem.subgraph(n for n in tien_boi if do_thi.nodes[n].get("kind") == "column")
        canh_gop = {(chung.gop_vien(do_thi.nodes[a]["table"]) + "." + do_thi.nodes[a]["column"],
                     chung.gop_vien(do_thi.nodes[b]["table"]) + "." + do_thi.nodes[b]["column"]) for a, b in con.edges()}
        # Nhiều tham số gốc của cùng một nguồn cùng đổ vào một cột (ví dụ mọi xét nghiệm của Challenge 2012 -> labresult):
        # gộp thành một nút cho dễ đọc, liệt kê tham số trong bảng bên dưới
        theo_dich: dict = {}
        for a, b in canh_gop:
            if a.startswith("nguon_"):
                theo_dich.setdefault((a.split(".")[0], b), []).append(a)
        for (bang_goc, b), cac_nut in theo_dich.items():
            if len(cac_nut) > 3:
                canh_gop -= {(a, b) for a in cac_nut}
                canh_gop.add((f"{bang_goc}.({len(cac_nut)} tham số)", b))
        if not canh_gop:
            st.caption("Biến này không có cạnh lineage nào.")
        else:
            st.graphviz_chart(chung.so_do_dot(list(canh_gop), lambda n: n.replace(".", "\\n", 1),
                                              lambda n: chung.tang_cua_bang(n.rsplit(".", 1)[0], tang_catalog), noi_bat=(dich,)),
                              alt=f"Sơ đồ nguồn gốc của {dich}")
            buoc = canh[canh.apply(lambda r: f"{r.target_table}.{r.target_column}" in tien_boi
                                   and f"{r.source_table}.{r.source_column}" in tien_boi
                                   and (gian_tiep or r.kind == "direct"), axis=1)]
            buoc = buoc.assign(source_table=buoc["source_table"].map(chung.gop_vien),
                               target_table=buoc["target_table"].map(chung.gop_vien)).drop_duplicates(
                ["source_table", "source_column", "target_table", "target_column"])
            chung.phan("Các chặng đi qua", "Cột nguồn và cột đích ở từng chặng.")
            buoc = buoc.assign(origin=buoc["origin"].map(NGUON_GOC_CANH), kind=buoc["kind"].map(LOAI_CANH)).drop(
                columns=["transformation"] if gian_tiep else ["transformation", "kind"])
            st.dataframe(buoc, hide_index=True, alt="Các chặng đi qua",
                         column_config={"source_table": "Bảng nguồn", "source_column": "Cột nguồn", "target_table": "Bảng đích",
                                        "target_column": "Cột đích", "kind": "Loại", "origin": "Ghi bởi"})
            st.caption(f"Dấu * gộp {so_vien} đơn vị gửi có cùng loại bảng.")

with tab_tac_dong:
    st.markdown("Chọn một cột nguồn để xem các bảng AI-ready bị ảnh hưởng khi cột đó hỏng.")
    bang_nguon = sorted(canh["source_table"].unique())
    mac_dinh = next((b for b in ("raw_patient_hospital_123", "raw_patient_hospital_B") if b in bang_nguon), bang_nguon[0])
    c1, c2 = st.columns(2)
    with c1:
        bang_chon = st.selectbox("Bảng nguồn", bang_nguon, index=bang_nguon.index(mac_dinh), key="ng_bang_nguon")
    with c2:
        cot_chon = st.selectbox("Cột nguồn", ["(cả bảng)"] + sorted(canh[canh["source_table"] == bang_chon]["source_column"]
                                                              .unique()), key="ng_cot_nguon")
    cot = None if cot_chon == "(cả bảng)" else cot_chon
    anh_huong = get_affected_ai_tables(bang_chon, cot)
    if anh_huong:
        st.warning(", ".join(anh_huong), title="Bảng AI-ready bị ảnh hưởng", icon=":material/warning:")
        duong_di = get_impact_paths(bang_chon, cot)
        chung.phan("Đường ảnh hưởng", "Các bảng mà lỗi có thể đi qua.")
        st.code("\n".join(duong_di[:60]).replace("->", "→"), language=None, height=360 if len(duong_di) > 14 else "content")
        if len(duong_di) > 60:
            st.caption(f"Hiện 60 / {len(duong_di):,} đường đi (tính cả phụ thuộc gián tiếp qua cột dùng để lọc, nối).")
    else:
        st.success("Không có bảng AI-ready nào dùng cột này.", icon=":material/check_circle:")

with tab_tong:
    st.markdown("Nhìn toàn cảnh quan hệ giữa các bảng trong hệ thống.")
    tong = [(chung.gop_vien(r.source_table), chung.gop_vien(r.target_table)) for r in canh.itertuples()]
    st.graphviz_chart(chung.so_do_dot(tong, lambda n: n.replace("_hospital_*", f"_hospital_*\\n({so_vien} viện)")),
                      alt="Sơ đồ lineage mức bảng")
    st.caption(f"Bảng raw của {so_vien} đơn vị gửi được gộp thành một ô cho mỗi loại bảng.")

with tab_bang:
    st.markdown("Tra cứu mọi ánh xạ cột giữa các tầng.")
    dem = canh["origin"].map(NGUON_GOC_CANH).value_counts()
    st.markdown(f"{len(canh):,} ánh xạ cột: " + ", ".join(f"{so:,} {ten.lower()}" for ten, so in dem.items()))
    st.dataframe(canh.assign(kind=canh["kind"].map(LOAI_CANH), origin=canh["origin"].map(NGUON_GOC_CANH)).drop(
                     columns="transformation"),
                 hide_index=True, alt="Toàn bộ ánh xạ cột",
                 column_config={"source_table": "Bảng nguồn", "source_column": "Cột nguồn", "target_table": "Bảng đích",
                                "target_column": "Cột đích", "kind": "Loại",
                                "origin": "Ghi bởi"})

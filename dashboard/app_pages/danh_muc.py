"""Danh mục dữ liệu: có những bảng nào, ở đâu, của ai, theo hợp đồng nào, cột nào nhạy cảm?"""

import json

import pandas as pd
import streamlit as st

import chung
from catalog_access.catalog import get_dataset, list_datasets
from governance.schema_registry import get_schema_history

st.title("Danh mục dữ liệu", icon=":material/menu_book:")
st.caption("Mọi bảng qua ba tầng: Raw (bản gốc mỗi viện gửi), Standardized (đã chuẩn hóa, gộp các viện), "
           "AI-ready (đã giả danh, qua kiểm định, dùng cho AI). Chọn một dòng để xem chi tiết.")

chung.huong_dan("Gõ tên bảng / mã viện hoặc chọn **tầng**", "**Bấm vào một dòng** trong bảng",
                "Xem **từ điển cột** bên dưới: ý nghĩa, khoảng hợp lý, cột nhạy cảm")

ds = list_datasets(as_df=True)
if ds.empty:
    st.info("Chạy `python run_demo.py --reset` để nạp dữ liệu.", title="Danh mục đang trống", icon=":material/info:")
    st.stop()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Tổng số bảng", f"{len(ds):,}", border=True, height="stretch")
c2.metric("Raw", f"{int((ds['tier'] == 'raw').sum()):,}", border=True, height="stretch",
          help=f"Theo từng bệnh viện, từ {ds['source_system'].replace('', pd.NA).nunique()} hệ thống nguồn")
c3.metric("Standardized", int((ds["tier"] == "standardized").sum()), border=True, height="stretch")
c4.metric("AI-ready", int((ds["tier"] == "ai_ready").sum()), border=True, height="stretch")

f1, f2, f3 = st.columns([2, 2, 1.2], vertical_alignment="bottom")
with f1:
    tim = st.text_input("Tìm bảng", placeholder="tên bảng hoặc mã viện, ví dụ: patient, 146", key="dm_tim")
with f2:
    tang = st.segmented_control("Tầng", ["Tất cả", "AI-ready", "Standardized", "Raw"], default="Tất cả",
                                required=True, key="dm_tang")
with f3:
    nguon = st.selectbox("Hệ thống nguồn", ["Tất cả"] + sorted(s for s in ds["source_system"].fillna("").unique() if s),
                         key="dm_nguon")

loc = ds
if tim.strip():
    k = tim.strip()
    loc = loc[loc["name"].str.contains(k, case=False, regex=False)
              | loc["hospital"].astype(str).str.contains(k, case=False, regex=False)]
if tang != "Tất cả":
    loc = loc[loc["tier"] == {v: k for k, v in chung.TEN_TANG.items()}[tang]]
if nguon != "Tất cả":
    loc = loc[loc["source_system"] == nguon]
loc = (loc.assign(_t=loc["tier"].map({"ai_ready": 0, "standardized": 1, "raw": 2}), tier=loc["tier"].map(chung.TEN_TANG))
       .sort_values(["_t", "name"]).reset_index(drop=True))

st.caption(f"{len(loc):,} bảng")
chon = st.dataframe(loc, hide_index=True, height=330, on_select="rerun", selection_mode="single-row", key="dm_bang",
                    alt="Danh mục bảng dữ liệu",
                    column_order=["name", "tier", "hospital", "source_system", "row_count", "contract",
                                  "sensitive_columns", "owner", "updated_at"],
                    column_config={"name": "Bảng", "tier": "Tầng", "hospital": "Bệnh viện", "source_system": "Nguồn",
                                   "row_count": st.column_config.NumberColumn("Số dòng", format="localized"),
                                   "contract": "Hợp đồng", "sensitive_columns": "Cột nhạy cảm", "owner": "Phụ trách",
                                   "updated_at": "Cập nhật"})
if loc.empty:
    st.stop()

dong_chon = chon.selection.rows if chon is not None and getattr(chon, "selection", None) else []
if not dong_chon:
    st.caption(":material/touch_app: Đang xem bảng đầu tiên. Bấm một dòng khác để xem chi tiết bảng đó.")
ten_bang = loc.iloc[dong_chon[0] if dong_chon else 0]["name"]
d = get_dataset(ten_bang) or {}

with st.container(border=True):
    st.subheader(ten_bang, icon=":material/table:")
    nhay_cam = [c for c in (d.get("sensitive_columns") or "").split(",") if c]
    st.markdown(f":blue-badge[{chung.TEN_TANG.get(d.get('tier'), d.get('tier'))}] "
                + (f":gray-badge[{d['source_system']}] " if d.get("source_system") else "")
                + (f":orange-badge[:material/lock: {len(nhay_cam)} cột nhạy cảm]" if nhay_cam
                   else ":green-badge[Không có cột nhạy cảm]"))
    st.markdown(d.get("description") or ":gray[Chưa có mô tả]")
    st.caption(f"Bệnh viện: {d.get('hospital')} · Phụ trách: {d.get('owner')} · Hợp đồng: "
               f"{d.get('contract') or 'chưa có'} · Vị trí: {d.get('file_path') or 'chưa đăng ký'}")

    tab_td, tab_sc = st.tabs([":material/table_rows: Từ điển cột (theo hợp đồng)",
                              ":material/schema: Cấu trúc thực tế"])
    with tab_td:
        td = chung.tu_dien_cot(ten_bang)
        if td is None:
            st.caption("Bảng chưa có hợp đồng dữ liệu.")
        else:
            st.dataframe(td, hide_index=True, alt=f"Từ điển cột của {ten_bang}",
                         column_config={"Mô tả": st.column_config.TextColumn(width="large"),
                                        "Bắt buộc": st.column_config.CheckboxColumn(),
                                        "Nhạy cảm": st.column_config.CheckboxColumn()})
    with tab_sc:
        lich_su = get_schema_history(ten_bang)
        if not lich_su:
            st.caption("Chưa ghi nhận cấu trúc nào của bảng này.")
        else:
            moi = lich_su[-1]
            st.caption(f"Phiên bản {moi['version']} (ghi lúc {moi['recorded_at']}); tổng {len(lich_su)} phiên bản")
            st.dataframe(pd.DataFrame(json.loads(moi["columns_json"])).T.reset_index(), hide_index=True,
                         alt="Cấu trúc thực tế",
                         column_config={"index": "Cột", "type": "Kiểu thực tế", "null_pct": "% trống",
                                        "mean": "Trung bình"})
            if len(lich_su) > 1:
                st.dataframe(pd.DataFrame(lich_su), hide_index=True, alt="Lịch sử cấu trúc",
                             column_order=["version", "change_type", "is_breaking", "recorded_at"],
                             column_config={"version": "Phiên bản", "change_type": "Thay đổi",
                                            "is_breaking": st.column_config.CheckboxColumn("Gây hỏng"),
                                            "recorded_at": "Lúc ghi"})

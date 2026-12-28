"""Danh mục dữ liệu: các bảng, vị trí, đơn vị phụ trách, hợp đồng, cột nhạy cảm; nguồn và ánh xạ."""

import json

import pandas as pd
import streamlit as st

import chung
from governance_client.catalog import get_dataset, list_datasets
from governance_client.cong import get_schema_history
from governance_client.hop_dong import describe_source, load_sources
from governance_client.tiep_nhan import get_source_submissions

SO_DONG_GUI = 200
TRANG_THAI_CHUYEN = {"RECEIVED": "Chờ chuyển đổi", "CONVERTED": "Đã chuyển đổi", "FAILED": "Lỗi"}

chung.dau_trang("Danh mục dữ liệu", ":material/menu_book:", "Tra cứu mọi bảng trong hệ thống. Bấm một dòng để xem chi tiết.",
                "**Raw:** dữ liệu mỗi viện gửi, theo lược đồ chuẩn.\n\n"
                "**Standardized:** đã chuẩn hóa và gộp các viện.\n\n"
                "**AI-ready:** đã giả danh, qua kiểm định, dùng cho AI.")


def cac_bang():
    ds = list_datasets(as_df=True)
    if ds.empty:
        st.info("Chạy `python run_demo.py --reset` để nạp dữ liệu.", title="Danh mục đang trống", icon=":material/info:")
        return

    dem = ds["tier"].map(chung.TEN_TANG).value_counts()
    f1, f2, f3 = st.columns([2, 3, 1.6], vertical_alignment="bottom")
    with f1:
        tim = st.text_input("Tìm bảng", placeholder="Tên bảng hoặc mã viện", key="dm_tim")
    with f2:
        tang = st.segmented_control("Tầng", ["Tất cả", "AI-ready", "Standardized", "Raw"], default="Tất cả",
                                    format_func=lambda t: f"{t} ({len(ds) if t == 'Tất cả' else dem.get(t, 0)})",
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

    loc = chung.doi_gio(loc, "updated_at")
    chon = st.dataframe(loc, hide_index=True, height=320, on_select="rerun", selection_mode="single-row", key="dm_bang",
                        alt="Danh mục bảng dữ liệu",
                        column_order=["name", "tier", "hospital", "row_count", "sensitive_columns", "updated_at"],
                        column_config={"name": "Bảng", "tier": "Tầng", "hospital": "Bệnh viện", "source_system": "Nguồn",
                                       "row_count": st.column_config.NumberColumn("Số dòng", format="localized"),
                                       "contract": "Hợp đồng", "sensitive_columns": "Cột nhạy cảm", "owner": "Phụ trách",
                                       "updated_at": chung.cot_gio("Cập nhật")})
    if loc.empty:
        st.markdown("Không có bảng nào theo bộ lọc.")
        return

    dong_chon = chon.selection.rows if chon is not None and getattr(chon, "selection", None) else []
    ten_bang = loc.iloc[dong_chon[0] if dong_chon else 0]["name"]
    d = get_dataset(ten_bang) or {}

    with st.container(border=True):
        st.subheader(ten_bang, anchor=False)
        nhay_cam = [c for c in (d.get("sensitive_columns") or "").split(",") if c]
        st.markdown(f":blue-badge[{chung.TEN_TANG.get(d.get('tier'), d.get('tier'))}] "
                    + (f":gray-badge[{d['source_system']}] " if d.get("source_system") else "")
                    + (f":orange-badge[:material/lock: {len(nhay_cam)} cột nhạy cảm]" if nhay_cam
                       else ":green-badge[Không có cột nhạy cảm]"))
        st.markdown(d.get("description") or ":gray[Chưa có mô tả]")
        c1, c2, c3 = st.columns([1, 1, 2])
        c1.markdown(f"**Phụ trách**  \n{d.get('owner') or 'Chưa có'}")
        c2.markdown(f"**Hợp đồng**  \n{d.get('contract') or 'Chưa có'}")
        c3.markdown(f"**Vị trí**  \n{d.get('file_path') or 'Chưa đăng ký'}")

        tab_td, tab_sc = st.tabs(["Từ điển cột", "Cấu trúc thực tế"])
        with tab_td:
            st.markdown("Tra ý nghĩa, kiểu và khoảng giá trị hợp lệ của từng cột theo hợp đồng.")
            td = chung.tu_dien_cot(ten_bang)
            if td is None:
                st.caption("Bảng chưa có hợp đồng dữ liệu.")
            else:
                st.dataframe(td, hide_index=True, alt=f"Từ điển cột của {ten_bang}",
                             column_config={"Mô tả": st.column_config.TextColumn(width=300),
                                            "Kiểu": st.column_config.TextColumn(width=70),
                                            "Bắt buộc": st.column_config.CheckboxColumn(width=75),
                                            "Nhạy cảm": st.column_config.CheckboxColumn(width=75),
                                            "Khoảng hợp lý": st.column_config.TextColumn(width=100),
                                            "Giá trị cho phép": st.column_config.TextColumn(
                                                width=115, help="Mã 64 ký tự: mã giả danh, chỉ gồm số 0-9 và chữ a-f")})
        with tab_sc:
            st.markdown("Đối chiếu cấu trúc dữ liệu nhận được với hợp đồng.")
            lich_su = get_schema_history(ten_bang)
            if not lich_su:
                st.caption("Chưa ghi nhận cấu trúc nào của bảng này.")
            else:
                moi = lich_su[-1]
                st.markdown(f"Phiên bản {moi['version']}, ghi lúc {chung.gio(moi['recorded_at'])}. Tổng {len(lich_su)} phiên bản.")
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


def nguon_va_anh_xa():
    """Sổ nguồn + metadata các đợt gửi tệp gốc; không đọc dữ liệu bệnh nhân."""
    cac_nguon = {n["name"]: n for n in load_sources()}
    st.markdown("Định dạng của từng hệ thống nguồn và cách pipeline chuyển tệp gốc về lược đồ chuẩn của tầng Raw.")
    # Nguồn có ánh xạ đứng trước: đó là nguồn có gì để xem
    ten = st.selectbox("Nguồn dữ liệu", sorted(cac_nguon, key=lambda t: (cac_nguon[t]["format"] == "csv_wide", t)),
                       key="dm_nguon_anh_xa", width=400)
    n = cac_nguon[ten]
    khac_dinh_dang = n["format"] != "csv_wide"
    vien = "mọi viện còn lại" if n["hospitals"] == "default" else ", ".join(n["hospitals"])
    st.markdown(f"**{n['system']}** :gray-badge[{n['format']}] "
                + (":blue-badge[Gửi tệp gốc vào vùng landing]" if khac_dinh_dang else
                   ":green-badge[Đúng lược đồ chuẩn, gửi thẳng vào Raw]"))
    st.markdown(f"{n.get('description', '')}  \n**Bệnh viện:** {vien}  \n**Giấy phép:** {n.get('license', 'Chưa ghi')}")
    if not khac_dinh_dang:
        return

    mo_ta = describe_source(ten)
    anh_xa = pd.DataFrame(mo_ta["mapping"])
    anh_xa["cach_doi"] = (anh_xa["cach_doi"].str.replace(r"^direct\b", "giữ nguyên", regex=True)
                          .str.replace("->", "→", regex=False))
    chung.phan("Ánh xạ tham số gốc sang cột chuẩn", "Tra một tham số của nguồn được đưa vào cột nào và đổi giá trị ra sao.")
    st.dataframe(anh_xa, hide_index=True, height=350, alt=f"Bảng ánh xạ của nguồn {ten}",
                 column_order=["tham_so", "bang", "cot", "cach_doi", "bang_goc"],
                 column_config={"tham_so": "Tham số gốc", "bang": "Bảng Raw", "cot": "Cột chuẩn",
                                "cach_doi": st.column_config.TextColumn("Cách đổi giá trị", width="large"),
                                "bang_goc": "Lấy từ"})

    chung.phan("Cột khác nghĩa với hợp đồng", "Biết cột nào cần cẩn thận khi so sánh giữa các nguồn.")
    if mo_ta["semantics"]:
        st.dataframe(pd.DataFrame(mo_ta["semantics"]), hide_index=True, alt=f"Các cột khác nghĩa của nguồn {ten}",
                     column_order=["cot", "nghia_nguon", "nghia_hop_dong", "bang", "hop_dong"],
                     column_config={"cot": "Cột chuẩn", "nghia_nguon": "Nghĩa ở nguồn này",
                                    "nghia_hop_dong": "Nghĩa theo hợp đồng", "bang": "Bảng Raw", "hop_dong": "Hợp đồng"})
        st.markdown("Dữ liệu vẫn được nhận. Mỗi lần chạy ghi một cảnh báo để người dùng biết.")
    else:
        st.caption("Không có cột nào khác nghĩa.")

    chung.phan("Các đợt gửi tệp gốc", "Theo dõi tệp nào đã được chuyển đổi, tệp nào lỗi.")
    gui = pd.DataFrame(get_source_submissions(limit=SO_DONG_GUI, hospitals=n["hospitals"]))
    if gui.empty:
        st.caption("Chưa có tệp gốc nào được gửi vào vùng landing.")
        return
    gui["status"] = gui["status"].map(TRANG_THAI_CHUYEN)
    gui["checksum"] = gui["checksum"].str[:16] + "…"
    st.dataframe(chung.doi_gio(gui, "submitted_at"), hide_index=True, alt=f"Các đợt gửi tệp gốc của nguồn {ten}",
                 column_order=["submitted_at", "hospital", "batch", "status", "details", "file_path", "checksum",
                               "submitted_by"],
                 column_config={"submitted_at": chung.cot_gio("Lúc gửi"), "hospital": "Bệnh viện", "batch": "Đợt", "status": "Trạng thái",
                                "details": "Lý do", "file_path": "Tệp trong vùng landing", "checksum": "SHA-256",
                                "submitted_by": "Người gửi"})


tab_bang, tab_nguon = st.tabs(["Các bảng dữ liệu", "Nguồn và ánh xạ"])
with tab_bang:
    cac_bang()
with tab_nguon:
    nguon_va_anh_xa()

"""Phân tích E5: CSV -> BAO_CAO_E5.md + hình. Chạy được khi mới có một phần số liệu. Lần khởi động (KD) không tính."""

import pandas as pd

from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao, hinh
from experiments.e56 import so_lieu as sl
from experiments.e56.do_buoc import BUOC

LOAI = {"day_du": "Chạy đầy đủ", "tang_dan": "Tăng dần 1 viện"}
# Hình chồng: nhiều nhất 8 màu, phần còn lại xám. (nhãn, các bước gộp)
CHONG = [("Chuẩn hóa", ["chuan_hoa"]), ("Hồ sơ đầu ra + tính lười (lẫn)", ["ho_so_std", "ho_so_ai"]),
         ("Dựng AI-ready", ["ai_ready"]), ("Lập hồ sơ lô raw", ["ho_so"]), ("Gate 1 + 2", ["gate12"]),
         ("Gate 3", ["gate3"]), ("Provenance + so lệch", ["provenance", "so_lech"]), ("Lineage", ["lineage"]),
         ("Catalog, quyền + phần khác", ["catalog_quyen", "khac"])]

GHI_CHU_BUOC = """**Cách đọc.** Thời gian độc quyền: mỗi khoảnh khắc thuộc đúng một bước nên tổng các bước = tổng thời gian. Spark lười,
phép tính rơi vào bước chứa *action* đầu tiên:

- *Hồ sơ đầu ra standardized / AI-ready* là bước **lẫn**: `collect()` của `profile_spark` là action đầu tiên trên bảng đã
  `cache()`, nên gồm cả đọc CSV, chuẩn hóa, join, giả danh HMAC. Không tách được nếu không thêm action vào pipeline.
- *Chuẩn hóa*, *Dựng AI-ready* chỉ còn dựng kế hoạch, ghi Delta (đọc từ cache), đếm ô làm sạch: **nhỏ hơn** công thật.
- *Gate 3* gồm mọi job Spark tính thống kê phía pipeline. *Lineage* gồm cả thời gian chờ sự kiện OpenLineage tới API.
- *Kiểm toán* xảy ra trong API, bên trong lời gọi của các bước khác: báo riêng, **không** cộng thêm vào tổng."""


def _buoc_theo_loai(buoc: pd.DataFrame, loai: str) -> pd.DataFrame:
    d = buoc[buoc["loai"] == loai]
    if d.empty:
        return pd.DataFrame()
    tong = d.groupby("lan_chay")["giay"].sum().mean()
    dong = []
    for ma, (ten, loai_buoc) in BUOC.items():
        x = d[d["buoc"] == ma]
        g = sl.gop(x["giay"])
        if g:
            dong.append({"Bước": ten, "Loại": {"quan_tri": "quản trị", "lan": "lẫn", "du_lieu": "dữ liệu"}[loai_buoc],
                         "Từng lần (s)": sl.cac_lan(g), "Trung bình (s)": round(g["tb"], 2), "Min–max (s)":
                         f"{g['min']:.1f}–{g['max']:.1f}", "% tổng": round(100 * g["tb"] / tong, 1),
                         "Trong lời gọi API (s)": round(x["giay_trong_api"].mean(), 2),
                         "Ngoài API (s)": round(x["giay_ngoai_api"].mean(), 2)})
    return pd.DataFrame(dong)


def _hinh_chong(thu_muc: str, buoc: pd.DataFrame, cac_loai: list[str]) -> str:
    def ve(ax):
        for y, loai in enumerate(cac_loai):
            d = buoc[buoc["loai"] == loai]
            tb = d.groupby("buoc")["giay"].sum() / d["lan_chay"].nunique()
            trai, tong = 0.0, tb.sum()
            for i, (nhan, ma) in enumerate(CHONG):
                r = float(sum(tb.get(m, 0.0) for m in ma))
                mau = sl.MAU[i] if i < len(sl.MAU) else sl.XAM
                ax.barh(y, r, left=trai, height=0.5, color=mau, edgecolor="white", linewidth=1.5, label=nhan if y == 0 else None)
                if r > 0.06 * max(tong, 1e-9) and r > 0.05 * ax_max:
                    ax.text(trai + r / 2, y, f"{r:.0f}", ha="center", va="center", fontsize=8,
                            color="white" if mau in sl.MAU_DAM else sl.CHU)
                trai += r
            ax.text(trai + 0.01 * ax_max, y, f"{tong:.0f} s", va="center", fontsize=9, color=sl.CHU)
        ax.set_yticks(range(len(cac_loai)), [LOAI[x] for x in cac_loai])
        ax.invert_yaxis()
        ax.set_xlim(0, ax_max * 1.1)
        ax.set_xlabel("Giây (trung bình các lần chạy)")
        ax.set_title("Thời gian theo bước (độc quyền)", loc="left", fontsize=11, color=sl.CHU)
        sl.ke_truc(ax, "x")
        ax.legend(ncol=3, fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.5, -0.22))

    ax_max = max(buoc[buoc["loai"] == x].groupby("lan_chay")["giay"].sum().mean() for x in cac_loai)
    return hinh(thu_muc, "E5_thoi_gian_theo_buoc", ve, 9, 1.9 + 0.9 * len(cac_loai) + 0.6)


def _hinh_quan_tri(thu_muc: str, buoc: pd.DataFrame, loai: str) -> str:
    """Các bước quản trị: phần chờ API và phần tính phía pipeline."""
    d = buoc[(buoc["loai"] == loai) & buoc["loai_buoc"].isin(["quan_tri", "lan"])]
    tb = d.groupby("buoc")[["giay_trong_api", "giay_ngoai_api"]].mean()
    tb = tb.loc[tb.sum(axis=1).sort_values().index]

    def ve(ax):
        ten = [BUOC[b][0] + (" [lẫn]" if BUOC[b][1] == "lan" else "") for b in tb.index]
        ax.barh(ten, tb["giay_trong_api"], height=0.6, color=sl.MAU[0], edgecolor="white", label="Trong lời gọi API (T_gov)")
        ax.barh(ten, tb["giay_ngoai_api"], left=tb["giay_trong_api"], height=0.6, color=sl.MAU[1], edgecolor="white",
                label="Phía pipeline (Spark, checksum, chờ)")
        for y, t in enumerate(tb.sum(axis=1)):
            ax.text(t, y, f" {t:.1f}", va="center", fontsize=8, color=sl.CHU)
        ax.set_xlabel("Giây (trung bình)")
        ax.set_title(f"Các bước có việc quản trị – {LOAI[loai].lower()}", loc="left", fontsize=11, color=sl.CHU)
        ax.margins(x=0.1)
        sl.ke_truc(ax, "x")
        ax.legend(ncol=2, fontsize=8, frameon=False, loc="upper center", bbox_to_anchor=(0.4, -0.16))
    return hinh(thu_muc, f"E5_quan_tri_{loai}", ve, 9, 4.5)


def _bang_tong(lan: pd.DataFrame, cac_loai: list[str]) -> pd.DataFrame:
    muc = [("Tổng thời gian (s)", "tong_giay", 1), ("T_gov: trong lời gọi API (s)", "t_gov_giay", 1),
           ("T_proc: phần còn lại (s)", "t_proc_giay", 1), ("T_gov / T_proc", "gov_tren_proc", 3),
           ("Quản trị phía pipeline, cận dưới (s)", "qt_pipeline_duoi_giay", 1),
           ("Quản trị phía pipeline, cận trên (s)", "qt_pipeline_tren_giay", 1),
           ("Ghi sổ kiểm toán, nằm trong T_gov (s)", "kiem_toan_giay", 2), ("Số dòng kiểm toán", "kiem_toan_so_lan", 0),
           ("Số lời gọi API", "so_loi_goi_api", 0)]
    dong = []
    for ten, cot, le in muc:
        o = {"Đại lượng": ten}
        for loai in cac_loai:
            g = sl.gop(lan[lan["loai"] == loai][cot])
            o[f"{LOAI[loai]}: từng lần"] = sl.cac_lan(g, le)
            o[f"{LOAI[loai]}: TB (min–max)"] = sl.chu(g, le)
        dong.append(o)
    return pd.DataFrame(dong)


def _bang_byte(lan: pd.DataFrame, cac_loai: list[str]) -> pd.DataFrame:
    dong = []
    for loai in cac_loai:
        d = lan[lan["loai"] == loai]
        gui = d["byte_gui_api"] + d["byte_openlineage"]
        dong.append({"Loại": LOAI[loai], "Raw cả kho (MB)": sl.mb(d["byte_raw"].mean()),
                     "Raw mới trong lần chạy (MB)": sl.mb(d["byte_raw_moi"].mean()),
                     "Pipeline gửi API (MB)": sl.mb(d["byte_gui_api"].mean()),
                     "Spark gửi OpenLineage (MB)": sl.mb(d["byte_openlineage"].mean()),
                     "Tổng gửi (MB)": sl.mb(gui.mean()), "API trả về (MB)": sl.mb(d["byte_nhan_api"].mean()),
                     "Gửi / raw cả kho (%)": round(100 * (gui / d["byte_raw"]).mean(), 3),
                     "Gửi / raw mới (%)": round(100 * (gui / d["byte_raw_moi"]).mean(), 3)})
    return pd.DataFrame(dong)


def phan_tich(thu_muc: str, thu_nhanh: bool) -> dict:
    lan, buoc, api, db = (doc_bang(thu_muc, f"E5_{t}.csv") for t in ("lan_chay", "buoc", "api", "db"))
    if lan.empty or not (lan["loai"] != "khoi_dong").any():
        ghi_bao_cao(thu_muc, "E5", ["Chưa có lần đo nào (ngoài lần khởi động)."])
        return {"thu_nhanh": thu_nhanh, "so_lan": {}}
    lan = sl.so(lan, [c for c in lan if c not in ("don_vi", "lan_chay", "loai", "run_id", "trang_thai_run", "vien")])
    buoc = sl.so(buoc, ["giay", "giay_trong_api", "giay_ngoai_api", "so_lan_vao"])
    api = sl.so(api, ["so_loi_goi", "giay", "byte_gui", "byte_nhan", "so_loi"])
    db = sl.so(db, ["byte_truoc", "byte_sau", "byte_tang"])
    cac_loai = [x for x in LOAI if (lan["loai"] == x).any()]
    dau = lan[lan["loai"] == cac_loai[0]].iloc[0]

    doan = [("**Đây là kết quả THỬ NHANH (3 viện, 1 lần): chỉ để kiểm tra harness.**\n\n" if thu_nhanh else "")
            + f"Dữ liệu: {dau['so_vien']:.0f} viện, {dau['so_dong_raw']:,.0f} dòng raw, {sl.mb(dau['byte_raw'])} MB. "
            f"{sl.GHI_CHU_LAN_DO} Lần khởi động (KD) có trong CSV nhưng không tính.",
            "## Tổng quan\n\n" + bang_md(_bang_tong(lan, cac_loai))
            + "\n\n**T_gov KHÔNG phải toàn bộ chi phí quản trị.** Phía pipeline còn lập hồ sơ, tính thống kê gate 3, checksum, "
              "chờ lineage. *Cận dưới* chỉ tính các bước thuần quản trị; *cận trên* cộng thêm các bước lẫn, trong đó có cả việc xử "
              "lý dữ liệu mà không có quản trị vẫn phải làm. Chi phí quản trị toàn phần nằm giữa T_gov + cận dưới và T_gov + cận "
              "trên. T_gov cũng không gồm CPU mà API / PostgreSQL chiếm của Spark khi chạy chung một máy. API gọi qua HTTP trên "
              "127.0.0.1: không có độ trễ của mạng giữa hai máy."]
    doan.append("## Thời gian theo bước\n\n" + GHI_CHU_BUOC + "\n\n" + _hinh_chong(thu_muc, buoc, cac_loai))
    for loai in cac_loai:
        doan.append(f"### {LOAI[loai]}\n\n" + bang_md(_buoc_theo_loai(buoc, loai)) + "\n\n" + _hinh_quan_tri(thu_muc, buoc, loai))
        x = api[api["loai"] == loai]
        n = x["lan_chay"].nunique()
        tb = (x.groupby("thao_tac")[["so_loi_goi", "giay", "byte_gui", "byte_nhan", "so_loi"]].sum() / max(n, 1)
              ).sort_values("giay", ascending=False)
        bang = pd.DataFrame({"Thao tác": tb.index, "Số lời gọi": tb["so_loi_goi"].round(1), "Giây": tb["giay"].round(2),
                             "ms / lời gọi": (1000 * tb["giay"] / tb["so_loi_goi"]).round(1),
                             "KB gửi": (tb["byte_gui"] / 1024).round(1), "KB nhận": (tb["byte_nhan"] / 1024).round(1),
                             "Lời gọi lỗi": tb["so_loi"].round(1)})
        doan.append(f"Lời gọi API (trung bình mỗi lần chạy, 12 thao tác tốn thời gian nhất trong {len(bang)}):\n\n"
                    + bang_md(bang.head(12)))
    doan.append("## Dữ liệu gửi lên nền tảng so với dữ liệu raw\n\n" + bang_md(_bang_byte(lan, cac_loai))
                + "\n\nByte gửi API = thân yêu cầu (không tính header). Byte OpenLineage = độ dài payload JSON lưu trong bảng "
                  "`openlineage_events` (API ghi lại JSON nên lệch nhẹ so với byte trên đường truyền). Không có dòng dữ liệu bệnh "
                  "nhân nào trong các thao tác này; hồ sơ có kèm tối đa 3 giá trị ví dụ mỗi luật bị vi phạm.")
    db_doan = []
    for loai in cac_loai:
        g = sl.gop(lan[lan["loai"] == loai]["db_tang"] / 1024 ** 2)
        x = db[db["loai"] == loai].groupby("bang")[["byte_sau", "byte_tang"]].mean().sort_values("byte_tang", ascending=False).head(6)
        db_doan.append(f"### {LOAI[loai]}: tăng {sl.chu(g, 2)} MB mỗi lần chạy\n\n" + bang_md(pd.DataFrame(
            {"Bảng": x.index, "Tăng TB (MB)": (x["byte_tang"] / 1024 ** 2).round(3), "Sau khi chạy (MB)":
             (x["byte_sau"] / 1024 ** 2).round(3)})))
    doan.append("## Dung lượng metadata DB\n\n`pg_database_size` trước và sau mỗi lần chạy; trước lần chạy đầy đủ, DB chỉ có cấu "
                "hình và đăng ký tầng raw.\n\n" + "\n\n".join(db_doan))
    ghi_bao_cao(thu_muc, "E5", doan)

    chinh = {"thu_nhanh": thu_nhanh, "so_lan": {x: int((lan["loai"] == x).sum()) for x in cac_loai}}
    for loai in cac_loai:
        d = lan[lan["loai"] == loai]
        chinh[loai] = {c: sl.gop(d[c]) for c in ("tong_giay", "t_gov_giay", "t_proc_giay", "gov_tren_proc",
                                                 "qt_pipeline_duoi_giay", "qt_pipeline_tren_giay", "kiem_toan_giay",
                                                 "so_loi_goi_api", "byte_gui_api", "byte_openlineage", "byte_raw",
                                                 "byte_raw_moi", "db_tang")}
        chinh[loai]["buoc_tb_giay"] = {b: round(float(v), 2) for b, v in
                                       buoc[buoc["loai"] == loai].groupby("buoc")["giay"].mean().items()}
    return chinh

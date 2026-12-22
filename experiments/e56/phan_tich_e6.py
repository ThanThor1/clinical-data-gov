"""
Phân tích E6: CSV -> BAO_CAO_E6.md + hình. Phần chính là strong scaling (core*); phần nhân bản dữ liệu (x*, v*) và tăng dần (td*)
chỉ có khi đã đo các mức tùy chọn đó. Mức nào chưa đo thì ghi rõ là chưa có, không nội suy.
"""

import os

import pandas as pd

from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao, hinh
from experiments.chung.khung import doc_json
from experiments.e56 import so_lieu as sl

COT_CHU = ("don_vi", "muc", "loai", "du_lieu", "jvm", "run_id", "trang_thai_run", "so_vien_dung_lai",
           "bang_ai_khong_ghi", "ly_do_khong_ghi")


def bang_speedup(core: pd.DataFrame) -> pd.DataFrame:
    """
    so_luong, tb, min, max, speedup = TB(mức 1 luồng) / TB(mức n), hieu_suat = speedup / n. Không có core1 -> speedup trống
    (không lấy mức khác làm mốc: đó không còn là strong scaling so với một luồng).
    """
    dong = []
    goc = sl.gop(core[core["so"] == 1]["tong_giay"])
    for n in sorted(core["so"].unique()):
        g = sl.gop(core[core["so"] == n]["tong_giay"])
        s = goc["tb"] / g["tb"] if goc else None
        dong.append({"so_luong": int(n), "cac_lan": g["cac_lan"], "tb": g["tb"], "min": g["min"], "max": g["max"],
                     "speedup": s, "hieu_suat": None if s is None else s / int(n)})
    return pd.DataFrame(dong)


def _bang_du_lieu(d: pd.DataFrame) -> tuple[pd.DataFrame, list[dict]]:
    dong, chinh = [], []
    moc = d[d["muc"] == "x1"]
    t1, r1 = (moc["tong_giay"].mean(), moc["so_dong_raw"].mean()) if len(moc) else (None, None)
    for muc in d.sort_values("so_dong_raw")["muc"].drop_duplicates():
        x = d[d["muc"] == muc]
        g = {c: sl.gop(x[c]) for c in ("tong_giay", "t_proc_giay", "t_gov_giay", "ram_tong_mb")}
        dong_raw = x["so_dong_raw"].mean()
        o = {"Mức": muc, "Số viện": int(x["so_vien"].mean()), "Dòng raw": f"{dong_raw:,.0f}", "Raw (MB)": sl.mb(x["byte_raw"].mean()),
             "Lô bị chặn": sl.cac_lan(sl.gop(x["so_lo_bi_chan"]), 0), "Tổng (s), từng lần": sl.cac_lan(g["tong_giay"]),
             "Tổng TB (min–max)": sl.chu(g["tong_giay"]), "T_proc (s)": sl.chu(g["t_proc_giay"]),
             "T_gov (s)": sl.chu(g["t_gov_giay"]), "Nghìn dòng/s": round(dong_raw / g["tong_giay"]["tb"] / 1000, 1),
             "Dữ liệu so x1": round(dong_raw / r1, 2) if r1 else None, "Thời gian so x1": round(g["tong_giay"]["tb"] / t1, 2) if t1 else None}
        dong.append(o)
        chinh.append({"muc": muc, "so_vien": o["Số viện"], "so_dong_raw": dong_raw, **g,
                      "du_lieu_so_x1": o["Dữ liệu so x1"], "thoi_gian_so_x1": o["Thời gian so x1"]})
    return pd.DataFrame(dong), chinh


def _bang_ram(d: pd.DataFrame) -> pd.DataFrame:
    x = d.groupby("muc", sort=False)[["ram_tong_mb", "ram_python_mb", "ram_jvm_mb", "ram_api_mb", "ram_khac_mb"]].max()
    return pd.DataFrame({"Mức": x.index, "Đỉnh của tổng (MB)": x["ram_tong_mb"], "Python": x["ram_python_mb"], "JVM Spark": x["ram_jvm_mb"],
                         "governance-api": x["ram_api_mb"], "Khác (worker PySpark)": x["ram_khac_mb"]})


def _hinh_du_lieu(thu_muc, x: pd.DataFrame, ten: str, tieu_de: str) -> str:
    tb = x.groupby("muc").agg(dong=("so_dong_raw", "mean"), proc=("t_proc_giay", "mean"), gov=("t_gov_giay", "mean"),
                              tong=("tong_giay", "mean")).sort_values("dong")

    def ve(ax):
        for cot, nhan, mau in (("tong", "Tổng", sl.MAU[0]), ("proc", "T_proc", sl.MAU[1]), ("gov", "T_gov", sl.MAU[2])):
            ax.plot(tb["dong"] / 1e6, tb[cot], color=mau, linewidth=2, marker="o", markersize=7, markeredgecolor="white", label=nhan)
        for _, d in x.iterrows():
            ax.plot(d["so_dong_raw"] / 1e6, d["tong_giay"], "_", color=sl.CHU, markersize=9)
        for muc, d in tb.iterrows():
            ax.annotate(f"{muc}: {d['tong']:.0f} s", (d["dong"] / 1e6, d["tong"]), textcoords="offset points", xytext=(0, 9),
                        ha="center", fontsize=8, color=sl.CHU)
        ax.set(xlabel="Triệu dòng raw", ylabel="Giây", xlim=(0, None), ylim=(0, None))
        ax.margins(x=0.1, y=0.15)
        ax.set_title(tieu_de + "\n(điểm: trung bình; gạch ngang đen: từng lần)", loc="left", fontsize=10, color=sl.CHU)
        sl.ke_truc(ax)
        ax.legend(frameon=False, fontsize=8, loc="upper left")
    return hinh(thu_muc, ten, ve)


def _hinh_speedup(thu_muc, sp: pd.DataFrame, du_lieu: str) -> str:
    def ve(ax):
        n = list(sp["so_luong"])
        ax.plot([1, max(n)], [1, max(n)], color=sl.XAM, linewidth=1.5, linestyle="--", label="Lý tưởng (tuyến tính)")
        ax.plot(n, sp["speedup"], color=sl.MAU[0], linewidth=2, marker="o", markersize=8, markeredgecolor="white", label="Đo được")
        for a, b in zip(n, sp["speedup"]):
            ax.annotate(f"{b:.2f}×", (a, b), textcoords="offset points", xytext=(6, -13), fontsize=9, color=sl.CHU)
        ax.set(xlabel="Số luồng Spark, local[n]", ylabel="Speedup so với 1 luồng", xticks=n, ylim=(0, None))
        ax.set_title(f"Strong scaling trên dữ liệu {du_lieu}", loc="left", fontsize=11, color=sl.CHU)
        sl.ke_truc(ax)
        ax.legend(frameon=False, fontsize=8, loc="upper left")
    return hinh(thu_muc, "E6_speedup", ve, 6, 4)


def _hinh_tang_dan(thu_muc, muc: list[tuple[str, dict]]) -> str:
    def ve(ax):
        for i, (ten, g) in enumerate(muc):
            ax.bar(i, g["tb"], width=0.55, color=sl.XAM if ten == "Toàn bộ" else sl.MAU[0])
            sl.khoang(ax, i, g)
            ax.text(i, g["max"], f"{g['tb']:.0f} s\n", ha="center", va="bottom", fontsize=9, color=sl.CHU, linespacing=0.6)
        ax.set_xticks(range(len(muc)), [t for t, _ in muc])
        ax.set(ylabel="Giây", ylim=(0, max(g["max"] for _, g in muc) * 1.15))
        ax.set_title("Chạy tăng dần so với dựng lại toàn bộ (vạch: min–max)", loc="left", fontsize=11, color=sl.CHU)
        sl.ke_truc(ax)
    return hinh(thu_muc, "E6_tang_dan", ve)


def _bang_tang_dan(td: pd.DataFrame, day_du: dict | None) -> pd.DataFrame:
    dong = []
    for so in sorted(td["so"].unique()):
        x = td[td["so"] == so]
        g = sl.gop(x["tong_giay"])
        dong.append({"Mức": f"td{int(so)}", "Viện có đợt mới": f"{x['so_vien_co_dot_moi'].mean():.0f}/{x['so_vien'].mean():.0f}",
                     "Dòng mới / dòng raw (%)": round(100 * (x["so_dong_moi"] / x["so_dong_raw"]).mean(), 1),
                     "Từng lần (s)": sl.cac_lan(g), "TB (min–max)": sl.chu(g), "T_gov (s)": sl.chu(sl.gop(x["t_gov_giay"])),
                     "% so với dựng lại toàn bộ": round(100 * g["tb"] / day_du["tb"], 1) if day_du else None})
    return pd.DataFrame(dong)


def _phan_strong_scaling(thu_muc, core: pd.DataFrame, may: dict, chinh: dict) -> str:
    if core.empty:
        return "## Strong scaling theo số luồng\n\nChưa đo mức core* nào."
    sp, dl = bang_speedup(core), core["du_lieu"].iloc[0]
    ten_dl = "gốc" if dl == "x1" else f"nhân bản {dl}"
    gov = {n: sl.gop(core[core["so"] == n]["t_gov_giay"]) for n in sp["so_luong"]}
    proc = {n: sl.gop(core[core["so"] == n]["t_proc_giay"]) for n in sp["so_luong"]}
    b = pd.DataFrame({"Luồng": sp["so_luong"], "Từng lần (s)": [sl.cac_lan({"cac_lan": c}) for c in sp["cac_lan"]],
                      "TB (s)": sp["tb"].round(1), "Min–max (s)": [f"{a:.1f}–{c:.1f}" for a, c in zip(sp["min"], sp["max"])],
                      "T_proc TB (s)": [round(proc[n]["tb"], 1) for n in sp["so_luong"]],
                      "T_gov TB (s)": [round(gov[n]["tb"], 1) for n in sp["so_luong"]],
                      "Speedup": sp["speedup"].astype(float).round(2), "Hiệu suất": sp["hieu_suat"].astype(float).round(2)})
    ram = _bang_ram(core.assign(muc=core["so"].map(lambda n: f"local[{int(n)}]")).sort_values("so"))
    chinh["speedup"] = [{**r, "t_gov_tb": gov[r["so_luong"]]["tb"], "t_proc_tb": proc[r["so_luong"]]["tb"],
                         "ram_tong_dinh_mb": int(core[core["so"] == r["so_luong"]]["ram_tong_mb"].max())}
                        for r in sp.to_dict("records")]
    co_goc = sp["speedup"].notna().all()
    x = core.iloc[0]
    return (f"## Strong scaling theo số luồng (dữ liệu {ten_dl}: {int(x['so_vien'])} viện, {x['so_dong_raw']:,.0f} dòng raw, "
            f"{sl.mb(x['byte_raw'])} MB)\n\n" + bang_md(b) + "\n\n"
            + (_hinh_speedup(thu_muc, sp, ten_dl) if co_goc else "Chưa có mức core1 nên chưa tính được speedup.")
            + "\n\nSpeedup = TB(1 luồng) / TB(n luồng); hiệu suất = speedup / n. T_gov là thời gian nằm trong lời gọi governance-api "
              "(tuần tự, không song song theo số luồng Spark), nên phần này giới hạn speedup theo định luật Amdahl."
            + f"\n\n`local[n]` chỉ giới hạn luồng tác vụ của Spark; Python, governance-api, MinIO, PostgreSQL vẫn dùng mọi luồng "
              f"của máy ({may.get('so_core_vat_ly', '?')} nhân vật lý, {may.get('so_luong', '?')} luồng). Số phân vùng shuffle cố "
              "định là 8 ở mọi mức."
            + "\n\nRAM đỉnh theo số luồng (RSS, lấy mẫu 0,5 s, lớn nhất qua các lần; không gồm MinIO / PostgreSQL trong Docker; "
              "cộng RSS đếm trùng trang nhớ dùng chung):\n\n" + bang_md(ram))


def phan_tich(thu_muc: str, thu_nhanh: bool) -> dict:
    df = doc_bang(thu_muc, "E6_lan_chay.csv")
    chinh: dict = {"thu_nhanh": thu_nhanh, "cac_muc_da_do": {}}
    if df.empty:
        ghi_bao_cao(thu_muc, "E6", ["Chưa đo được mức nào."])
        return chinh
    df = sl.so(df, [c for c in df if c not in COT_CHU])
    df["so"] = pd.to_numeric(df["muc"].str.extract(r"(\d+)$")[0])
    chinh["cac_muc_da_do"] = {k: int(v) for k, v in df["muc"].value_counts(sort=False).items()}
    loai = {x: df[df["loai"] == x] for x in ("x", "v", "core", "td", "td_day_du")}
    may = doc_json(os.path.join(thu_muc, "moi_truong.json"), {}) or {}
    nhanh = "**Đây là kết quả THỬ NHANH (3 viện, 1 lần): chỉ để kiểm tra harness.**\n\n" if thu_nhanh else ""
    doan = [nhanh + sl.GHI_CHU_LAN_DO + " core*, x*, v*: mỗi lần một tiến trình, JVM **lạnh** (gồm cả thời gian JIT, như nhau ở mọi "
            "mức); td*: JVM đã nóng. Thời gian khởi động Spark, dựng raw, đăng ký raw không tính. MinIO, PostgreSQL, governance-api "
            "chạy chung máy với Spark."]
    doan.append(_phan_strong_scaling(thu_muc, loai["core"], may, chinh))

    for c in ("bang_ai_khong_ghi", "ly_do_khong_ghi"):        # CSV cũ chưa có hai cột này
        df[c] = df[c].fillna("") if c in df else ""
    chan = df[df["bang_ai_khong_ghi"] != ""]
    chinh["bang_ai_bi_chan"] = {m: sorted({b for x in d["bang_ai_khong_ghi"] for b in x.split("|")}) for m, d in chan.groupby("muc", sort=False)}
    if len(chan):
        doan.append("## Bảng AI-ready bị gate3 chặn ở dữ liệu nhân bản\n\n" + bang_md(chan.drop_duplicates("muc")[
            ["muc", "bang_ai_khong_ghi", "ly_do_khong_ghi"]].rename(columns={"muc": "Mức", "bang_ai_khong_ghi": "Bảng không được ghi",
                                                                            "ly_do_khong_ghi": "Lý do (tối đa 3)"}))
            + "\n\nNhân bản làm lô lớn lên. gate3 chỉ so phân phối của lô có ít nhất 10 bệnh nhân, nên lô vốn lệch nhưng quá nhỏ để bị xét ở dữ liệu "
              "gốc thì nay bị xét và chặn. Đây là hành vi thật của hệ thống, không phải lỗi đo. **Hệ quả khi đọc thời gian:** các mức này thiếu phần "
              "ghi Delta, provenance và lineage của bảng bị chặn, nên thời gian là cận dưới, không so thẳng được với x1.")

    # ----- theo dữ liệu -----
    for ma, ten in (("x", "nhân số bệnh nhân trong từng viện"), ("v", "nhân số viện")):
        if loai[ma].empty:
            continue                                 # mức tùy chọn, không có trong mặc định
        d = pd.concat([df[df["muc"] == "x1"], loai["v"]]) if ma == "v" else loai["x"]
        bang, so = _bang_du_lieu(d)
        chinh[f"theo_du_lieu_{ma}"] = so
        doan.append(f"## Mở rộng dữ liệu: {ten}\n\n" + bang_md(bang) + "\n\n"
                    + _hinh_du_lieu(thu_muc, d, f"E6_theo_du_lieu_{ma}", f"Thời gian theo dữ liệu, {ten}")
                    + "\n\n\"Dòng raw\" là mọi dòng được kiểm tra, kể cả lô bị chặn. "
                    + ("Viện của nguồn c2012 chỉ có một bản, chỉ các viện eICU được nhân." if ma == "v" else
                       "Bản sao có cùng phân phối với bản gốc nhưng số dòng lỗi tuyệt đối trong một lô tăng theo k: lô nhỏ dưới ngưỡng số "
                       "dòng lỗi tối thiểu ở x1 có thể bị chặn ở mức cao (cột *Lô bị chặn*).")
                    + "\n\nRAM đỉnh (RSS, lấy mẫu 0,5 s, lớn nhất qua các lần; không gồm MinIO / PostgreSQL trong Docker):\n\n"
                    + bang_md(_bang_ram(d)))

    # ----- tăng dần -----
    nen = sl.gop(loai["td_day_du"]["tong_giay"]) if len(loai["td_day_du"]) else None
    chinh["dung_lai_toan_bo"] = nen
    if loai["td"].empty:
        if nen:
            doan.append(f"## Chạy tăng dần\n\nChưa đo mức td* nào. Dựng lại toàn bộ (JVM nóng): {sl.chu(nen)} s.")
    else:
        td = loai["td"]
        chinh["tang_dan"] = [{"muc": f"td{int(s)}", "so_vien_co_dot_moi": float(td[td["so"] == s]["so_vien_co_dot_moi"].mean()),
                              "tong_giay": sl.gop(td[td["so"] == s]["tong_giay"]),
                              "ty_le_so_toan_bo": td[td["so"] == s]["tong_giay"].mean() / nen["tb"] if nen else None}
                             for s in sorted(td["so"].unique())]
        cot = [(f"td{int(s)}", sl.gop(td[td["so"] == s]["tong_giay"])) for s in sorted(td["so"].unique())]
        doan.append("## Chạy tăng dần (dữ liệu gốc)\n\n" + bang_md(_bang_tang_dan(td, nen)) + "\n\nDựng lại toàn bộ (td_day_du, cùng "
                    + (f"điều kiện JVM nóng): {sl.chu(nen)} s." if nen else "điều kiện JVM nóng): **chưa đo**, chưa so được.")
                    + "\n\n" + _hinh_tang_dan(thu_muc, cot + ([("Toàn bộ", nen)] if nen else []))
                    + "\n\ntd1 = đúng 1 viện, còn lại là % số viện có đợt 3 mới. Viện chọn ngẫu nhiên (seed 42), mức nhỏ nằm trong mức "
                      "lớn; c2012 (hơn nửa số bệnh nhân) chỉ có mặt ở td100, nên xem cột *Dòng mới / dòng raw* chứ không chỉ % viện. "
                      "td100 vẫn chỉ có 1/3 số đợt là mới nhưng mọi viện đều phải dựng lại.")
    ghi_bao_cao(thu_muc, "E6", doan)
    return chinh

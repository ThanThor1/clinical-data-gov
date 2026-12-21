"""D - bảng và hình mô tả dữ liệu, chỉ đọc CSV."""

import pandas as pd

from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao, hinh
from experiments.chung.thong_ke import pt


def _so(df: pd.DataFrame, *cot) -> pd.DataFrame:
    for c in cot:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def _tong_quan(ng, vien, tep) -> tuple[str, dict]:
    dong, chinh = [], {}
    for n in ng["nguon"]:
        d, v, t = ng[ng["nguon"] == n].iloc[0], vien[vien["nguon"] == n], tep[tep["nguon"] == n]
        moi_vien = v["so_luot_icu"]
        k = {"so_vien": int(d["so_vien"]), "so_luot_icu": int(d["so_luot_icu"]),
             "so_nguoi": None if pd.isna(d["so_nguoi"]) else int(d["so_nguoi"]),
             "so_dot_gui": int(v["so_dot"].sum()), "so_lo": len(t),
             "luot_icu_moi_vien": {"min": int(moi_vien.min()), "trung_vi": float(moi_vien.median()),
                                   "max": int(moi_vien.max())}}
        for ma, co, tv in (("tu_vong_vien", "co_nhan_ra_vien", "tu_vong_vien"), ("tu_vong_icu", "co_nhan_ra_icu", "tu_vong_icu")):
            k[ma] = {"so": int(v[tv].sum()), "co_nhan": int(v[co].sum()),
                     "ty_le": float(v[tv].sum() / v[co].sum()) if v[co].sum() else None}
        chinh[n] = k
        dong.append({"Nguồn": n, "Viện": k["so_vien"], "Người bệnh": "không có mã người" if k["so_nguoi"] is None else k["so_nguoi"],
                     "Lượt ICU": k["so_luot_icu"], "Đợt gửi": k["so_dot_gui"], "Lô (tệp)": k["so_lo"],
                     "Lượt ICU mỗi viện (min / trung vị / max)": "{min} / {trung_vi:g} / {max}".format(**k["luot_icu_moi_vien"]),
                     "Tử vong trong viện": "{so}/{co_nhan} = ".format(**k["tu_vong_vien"]) + pt(k["tu_vong_vien"]["ty_le"]),
                     "Tử vong lúc ra ICU": "{so}/{co_nhan} = ".format(**k["tu_vong_icu"]) + pt(k["tu_vong_icu"]["ty_le"])})
    return bang_md(pd.DataFrame(dong)), chinh


def phan_tich(thu_muc: str, thu_nhanh: bool = False) -> dict:
    doan, chinh = [], {"thu_nhanh": thu_nhanh}
    ng, vien, tep = (doc_bang(thu_muc, f"D_{t}.csv") for t in ("nguon", "vien", "tep_raw"))
    if len(ng) and len(vien) and len(tep):
        _so(ng, "so_vien", "so_luot_icu", "so_nguoi")
        _so(vien, "so_dot", "so_luot_icu", "co_nhan_ra_vien", "tu_vong_vien", "co_nhan_ra_icu", "tu_vong_icu")
        _so(tep, "so_dong", "so_byte")
        bang, chinh["nguon"] = _tong_quan(ng, vien, tep)
        doan += ["## Quy mô theo nguồn", bang,
                 "Tỷ lệ tử vong tính trên các lượt có nhãn. Challenge 2012 chỉ có một nhãn (tử vong trong bệnh viện) được đưa vào "
                 "cả hai cột, nên cột \"lúc ra ICU\" của nguồn này không phải tử vong tại ICU."]
        g = tep.groupby(["nguon", "loai_bang"], sort=False)
        quy_mo = g.agg(so_lo=("so_dong", "size"), so_dong=("so_dong", "sum"), so_byte=("so_byte", "sum")).reset_index()
        chinh["bang_raw"] = quy_mo.to_dict("records")
        doan += ["## Bảng raw", bang_md(pd.DataFrame({
            "Nguồn": quy_mo["nguon"], "Bảng": "raw_" + quy_mo["loai_bang"], "Số lô": quy_mo["so_lo"],
            "Số dòng": quy_mo["so_dong"], "Dung lượng (MB)": (quy_mo["so_byte"] / 1e6).round(2)}))]

        def ve(ax):
            for n, d in vien.groupby("nguon", sort=False):
                if len(d) > 1:
                    ax.hist(d["so_luot_icu"], bins=min(30, len(d)), label=f"{n} ({len(d)} viện)")
            ax.set_xlabel("Số lượt nằm ICU của một viện")
            ax.set_ylabel("Số viện")
            if ax.get_legend_handles_labels()[0]:
                ax.legend()
        doan.append(hinh(thu_muc, "D_luot_icu_moi_vien", ve))
    trong = doc_bang(thu_muc, "D_o_trong.csv")
    if len(trong):
        _so(trong, "so_dong", "so_o_trong", "so_dong_thieu_cot")
        trong["khong_co_cot"] = trong["so_dong_thieu_cot"] == trong["so_dong"]
        trong["ty_le"] = ((trong["so_o_trong"] + trong["so_dong_thieu_cot"]) / trong["so_dong"]).where(trong["so_dong"] > 0)
        chinh["o_trong"] = trong[["nguon", "loai_bang", "cot", "ty_le", "khong_co_cot"]].to_dict("records")
        cac_nguon = list(dict.fromkeys(trong["nguon"]))
        dong = []
        for (loai, cot), d in trong.groupby(["loai_bang", "cot"], sort=False):
            r = d.set_index("nguon")
            dong.append({"Bảng": f"raw_{loai}", "Cột": cot, "Bắt buộc": "có" if d["bat_buoc"].iloc[0] == "True" else "không",
                         **{n: "-" if n not in r.index else "không có cột" if r.loc[n, "khong_co_cot"]
                            else pt(r.loc[n, "ty_le"]) for n in cac_nguon}})
        doan += ["## Tỷ lệ ô trống ở các cột của hợp đồng raw", bang_md(pd.DataFrame(dong)),
                 "Ở bảng APACHE của eICU, thành phần GCS không đánh giá được ghi là -1, không tính là ô trống."]

        def ve_trong(ax):
            co = trong[~trong["khong_co_cot"] & (trong["ty_le"] > 0)]
            ten = list(dict.fromkeys(co["loai_bang"] + "." + co["cot"]))
            for i, n in enumerate(cac_nguon):
                d = co[co["nguon"] == n]
                vt = [ten.index(x) + (i - (len(cac_nguon) - 1) / 2) * 0.4 for x in d["loai_bang"] + "." + d["cot"]]
                ax.barh(vt, d["ty_le"] * 100, height=0.38, label=n)
            ax.set_yticks(range(len(ten)), ten, fontsize=7)
            ax.invert_yaxis()
            ax.set_xlabel("% ô trống")
            ax.legend()
        doan.append(hinh(thu_muc, "D_o_trong", ve_trong, cao=5))
    lo, xau = doc_bang(thu_muc, "D_lo.csv"), doc_bang(thu_muc, "D_lo_bat_thuong.csv")
    if len(lo):
        dem = lo.groupby(["nguon", "loai_bang", "trang_thai"], sort=False).size().unstack(fill_value=0).reset_index()
        chan = xau[xau["muc"] == "CHAN"] if len(xau) else xau
        chinh["lo"] = {"tong": len(lo), **{k: int(v) for k, v in lo["trang_thai"].value_counts().items()},
                       "chan_tu_nhien": len(chan), "canh_bao": int((xau["muc"] == "CANH_BAO").sum()) if len(xau) else 0}
        doan += ["## Trạng thái lô sau một lần chạy sạch", bang_md(dem)]
        if len(xau):
            ly_do = xau.groupby(["nguon", "loai_bang", "muc", "vi_pham"], sort=False).size().rename("so_lo").reset_index()
            chinh["lo"]["ly_do"] = ly_do.to_dict("records")
            doan += ["### Lô bị chặn / bỏ qua / cảnh báo tự nhiên (không có lỗi tiêm vào)", bang_md(ly_do.rename(columns={
                "nguon": "Nguồn", "loai_bang": "Bảng", "muc": "Kết quả", "vi_pham": "Vi phạm / mức (cột)", "so_lo": "Số lô"}))]
    ai = doc_bang(thu_muc, "D_ai_ready.csv")
    if len(ai):
        _so(ai, "so_dong")
        b = ai.pivot_table(index="bang", columns="nguon", values="so_dong", aggfunc="sum", fill_value=0, sort=False)
        b["tổng"] = b.sum(axis=1)
        chinh["ai_ready"] = {t: {n: int(x) for n, x in r.items()} for t, r in b.iterrows()}
        doan += ["## Số dòng AI-ready sau một lần chạy sạch", bang_md(b.reset_index())]
    ghi_bao_cao(thu_muc, "D", doan or ["Chưa có số liệu."])
    return chinh

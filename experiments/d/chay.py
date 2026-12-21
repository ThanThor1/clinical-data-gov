"""D - Mô tả dữ liệu thực nghiệm theo từng nguồn: quy mô, ô trống, nhãn, số lô bị chặn tự nhiên, số dòng AI-ready."""

import io

from experiments.chung import danh_gia as dg
from experiments.chung.moi_truong import MoiTruong

BANG_AI = tuple(dg.BANG_AI[t] for t in ("patient", "vital", "lab"))


# ---------------------------------------------------------------------------
# Đếm trên bảng raw (toàn chuỗi, thuần pandas)
# ---------------------------------------------------------------------------

def doc_chuoi(du_lieu: bytes):
    """CSV raw thành DataFrame toàn chuỗi; ô trống hoặc chỉ có khoảng trắng -> ''."""
    import pandas as pd

    return pd.read_csv(io.BytesIO(du_lieu), dtype=str, keep_default_na=False).apply(lambda c: c.str.strip())


def dem_o_trong(df, cac_cot: list[str]) -> dict[str, tuple[int, int]]:
    """{cột hợp đồng: (số ô trống trong tệp có cột, số dòng thiếu hẳn cột)}."""
    return {c: (int((df[c] == "").sum()), 0) if c in df.columns else (0, len(df)) for c in cac_cot}


def tom_tat_vien(cac_df: list) -> dict:
    """Số lượt ICU, số người và nhãn của một viện từ các tệp patient.csv (mỗi đợt một tệp)."""
    import pandas as pd

    df = pd.concat(cac_df, ignore_index=True)

    def nhan(cot):
        co = df[cot][df[cot] != ""] if cot in df.columns else pd.Series(dtype=str)
        return int(len(co)), int((co == "Expired").sum())

    nguoi = set(df["uniquepid"]) - {""} if "uniquepid" in df.columns else set()
    vien, icu = nhan("hospitaldischargestatus"), nhan("unitdischargestatus")
    return {"so_luot_icu": int(df["patientunitstayid"].nunique()), "so_nguoi": len(nguoi) if nguoi else "",
            "co_nhan_ra_vien": vien[0], "tu_vong_vien": vien[1], "co_nhan_ra_icu": icu[0], "tu_vong_icu": icu[1],
            "_nguoi": nguoi}


# ---------------------------------------------------------------------------
# Các đơn vị
# ---------------------------------------------------------------------------

def quet_raw(mt: MoiTruong) -> dict:
    """Đọc mọi tệp raw một lượt."""
    import lake
    from governance_client.hop_dong import find_contract, source_of_hospital
    from pipeline.ingest_raw import FILE_THEO_LOAI
    from pipeline.split_snapshots import danh_sach_vien

    hop_dong = {loai: find_contract(f"raw_{loai}_hospital_x")["columns"] for loai in FILE_THEO_LOAI}
    tep, cac_vien, trong, nguoi = [], [], {}, {}
    for vien in danh_sach_vien(mt.raw):
        nguon = source_of_hospital(vien)["name"]
        thu_muc = lake.join(mt.raw, f"hospital_{vien}")
        cac_dot, benh_nhan = sorted(lake.listdir(thu_muc)), []
        for dot in cac_dot:
            for loai, ten in FILE_THEO_LOAI.items():
                duong = lake.join(thu_muc, dot, ten)
                if not lake.isfile(duong):
                    continue
                with lake.open(duong, "rb") as f:
                    du_lieu = f.read()
                df = doc_chuoi(du_lieu)
                tep.append({"nguon": nguon, "vien": vien, "dot": dot, "loai_bang": loai, "so_dong": len(df),
                            "so_byte": len(du_lieu)})
                for cot, (so_trong, thieu) in dem_o_trong(df, list(hop_dong[loai])).items():
                    t = trong.setdefault((nguon, loai, cot), [0, 0, 0])
                    t[0] += len(df)
                    t[1] += so_trong
                    t[2] += thieu
                if loai == "patient":
                    benh_nhan.append(df)
        tt = tom_tat_vien(benh_nhan)
        nguoi.setdefault(nguon, set()).update(tt.pop("_nguoi"))
        cac_vien.append({"nguon": nguon, "vien": vien, "so_dot": len(cac_dot), **tt})
    return {"D_tep_raw.csv": tep, "D_vien.csv": cac_vien,
            "D_nguon.csv": [{"nguon": n, "so_vien": sum(v["nguon"] == n for v in cac_vien),
                             "so_luot_icu": sum(v["so_luot_icu"] for v in cac_vien if v["nguon"] == n),
                             # đếm trên cả nguồn: một người có thể nằm ở nhiều viện
                             "so_nguoi": len(ds) if ds else ""} for n, ds in nguoi.items()],
            "D_o_trong.csv": [{"nguon": n, "loai_bang": loai, "cot": cot,
                               "bat_buoc": bool(hop_dong[loai][cot].get("required")), "so_dong": d, "so_o_trong": t,
                               "so_dong_thieu_cot": thieu} for (n, loai, cot), (d, t, thieu) in trong.items()]}


def _nguon_cua_lo(lo: str) -> str:
    from governance_client.hop_dong import source_of_hospital

    return source_of_hospital(lo.split("/")[0][len("hospital_"):])["name"]


def chay_sach(mt: MoiTruong) -> dict:
    """Một lần chạy sạch: trạng thái từng lô, lô bất thường tự nhiên, số dòng 3 bảng AI-ready theo nguồn."""
    import lake
    from experiments.e1.chay import chay_tham_chieu

    tc = chay_tham_chieu(mt, "D")
    bang_ai, nguon_cua = [], None
    for bang in BANG_AI:
        dt = lake.delta_table(lake.join(mt.ai, bang))
        if nguon_cua is None:                                   # encounters: patient_hash -> nguồn
            df = dt.to_pandas(columns=["patient_hash", "source_system"])
            nguon_cua = df.set_index("patient_hash")["source_system"]
            theo_nguon = df["source_system"].value_counts()
        else:
            theo_nguon = dt.to_pandas(columns=["patient_hash"])["patient_hash"].map(nguon_cua).value_counts(dropna=False)
        bang_ai += [{"bang": bang, "nguon": str(n), "so_dong": int(so)} for n, so in theo_nguon.items()]
    d = tc["dong"]
    return {"D_lo.csv": [{"nguon": _nguon_cua_lo(x["lo"]), **{k: x[k] for k in ("loai_bang", "lo", "so_dong", "trang_thai")}}
                         for x in tc["lo"]],
            "D_lo_bat_thuong.csv": [{"nguon": _nguon_cua_lo(x["lo"]), **x} for x in tc["tu_nhien"]],
            "D_vi_pham.csv": tc["vi_pham"], "D_ai_ready.csv": bang_ai,
            "D_lan_chay.csv": [{"run_id": d["run_id"], "thoi_gian_s": d["thoi_gian_s"],
                                "trang_thai_run": d["trang_thai_run"]}]}


def chay(khung, thu_nhanh: bool, **_) -> None:
    mt = MoiTruong("nhanh_d" if thu_nhanh else "d", "sqlite", tep_log=khung.duong("chay.log"))
    khung.khoi_phuc = lambda: mt.khoi_phuc(tat_ca=True)
    khung.bo_that_bai("quet_raw", "chay_sach")
    khung.dat_ke_hoach(["quet_raw", "chay_sach"])
    try:
        mt.chuan_bi(mt.vien_thu_nhanh(("c2012",)) if thu_nhanh else None)
        khung.nhat_ky(f"Khởi động: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}")
        khung.chay_don_vi("quet_raw", lambda: quet_raw(mt))
        khung.chay_don_vi("chay_sach", lambda: chay_sach(mt))
    finally:
        mt.ket_thuc()



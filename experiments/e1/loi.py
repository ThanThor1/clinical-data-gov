"""
Hàm tiêm lỗi của E1 / E2, trên bộ nhớ ({tên tệp: DataFrame}). Lỗi cấu trúc và glucose_mmol gọi thẳng
pipeline.inject_errors.lam_hong; hai lỗi giá trị theo đúng cách làm của lam_hong (cùng cột, cùng cách chọn dòng) nhưng có tham số
cường độ; can_nang_pound_nguon là lỗi mới (viện gửi cân nặng theo pound).
"""

import math

import pandas as pd

LOI_CAU_TRUC = ("doi_ten", "doi_kieu", "xoa_cot")
LOI_GIA_TRI = ("nhip_tim_500", "thieu_can_nang")
LOI_DON_VI = ("glucose_mmol", "can_nang_pound_nguon")
LOI_CODE = ("can_nang_pound", "dao_nhan_ra_vien")
CUONG_DO = ("duoi", "vua", "xa")
NHOM_LOI = {**dict.fromkeys(LOI_CAU_TRUC, "cau_truc"), **dict.fromkeys(LOI_GIA_TRI, "gia_tri"),
            **dict.fromkeys(LOI_DON_VI, "don_vi"), **dict.fromkeys(LOI_CODE, "code")}
TEP = {"doi_ten": "patient.csv", "doi_kieu": "patient.csv", "xoa_cot": "patient.csv", "thieu_can_nang": "patient.csv",
       "can_nang_pound_nguon": "patient.csv", "nhip_tim_500": "vitalPeriodic.csv", "glucose_mmol": "lab.csv"}
LOAI_BANG = {"patient.csv": "patient", "vitalPeriodic.csv": "vital", "lab.csv": "lab"}
BANG_AI = {"patient": "ai_ready_encounters", "vital": "ai_ready_vitals", "lab": "ai_ready_labs"}
KG_SANG_POUND = 2.20462


def so_dong_nhip_tim(n: int, cuong_do: str, nguong_pct: float = 1.0, toi_thieu: int = 5) -> int:
    """Số dòng đặt nhịp tim 500 trong lô n dòng. Chặn khi > nguong_pct % VÀ >= toi_thieu dòng."""
    vua = max(math.floor(n * nguong_pct / 100) + 1, toi_thieu)
    so = {"duoi": math.floor(n * nguong_pct / 100 / 2), "vua": vua,
          "xa": max(math.ceil(n * nguong_pct * 5 / 100), 2 * vua)}[cuong_do]
    return min(max(so, 1), n)


def so_o_xoa_can_nang(n: int, co_san: int, cuong_do: str, max_null_pct: float = 40.0, toi_thieu: int = 5) -> int:
    """
    Số ô cân nặng xóa THÊM trong lô n dòng đã có sẵn `co_san` ô trống, để tổng số ô trống đạt: duoi = 7/8 ngưỡng (35%);
    vua = ít nhất để vượt ngưỡng và đủ `toi_thieu` ô; xa = 2 lần ngưỡng (80%). Luôn xóa ít nhất 1 ô (nếu còn ô có giá trị).
    """
    vua = max(math.floor(n * max_null_pct / 100) + 1, toi_thieu)
    dich = {"duoi": math.floor(n * max_null_pct / 100 * 7 / 8), "vua": vua,
            "xa": max(math.ceil(n * max_null_pct * 2 / 100), vua + 1)}[cuong_do]
    return min(max(min(dich, n) - co_san, 1), n - co_san)


def tiem(tep: dict, loai: str, cuong_do: str = "", seed: int = 42, nguong: dict | None = None) -> dict:
    """
    Sửa `tep` tại chỗ. Trả về {"tep": tên tệp đã đổi, "so_dong_lo", "so_o_sua", "mo_ta"}. Lô không tiêm được -> ValueError.
    nguong: {"ty_le_dong_pct", "max_null_pct", "toi_thieu"} đọc từ hợp đồng (mặc định 1%, 40%, 5).
    """
    from pipeline.inject_errors import lam_hong

    ng = {"ty_le_dong_pct": 1.0, "max_null_pct": 40.0, "toi_thieu": 5, **(nguong or {})}
    ten = TEP[loai]
    df = tep.get(ten)
    if df is None or df.empty:
        raise ValueError(f"lô không có {ten}")
    n = len(df)
    if loai == "nhip_tim_500":
        so = so_dong_nhip_tim(n, cuong_do, ng["ty_le_dong_pct"], ng["toi_thieu"])
        df.loc[df.sample(n=so, random_state=seed).index, "heartrate"] = 500
        mo_ta = f"nhịp tim 500 cho {so}/{n} dòng"
    elif loai == "thieu_can_nang":
        co_san = int(df["admissionweight"].isna().sum())
        so = so_o_xoa_can_nang(n, co_san, cuong_do, ng["max_null_pct"], ng["toi_thieu"])
        co = df.index[df["admissionweight"].notna()]
        if so <= 0:
            raise ValueError("lô không còn ô cân nặng nào để xóa")
        df.loc[pd.Series(co, index=co).sample(n=so, random_state=seed).index, "admissionweight"] = pd.NA
        mo_ta = f"xóa {so} ô cân nặng, tổng trống {co_san + so}/{n}"
    elif loai == "can_nang_pound_nguon":
        so = int(df["admissionweight"].notna().sum())
        if not so:
            raise ValueError("lô không có cân nặng")
        df["admissionweight"] = (df["admissionweight"] * KG_SANG_POUND).round(1)
        # Số bệnh nhân: gate3 B1 chỉ xét lô có >= 10 bệnh nhân có biến đó (phân tích cần để nêu nguyên nhân lọt)
        mo_ta = f"cân nặng x{KG_SANG_POUND} cho {so}/{n} dòng ({so} bệnh nhân)"
    else:
        truoc = df.copy()
        mo_ta = lam_hong(loai, tep, seed)
        if mo_ta is None:
            raise ValueError(f"lô không có dữ liệu để gây lỗi {loai}")
        if loai == "glucose_mmol":
            from pipeline.inject_errors import TEN_GLUCOSE

            la = truoc["labname"].astype(str).str.strip().str.lower().isin(TEN_GLUCOSE)
            so = int(la.sum())
            so_bn = truoc.loc[la & truoc["labresult"].notna(), "patientunitstayid"].nunique()
            mo_ta += f" ({so_bn} bệnh nhân)"
        elif loai == "doi_kieu":
            so = int(truoc["admissionweight"].notna().sum())       # ô trống vẫn trống
        else:
            so = n
    return {"tep": ten, "so_dong_lo": n, "so_o_sua": so, "mo_ta": mo_ta}

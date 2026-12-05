"""
gate3 - AI READINESS: kiểm tra MỨC BỘ DỮ LIỆU trước khi một bảng được lên tầng AI-ready.

gate1 / gate2 xét TỪNG DÒNG của một lô raw (đúng kiểu, trong khoảng, không trống quá ngưỡng). Một bộ dữ liệu mà dòng
nào cũng hợp lệ vẫn có thể không dùng được: một bệnh viện gửi glucose theo mmol/L (6,8 vẫn hợp lệ từng dòng), nhãn
bị đảo (vẫn là 0/1), cùng một người xuất hiện nhiều lần, tổ hợp tuổi + giới đủ hiếm để nhận ra người bệnh.
gate3 kiểm tra cả bộ dữ liệu cho hai mục tiêu của tầng AI-ready, KHÔNG xét tới đặc trưng (feature) của mô hình:

  A. Che danh tính
     A0. Quyền riêng tư (governance/privacy.py): không cột định danh (sensitive: true ở bất kỳ hợp đồng nào), không
         cột ngoài hợp đồng -> BREAKING. Mã bệnh nhân và mã người đã được thay bằng HMAC: patient_hash, person_hash.
     A1. k-anonymity trên các cột gần định danh (quasi_identifiers): dòng thuộc tổ hợp < k_min người -> WARNING.
  B. Dùng tốt cho học máy
     B1. Phân phối nhất quán giữa các LÔ gửi: trung vị (theo bệnh nhân) của mỗi biến trong lô so với toàn hệ thống.
         Lệch >= 3 lần -> BREAKING (cỡ của sai đơn vị: glucose mg/dL / mmol/L = 18), >= 2 lần -> WARNING.
         Chỉ xét lô có >= 10 bệnh nhân có biến đó. Trên dữ liệu thật (eICU 186 viện + Challenge 2012, 2.277 cặp
         lô x biến) ngưỡng 3 lần không chặn oan lô nào.
     B2. Tỷ lệ nhãn dương ngoài khoảng tham chiếu (toàn bảng / theo nguồn, >= 200 dòng) -> BREAKING
         (nghi đảo nhãn hoặc ánh xạ nhãn sai).
     B3. Nhãn mâu thuẫn: tử vong lúc ra ICU nhưng ra viện còn sống.        } luật tỷ lệ của gate2: BREAKING khi
     B4. Nhãn thiếu nhưng bị gán 0 (label_missing: zero).                   } > 1% số dòng và >= min_bad_rows dòng
     B5. Bản ghi trùng (patient_hash lặp) -> BREAKING.
     B6. Một NGƯỜI nhiều lượt nằm ICU -> WARNING: khi chia train / test phải tách theo person_hash.
  Datasheet (chỉ mô tả, không đạt / trượt): mục đích, định nghĩa nhãn, nguồn, giấy phép, thời gian thu thập, hạn chế,
  từ điển cột, số dòng và nhãn dương theo nguồn / giới / nhóm tuổi.

Phát hiện trên tầng standardized (B1, B3, B6) là của dữ liệu nguồn, không của riêng bảng AI-ready nào: chúng được
ghi vào đúng bảng standardized và chỉ MỘT lần mỗi lần chạy (lineage vẫn chỉ ra mọi bảng AI-ready bị ảnh hưởng);
mỗi bảng AI-ready vẫn bị chặn nếu phát hiện đó là BREAKING.
Mỗi lần chạy ghi một báo cáo kèm datasheet vào bảng readiness_reports - kể cả khi bị chặn - và hiện trên dashboard.

Hàm chính: check_readiness(ten_bang, bang_ai, dau_vao, db_path) -> (đạt?, danh sách lỗi, báo cáo)
"""

import json
from functools import reduce
from typing import Optional

import pandas as pd

from catalog_access import get_audit_context, log_event
from catalog_access.init_db import get_db_connection, now_str
from governance.contracts import MIN_DONG_LOI_MAC_DINH, contract_label, find_contract
from governance.privacy import check_privacy
from governance.sources import load_sources
from governance.violation_engine import report_violation

NGUONG_LECH_CHAN = 3.0          # B1: lệch >= 3 lần -> chặn
NGUONG_LECH_CANH_BAO = 2.0      # B1: lệch >= 2 lần -> cảnh báo
MIN_BN_LO = 10                  # B1: lô có ít nhất chừng ấy bệnh nhân có biến đó mới so
MIN_MAU_NHAN = 200              # B2: ít dòng hơn thì tỷ lệ nhãn dao động ngẫu nhiên lớn, không đánh giá
NGUONG_TY_LE_DONG = 1.0         # B3, B4: luật tỷ lệ giống gate2 (% số dòng)
NHOM_TUOI = ((18, 44, "18-44"), (45, 64, "45-64"), (65, 79, "65-79"), (80, 200, "80+"))

KET_QUA = {"PASS": "ĐẠT", "WARNING": "CẢNH BÁO", "BREAKING": "CHẶN", "SKIPPED": "BỎ QUA", "INFO": "THÔNG TIN"}


# ---------------------------------------------------------------------------
# Hàm phụ
# ---------------------------------------------------------------------------

def _van_de(error_type: str, severity: str, message: str, column: Optional[str] = None,
            key: Optional[str] = None, bang: Optional[str] = None) -> dict:
    """
    Một phát hiện. key: khóa ổn định giữa các lần chạy (chữ ký để chấp nhận rủi ro). bang: bảng standardized nơi phát
    hiện (ghi vi phạm vào bảng đó, một lần mỗi lần chạy); None = phát hiện của chính bảng AI-ready.
    """
    return {"error_type": error_type, "severity": severity, "column": column, "message": message, "key": key,
            "bang": bang}


def _ti_le_lech(a: float, b: float) -> Optional[float]:
    """Hai trung vị lệch nhau bao nhiêu lần (>= 1). Không so được (<= 0, trống) -> None."""
    if a is None or b is None or pd.isna(a) or pd.isna(b) or a <= 0 or b <= 0:
        return None
    return max(a, b) / min(a, b)


def _muc_theo_ty_le(so_loi: int, tong: int, toi_thieu: int) -> str:
    """Luật của gate2: > 1% số dòng VÀ >= toi_thieu dòng -> BREAKING, có lỗi -> WARNING, không có -> PASS."""
    if so_loi == 0 or tong == 0:
        return "PASS"
    return "BREAKING" if so_loi / tong * 100 > NGUONG_TY_LE_DONG and so_loi >= toi_thieu else "WARNING"


def _nhom_tuoi_col(cot):
    from pyspark.sql import functions as F

    ket_qua = F.lit(None).cast("string")
    for thap, cao, nhan in reversed(NHOM_TUOI):
        ket_qua = F.when(cot.between(thap, cao), F.lit(nhan)).otherwise(ket_qua)
    return ket_qua


# ---------------------------------------------------------------------------
# B1. Phân phối nhất quán giữa các lô gửi (tầng standardized)
# ---------------------------------------------------------------------------

def per_patient_values(dau_vao: dict, consistency: dict, nhom_xet_nghiem: dict) -> pd.DataFrame:
    """
    (Spark) Trung vị của mỗi biến theo từng bệnh nhân, dạng dài: bang, bien, source_hospital, source_batch,
    patient_id, gia_tri. Bảng lab: lab_name (chữ thường) gom theo `nhom_xet_nghiem` (ví dụ 'bedside glucose' ->
    glucose). Kết quả nhỏ (số bệnh nhân x số biến) nên trả về pandas.
    """
    from pyspark.sql import functions as F

    khoa = ["patient_id", "source_hospital", "source_batch"]
    cac_phan = []
    for ten_bang, cac_bien in (consistency or {}).items():
        df = dau_vao.get(ten_bang)
        if df is None or not set(khoa) <= set(df.columns):
            continue
        if ten_bang == "standardized_labs":
            ten = F.lower(F.trim(F.col("lab_name")))
            nhom = F.lit(None).cast("string")
            for ten_goc, ten_nhom in nhom_xet_nghiem.items():
                if ten_nhom in cac_bien:
                    nhom = F.when(ten == ten_goc, F.lit(ten_nhom)).otherwise(nhom)
            phan = df.select(*khoa, nhom.alias("bien"), F.col("lab_value").cast("double").alias("gia_tri"))
        else:
            co = [b for b in cac_bien if b in df.columns]
            if not co:
                continue
            mang = F.array(*[F.struct(F.lit(b).alias("bien"), F.col(b).cast("double").alias("gia_tri")) for b in co])
            phan = df.select(*khoa, F.explode(mang).alias("_x")).select(*khoa, "_x.bien", "_x.gia_tri")
        cac_phan.append(phan.where(F.col("bien").isNotNull() & F.col("gia_tri").isNotNull())
                        .withColumn("bang", F.lit(ten_bang)))
    if not cac_phan:
        return pd.DataFrame(columns=["bang", "bien", *khoa, "gia_tri"])
    tat_ca = reduce(lambda a, b: a.unionByName(b), cac_phan)
    return (tat_ca.groupBy("bang", "bien", *khoa).agg(F.percentile_approx("gia_tri", 0.5).alias("gia_tri"))
            .toPandas())


def evaluate_consistency(pp: pd.DataFrame) -> tuple[list[dict], list[dict]]:
    """
    So trung vị (theo bệnh nhân) của mỗi biến trong từng lô gửi với toàn hệ thống.
    Trả về (vấn đề, bảng chi tiết các lô lệch cho báo cáo).
    """
    van_de, chi_tiet = [], []
    if pp.empty:
        return van_de, chi_tiet
    if "bang" not in pp:
        pp = pp.assign(bang=None)
    toan_bo = pp.groupby("bien")["gia_tri"].median()
    lo = (pp.groupby(["bang", "bien", "source_batch"], dropna=False)["gia_tri"]
          .agg(trung_vi="median", so_bn="size").reset_index())
    for r in lo.itertuples(index=False):
        lech = _ti_le_lech(r.trung_vi, toan_bo[r.bien]) if r.so_bn >= MIN_BN_LO else None
        if lech is None or lech < NGUONG_LECH_CANH_BAO:
            continue
        muc = "BREAKING" if lech >= NGUONG_LECH_CHAN else "WARNING"
        chi_tiet.append({"pham_vi": "lô", "doi_tuong": r.source_batch, "bien": r.bien, "trung_vi": round(r.trung_vi, 3),
                         "tham_chieu": round(float(toan_bo[r.bien]), 3), "lech_lan": round(lech, 2),
                         "so_benh_nhan": int(r.so_bn), "muc": muc})
        ly_do = "nghi sai đơn vị đo / mã hóa khác" if muc == "BREAKING" else "quần thể hoặc cách đo khác, cần xem lại"
        van_de.append(_van_de(
            "DISTRIBUTION_INCONSISTENCY", muc,
            f"Lô {r.source_batch}: trung vị '{r.bien}' theo bệnh nhân = {r.trung_vi:g}, toàn hệ thống = "
            f"{toan_bo[r.bien]:g} (lệch {lech:.1f} lần, {r.so_bn} bệnh nhân) - {ly_do}",
            key=f"{r.bien}@{r.source_batch}", bang=r.bang if isinstance(r.bang, str) else None))
    return van_de, chi_tiet


# ---------------------------------------------------------------------------
# B3, B4, B6. Nhãn và một người nhiều lượt (tầng standardized)
# ---------------------------------------------------------------------------

def _dem_dau_vao(dau_vao: dict, cau_hinh: dict) -> dict:
    """(Spark) Số đếm trên standardized_patients: nhãn thiếu, nhãn mâu thuẫn, người nhiều lượt nằm ICU."""
    from pyspark.sql import functions as F

    bn = dau_vao.get("standardized_patients")
    if bn is None:
        return {}
    cot = set(bn.columns)
    nhan_goc = cau_hinh.get("label_source_column")
    phep_dem = [F.count(F.lit(1)).alias("tong")]
    if nhan_goc in cot:
        phep_dem.append(F.sum(F.when(~F.col(nhan_goc).isin("Alive", "Expired") | F.col(nhan_goc).isNull(), 1)
                              .otherwise(0)).alias("nhan_thieu"))
    if {"unitdischargestatus", "hospitaldischargestatus"} <= cot:
        phep_dem.append(F.sum(F.when((F.col("unitdischargestatus") == "Expired")
                                     & (F.col("hospitaldischargestatus") == "Alive"), 1).otherwise(0))
                        .alias("nhan_mau_thuan"))
    dem = bn.agg(*phep_dem).first().asDict()

    if "person_id" in cot:
        co_ma = bn.where(F.col("person_id").isNotNull() & (F.trim(F.col("person_id")) != ""))
        r = (co_ma.groupBy("person_id").count()
             .agg(F.sum(F.col("count")).alias("co_ma_nguoi"),
                  F.sum(F.when(F.col("count") > 1, 1).otherwise(0)).alias("nguoi_nhieu_luot"),
                  F.sum(F.when(F.col("count") > 1, F.col("count")).otherwise(0)).alias("luot_cua_nguoi_nhieu_luot"),
                  F.max("count").alias("nhieu_luot_nhat")).first())
        dem.update(r.asDict())
    return {k: (int(v) if v is not None else 0) for k, v in dem.items()}


def evaluate_inputs(dem: dict, cau_hinh: dict, toi_thieu: int) -> tuple[list[dict], list[tuple]]:
    """Từ các số đếm của _dem_dau_vao: (vấn đề, mục kiểm tra cho báo cáo)."""
    van_de, muc = [], []
    tong = dem.get("tong", 0)

    if "nhan_mau_thuan" in dem:                                                  # B3
        so = dem["nhan_mau_thuan"]
        ket_qua = _muc_theo_ty_le(so, tong, toi_thieu)
        mo_ta = f"{so}/{tong} lượt tử vong lúc ra ICU nhưng ra viện còn sống"
        muc.append(("Nhãn", "Nhãn mâu thuẫn (ICU / bệnh viện)", ket_qua, mo_ta))
        if ket_qua != "PASS":
            van_de.append(_van_de("LABEL_INTEGRITY", ket_qua, mo_ta + " - nhãn của các lượt này không đáng tin",
                                  key="nhan_mau_thuan", bang="standardized_patients"))

    if "nhan_thieu" in dem:                                                      # B4
        so = dem["nhan_thieu"]
        if cau_hinh.get("label_missing") == "zero":
            ket_qua = _muc_theo_ty_le(so, tong, toi_thieu)
            mo_ta = f"{so}/{tong} lượt không có {cau_hinh['label_source_column']} nhưng bị gán nhãn 0"
            if ket_qua != "PASS":
                van_de.append(_van_de("LABEL_INTEGRITY", ket_qua, mo_ta + " (coi như còn sống)", key="nhan_thieu"))
        else:
            ket_qua = "INFO" if so else "PASS"
            mo_ta = f"{so}/{tong} lượt không có {cau_hinh.get('label_source_column')} - đã loại khỏi bảng"
        muc.append(("Nhãn", "Nhãn thiếu", ket_qua, mo_ta))

    if "co_ma_nguoi" in dem:                                                     # B6
        nguoi, luot, co_ma = dem["nguoi_nhieu_luot"], dem["luot_cua_nguoi_nhieu_luot"], dem["co_ma_nguoi"]
        khong_ma = tong - co_ma
        mo_ta = (f"{luot}/{co_ma} lượt có mã người thuộc {nguoi} người nằm ICU nhiều lượt "
                 f"(nhiều nhất {dem['nhieu_luot_nhat']} lượt)"
                 + (f"; {khong_ma} lượt của nguồn không ghi mã người" if khong_ma else ""))
        muc.append(("Học máy", "Một người nhiều lượt nằm ICU", "WARNING" if nguoi else "PASS", mo_ta))
        if nguoi:
            van_de.append(_van_de("MULTIPLE_STAYS", "WARNING",
                                  mo_ta + ": khi chia train / test phải tách theo NGƯỜI (cột person_hash) để tránh rò rỉ",
                                  bang="standardized_patients"))
    return van_de, muc


# ---------------------------------------------------------------------------
# A1, B2, B5 + datasheet. Trên chính bảng AI-ready
# ---------------------------------------------------------------------------

def _nhan_theo_nguon(bang_ai, nhan: str) -> pd.DataFrame:
    """(Spark) Số dòng và số nhãn dương theo hệ thống nguồn (bảng không có source_system -> một nhóm '(toàn bảng)')."""
    from pyspark.sql import functions as F

    nguon = F.col("source_system") if "source_system" in bang_ai.columns else F.lit("(toàn bảng)")
    kq = (bang_ai.groupBy(nguon.alias("nguon"))
          .agg(F.count(F.lit(1)).alias("so_dong"), F.sum(F.col(nhan)).alias("so_duong")).toPandas())
    kq["so_duong"] = kq["so_duong"].fillna(0).astype(int)
    return kq


def _so_dong_trung(bang_ai) -> int:
    """(Spark) Số dòng có patient_hash lặp."""
    from pyspark.sql import functions as F

    if "patient_hash" not in bang_ai.columns:
        return 0
    return int(bang_ai.agg(F.count(F.lit(1)) - F.countDistinct("patient_hash")).first()[0] or 0)


def _so_dong_hiem(bang_ai, cac_cot: list[str], k: int) -> tuple[int, int]:
    """(Spark) (số dòng thuộc tổ hợp `cac_cot` xuất hiện dưới k lần, số tổ hợp)."""
    from pyspark.sql import functions as F

    r = (bang_ai.groupBy(*cac_cot).count()
         .agg(F.sum(F.when(F.col("count") < k, F.col("count")).otherwise(0)), F.count(F.lit(1))).first())
    return int(r[0] or 0), int(r[1])


def _k_anonymity(bang_ai, cau_hinh: dict) -> Optional[dict]:
    """(Spark) k-anonymity trên các cột gần định danh; thêm số dòng hiếm nếu gộp tuổi theo nhóm 5 năm."""
    from pyspark.sql import functions as F

    qi = [c for c in cau_hinh.get("quasi_identifiers", []) if c in bang_ai.columns]
    if not qi:
        return None
    k = int(cau_hinh.get("k_min", 5))
    hiem, so_nhom = _so_dong_hiem(bang_ai, qi, k)
    kq = {"cot": qi, "k": k, "dong_hiem": hiem, "so_nhom": so_nhom}
    if "age" in qi:
        gop_tuoi = bang_ai.withColumn("age", (F.floor(F.col("age") / 5) * 5).cast("int"))
        kq["dong_hiem_khi_gop_tuoi_5_nam"] = _so_dong_hiem(gop_tuoi, qi, k)[0]
    return kq


def _cac_chieu_nhom_con(cot: list[str]) -> list[tuple]:
    """Các chiều chia nhóm con có trong bảng: [(tên chiều, biểu thức Spark)] - nguồn, giới, nhóm tuổi."""
    from pyspark.sql import functions as F

    chieu = [("Nguồn", F.col("source_system"))] if "source_system" in cot else []
    if "male_sex" in cot:
        chieu.append(("Giới", F.when(F.col("male_sex") == 1, "Nam").when(F.col("male_sex") == 0, "Nữ")
                      .otherwise("Không rõ")))
    elif "gender" in cot:
        chieu.append(("Giới", F.when(F.col("gender") == "M", "Nam").when(F.col("gender") == "F", "Nữ")
                      .otherwise("Không rõ")))
    if "age" in cot:
        chieu.append(("Nhóm tuổi", F.coalesce(_nhom_tuoi_col(F.col("age")), F.lit("Không rõ"))))
    return chieu


def _nhom_con(bang_ai, nhan: str) -> list[dict]:
    """(Spark) Số dòng và nhãn dương theo từng nhóm con (nguồn, giới, nhóm tuổi) - cho datasheet."""
    from pyspark.sql import functions as F

    kq = []
    for ten_chieu, bieu_thuc in _cac_chieu_nhom_con(bang_ai.columns):
        for r in (bang_ai.groupBy(bieu_thuc.alias("nhom"))
                  .agg(F.count(F.lit(1)).alias("so_dong"), F.sum(F.col(nhan)).alias("so_duong"))
                  .orderBy("nhom").collect()):
            kq.append({"chieu": ten_chieu, "nhom": r["nhom"], "so_dong": int(r["so_dong"]),
                       "so_duong": int(r["so_duong"] or 0)})
    return kq


def _thong_ke_bang_ai(bang_ai, cau_hinh: dict) -> dict:
    """(Spark) Mọi số liệu cần cho kiểm tra trên chính bảng AI-ready."""
    nhan = cau_hinh["label"]
    return {"theo_nguon": _nhan_theo_nguon(bang_ai, nhan), "trung": _so_dong_trung(bang_ai),
            "k_anon": _k_anonymity(bang_ai, cau_hinh), "nhom_con": _nhom_con(bang_ai, nhan)}


def _danh_gia_ty_le_nhan(theo_nguon: pd.DataFrame, cau_hinh: dict) -> tuple[list[dict], list[tuple]]:
    """B2. Tỷ lệ nhãn dương toàn bảng và theo nguồn so với khoảng tham chiếu (>= MIN_MAU_NHAN dòng mới xét)."""
    van_de, muc = [], []
    can_kiem = [("toàn bảng", int(theo_nguon["so_dong"].sum()), int(theo_nguon["so_duong"].sum()),
                 cau_hinh.get("label_pct"))]
    for r in theo_nguon.itertuples(index=False):
        khoang = (cau_hinh.get("label_pct_by_source") or {}).get(r.nguon)
        if khoang:
            can_kiem.append((f"nguồn {r.nguon}", int(r.so_dong), int(r.so_duong), khoang))
    for pham_vi, n, d, khoang in can_kiem:
        if not khoang:
            continue
        ty_le = d / n * 100 if n else 0.0
        ten = f"Tỷ lệ nhãn dương ({pham_vi})"
        if n < MIN_MAU_NHAN:
            muc.append(("Nhãn", ten, "SKIPPED", f"{ty_le:.1f}% trên {n} dòng - dưới {MIN_MAU_NHAN} dòng, "
                                               "không đủ để đánh giá"))
            continue
        trong = khoang[0] <= ty_le <= khoang[1]
        mo_ta = f"{d}/{n} = {ty_le:.2f}%, khoảng tham chiếu [{khoang[0]}, {khoang[1]}]%"
        muc.append(("Nhãn", ten, "PASS" if trong else "BREAKING", mo_ta))
        if not trong:
            van_de.append(_van_de("LABEL_INTEGRITY", "BREAKING",
                                  f"Tỷ lệ nhãn '{cau_hinh['label']}' = 1 ({pham_vi}) {mo_ta} - nghi đảo nhãn hoặc "
                                  "ánh xạ nhãn sai", column=cau_hinh["label"], key=f"ty_le_nhan@{pham_vi}"))
    return van_de, muc


def _danh_gia_k_anon(ka: Optional[dict], tong: int) -> tuple[list[dict], list[tuple]]:
    """A1. k-anonymity."""
    if not ka:
        return [], []
    hiem = ka["dong_hiem"]
    mo_ta = (f"{hiem}/{tong} dòng ({hiem / tong * 100 if tong else 0:.1f}%) có tổ hợp ({', '.join(ka['cot'])}) "
             f"xuất hiện dưới {ka['k']} lần")
    if "dong_hiem_khi_gop_tuoi_5_nam" in ka:
        mo_ta += f"; gộp tuổi theo nhóm 5 năm còn {ka['dong_hiem_khi_gop_tuoi_5_nam']} dòng"
    muc = [("Danh tính", f"k-anonymity (k = {ka['k']})", "WARNING" if hiem else "PASS", mo_ta)]
    van_de = [_van_de("REIDENTIFICATION_RISK", "WARNING", mo_ta + " - rủi ro nhận ra người bệnh dù đã giả danh mã")] \
        if hiem else []
    return van_de, muc


def evaluate_privacy(ten_bang: str, cac_cot, hop_dong: dict) -> tuple[list[dict], list[tuple]]:
    """A0. Cột định danh / cột không khai báo trong hợp đồng ở bảng AI-ready -> BREAKING."""
    loi = check_privacy(ten_bang, list(cac_cot), hop_dong)
    van_de = [_van_de(x["error_type"], "BREAKING", x["message"], column=x["column"]) for x in loi]
    chi_tiet = ", ".join(f"{x['column']} ({x['error_type']})" for x in loi) or \
        "chỉ các cột khai báo trong hợp đồng, không cột định danh"
    return van_de, [("Danh tính", "Không cột định danh / cột ngoài hợp đồng", "BREAKING" if loi else "PASS", chi_tiet)]


def evaluate_table(tk: dict, cau_hinh: dict) -> tuple[list[dict], list[tuple]]:
    """Từ _thong_ke_bang_ai: (vấn đề, mục kiểm tra cho báo cáo) - B2, B5, A1."""
    van_de, muc = _danh_gia_ty_le_nhan(tk["theo_nguon"], cau_hinh)
    muc.append(("Học máy", "Trùng bản ghi (patient_hash lặp)", "BREAKING" if tk["trung"] else "PASS",
                f"{tk['trung']} dòng trùng"))
    if tk["trung"]:
        van_de.append(_van_de("DUPLICATE_RECORD", "BREAKING", f"{tk['trung']} dòng có patient_hash bị lặp",
                              column="patient_hash"))
    vd_k, muc_k = _danh_gia_k_anon(tk["k_anon"], int(tk["theo_nguon"]["so_dong"].sum()))
    return van_de + vd_k, muc + muc_k


# ---------------------------------------------------------------------------
# Datasheet + lưu báo cáo
# ---------------------------------------------------------------------------

def _datasheet(ten_bang: str, hop_dong: dict, cau_hinh: dict, tk: dict) -> dict:
    """Datasheet (Gebru et al.) rút gọn: mục đích, nhãn, nguồn, giấy phép, thời gian thu thập, hạn chế, từ điển cột."""
    theo_nguon = {r.nguon: (int(r.so_dong), int(r.so_duong)) for r in tk["theo_nguon"].itertuples(index=False)}
    nguon = []
    for n in load_sources():
        so = theo_nguon.get(n["name"])
        nguon.append({"ten": n["name"], "he_thong": n.get("system", ""), "giay_phep": n.get("license", ""),
                      "url": n.get("url", ""), "thoi_gian_thu_thap": str(n.get("collection_period", "")),
                      "co_ma_nguoi": bool(n.get("person_id", False)),
                      "so_dong": so[0] if so else None, "so_duong": so[1] if so else None})
    tu_dien = []
    for cot, luat in hop_dong["columns"].items():
        khoang = ""
        if luat["min"] is not None or luat["max"] is not None:
            khoang = f"[{'' if luat['min'] is None else luat['min']}, {'' if luat['max'] is None else luat['max']}]"
        tu_dien.append({"cot": cot, "kieu": luat["type"], "khoang": khoang, "mo_ta": luat["description"]})
    return {
        "muc_dich": " ".join(str(cau_hinh.get("intended_use", hop_dong.get("description", ""))).split()),
        "nhan": cau_hinh.get("label"),
        "dinh_nghia_nhan": cau_hinh.get("label_definition", ""),
        "chu_so_huu": hop_dong.get("owner", ""),
        "hop_dong": contract_label(hop_dong),
        "nguon": nguon,
        "han_che": [" ".join(str(h).split()) for h in cau_hinh.get("limitations", [])],
        "tu_dien": tu_dien,
    }


def save_report(ten_bang: str, bao_cao: dict, db_path: Optional[str] = None) -> int:
    conn = get_db_connection(db_path)
    con_tro = conn.execute(
        "INSERT INTO readiness_reports (run_id, table_name, passed, report_json, created_at) VALUES (?, ?, ?, ?, ?)",
        (get_audit_context()["run_id"], ten_bang, int(bao_cao["dat"]), json.dumps(bao_cao, ensure_ascii=False),
         bao_cao["thoi_gian"]))
    ma = con_tro.lastrowid
    conn.commit()
    conn.close()
    return ma


def get_readiness_reports(table: Optional[str] = None, limit: int = 50, db_path: Optional[str] = None) -> list[dict]:
    """Các báo cáo gate3 (mới nhất trước), kèm 'report' là dict đã giải mã."""
    cau_lenh = "SELECT * FROM readiness_reports"
    tham_so: list = []
    if table:
        cau_lenh += " WHERE table_name = ?"
        tham_so.append(table)
    conn = get_db_connection(db_path)
    dong = conn.execute(cau_lenh + " ORDER BY id DESC LIMIT ?", (*tham_so, limit)).fetchall()
    conn.close()
    return [{**dict(d), "report": json.loads(d["report_json"])} for d in dong]


# ---------------------------------------------------------------------------
# Hàm chính
# ---------------------------------------------------------------------------

def _muc_nhat_quan(chi_tiet: list[dict], so_bien: int) -> tuple:
    """Tóm tắt B1 thành một mục báo cáo."""
    if not chi_tiet:
        return ("Học máy", "Phân phối nhất quán giữa các lô gửi", "PASS",
                f"{so_bien} biến, không lô nào lệch >= {NGUONG_LECH_CANH_BAO:g} lần so với toàn hệ thống")
    ket_qua = "BREAKING" if any(c["muc"] == "BREAKING" for c in chi_tiet) else "WARNING"
    vi_du = ", ".join(f"{c['bien']} @ {c['doi_tuong']} x{c['lech_lan']:g}" for c in chi_tiet[:5])
    return ("Học máy", "Phân phối nhất quán giữa các lô gửi", ket_qua, f"{so_bien} biến, {len(chi_tiet)} lệch: {vi_du}")


def _lap_bao_cao(ten_bang: str, hop_dong: dict, cau_hinh: dict, van_de: list[dict], muc: list[tuple],
                 chi_tiet_nhat_quan: list[dict], tk: dict) -> dict:
    """Báo cáo gate3 (lưu ở readiness_reports, hiện trên dashboard) kèm datasheet."""
    return {
        "bang": ten_bang,
        "thoi_gian": now_str(),
        "run_id": get_audit_context()["run_id"],
        "dat": not any(v["severity"] == "BREAKING" for v in van_de),
        "so_dong": int(tk["theo_nguon"]["so_dong"].sum()),
        "so_chan": sum(v["severity"] == "BREAKING" for v in van_de),
        "so_canh_bao": sum(v["severity"] == "WARNING" for v in van_de),
        "kiem_tra": [{"nhom": n, "ten": t, "ket_qua": k, "chi_tiet": c} for n, t, k, c in muc],
        "nhat_quan": chi_tiet_nhat_quan,
        "theo_nguon": [{"nguon": r.nguon, "so_dong": int(r.so_dong), "so_duong": int(r.so_duong)}
                       for r in tk["theo_nguon"].itertuples(index=False)],
        "nhom_con": tk["nhom_con"],
        "k_anon": tk["k_anon"],
        "datasheet": _datasheet(ten_bang, hop_dong, cau_hinh, tk),
    }


def _ghi_vi_pham(ten_bang: str, van_de: list[dict], db_path: Optional[str]) -> None:
    """Phát hiện của bảng AI-ready ghi vào bảng đó; phát hiện của tầng standardized ghi vào bảng standardized, một lần."""
    for v in van_de:
        report_violation(v["error_type"], v["severity"], v["bang"] or ten_bang, v["message"], column=v["column"],
                         blocked=v["severity"] == "BREAKING", db_path=db_path, key=v.get("key"),
                         mot_lan_moi_lan_chay=v["bang"] is not None)


def check_readiness(ten_bang: str, bang_ai, dau_vao: dict, db_path: Optional[str] = None,
                    nhom_xet_nghiem: Optional[dict] = None, ghi_nhan: bool = True) -> tuple[bool, list[str], dict]:
    """
    gate3 cho bảng AI-ready `ten_bang` (DataFrame Spark `bang_ai`, chưa ghi) với các bảng standardized đã đọc
    `dau_vao` = {"standardized_patients": df, "standardized_vitals": df | None, "standardized_labs": df | None}.
    nhom_xet_nghiem: tên xét nghiệm (chữ thường) -> nhóm, để so phân phối bảng lab.
    Trả về (đạt?, danh sách lỗi / cảnh báo dạng chuỗi, báo cáo). Hợp đồng chưa có mục readiness -> đạt, báo cáo rỗng.
    ghi_nhan=True: ghi violations, audit, và báo cáo vào readiness_reports.
    """
    hop_dong = find_contract(ten_bang)
    vd_rieng_tu, muc_rieng_tu = evaluate_privacy(ten_bang, bang_ai.columns, hop_dong)       # A0
    cau_hinh = (hop_dong or {}).get("readiness")
    if not cau_hinh:
        if ghi_nhan and vd_rieng_tu:
            _ghi_vi_pham(ten_bang, vd_rieng_tu, db_path)
            log_event("governance_gate", "gate3", ten_bang, "BLOCKED", db_path=db_path)
        return not vd_rieng_tu, [f"[{v['severity']}] {v['error_type']}: {v['message']}" for v in vd_rieng_tu], {}

    pp = per_patient_values(dau_vao, cau_hinh.get("consistency"), nhom_xet_nghiem or {})
    vd_nhat_quan, chi_tiet_nhat_quan = evaluate_consistency(pp)                            # B1
    vd_dau_vao, muc_dau_vao = evaluate_inputs(_dem_dau_vao(dau_vao, cau_hinh), cau_hinh,    # B3, B4, B6
                                              hop_dong.get("min_bad_rows", MIN_DONG_LOI_MAC_DINH))
    tk = _thong_ke_bang_ai(bang_ai, cau_hinh)
    vd_bang, muc_bang = evaluate_table(tk, cau_hinh)                                       # B2, B5, A1

    van_de = vd_rieng_tu + vd_nhat_quan + vd_dau_vao + vd_bang
    muc = muc_rieng_tu + [_muc_nhat_quan(chi_tiet_nhat_quan, pp["bien"].nunique() if not pp.empty else 0)] \
        + muc_dau_vao + muc_bang
    bao_cao = _lap_bao_cao(ten_bang, hop_dong, cau_hinh, van_de, muc, chi_tiet_nhat_quan, tk)

    if ghi_nhan:
        _ghi_vi_pham(ten_bang, van_de, db_path)
        log_event("governance_gate", "gate3", ten_bang, "SUCCESS" if bao_cao["dat"] else "BLOCKED", db_path=db_path)
        save_report(ten_bang, bao_cao, db_path)
    return bao_cao["dat"], [f"[{v['severity']}] {v['error_type']}: {v['message']}" for v in van_de], bao_cao

"""
Thống kê cho gate3 (AI readiness) - tính BÊN PIPELINE bằng Spark trên bảng AI-ready vừa dựng và các bảng standardized.

Nền tảng governance chỉ nhận SỐ LIỆU TỔNG HỢP (trung vị theo lô, số đếm nhãn, số dòng trùng, k-anonymity, cỡ nhóm con,
danh sách cột) rồi quyết định bảng có được dùng cho AI không (governance/readiness.py: check_readiness_stats).
Không có dòng dữ liệu bệnh nhân nào rời khỏi pipeline.
"""

from functools import reduce
from typing import Optional

import pandas as pd

NHOM_TUOI = ((18, 44, "18-44"), (45, 64, "45-64"), (65, 79, "65-79"), (80, 200, "80+"))


def _nhom_tuoi_col(cot):
    from pyspark.sql import functions as F

    ket_qua = F.lit(None).cast("string")
    for thap, cao, nhan in reversed(NHOM_TUOI):
        ket_qua = F.when(cot.between(thap, cao), F.lit(nhan)).otherwise(ket_qua)
    return ket_qua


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


def tom_tat_nhat_quan(pp: pd.DataFrame) -> dict:
    """
    Trung vị theo bệnh nhân (per_patient_values) -> số liệu tổng hợp gửi lên nền tảng: trung vị toàn hệ thống của mỗi
    biến và (trung vị, số bệnh nhân) của mỗi (bảng, biến, lô gửi).
    """
    if pp.empty:
        return {"toan_bo": {}, "lo": [], "so_bien": 0}
    if "bang" not in pp:
        pp = pp.assign(bang=None)
    toan_bo = pp.groupby("bien")["gia_tri"].median()
    lo = (pp.groupby(["bang", "bien", "source_batch"], dropna=False)["gia_tri"]
          .agg(trung_vi="median", so_bn="size").reset_index())
    return {"toan_bo": {str(k): float(v) for k, v in toan_bo.items()},
            "lo": [{"bang": r.bang if isinstance(r.bang, str) else None, "bien": r.bien, "source_batch": r.source_batch,
                    "trung_vi": float(r.trung_vi), "so_bn": int(r.so_bn)} for r in lo.itertuples(index=False)],
            "so_bien": int(pp["bien"].nunique())}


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


def _cot_nhan(cau_hinh: dict):
    """
    (Spark) Cột nhãn dương 0/1 dùng cho B2 và nhóm con. Nhãn số (icu_mortality, mortality): chính cột đó. Nhãn chuỗi
    (ai_ready_encounters.hospitaldischargestatus): khai báo readiness.label_positive_value, dòng bằng giá trị đó = 1,
    còn lại = 0 (dòng thiếu nhãn tính 0 ở đây; số dòng thiếu nhãn báo riêng ở B4).
    """
    from pyspark.sql import functions as F

    duong = cau_hinh.get("label_positive_value")
    if duong is None:
        return F.col(cau_hinh["label"])
    return F.when(F.col(cau_hinh["label"]) == F.lit(duong), 1).otherwise(0)


def _nhan_theo_nguon(bang_ai, nhan) -> pd.DataFrame:
    """(Spark) Số dòng và số nhãn dương theo hệ thống nguồn (bảng không có source_system -> một nhóm '(toàn bảng)')."""
    from pyspark.sql import functions as F

    nguon = F.col("source_system") if "source_system" in bang_ai.columns else F.lit("(toàn bảng)")
    kq = (bang_ai.groupBy(nguon.alias("nguon"))
          .agg(F.count(F.lit(1)).alias("so_dong"), F.sum(nhan).alias("so_duong")).toPandas())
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


def _nhom_con(bang_ai, nhan) -> list[dict]:
    """(Spark) Số dòng và nhãn dương theo từng nhóm con (nguồn, giới, nhóm tuổi) - cho datasheet."""
    from pyspark.sql import functions as F

    kq = []
    for ten_chieu, bieu_thuc in _cac_chieu_nhom_con(bang_ai.columns):
        for r in (bang_ai.groupBy(bieu_thuc.alias("nhom"))
                  .agg(F.count(F.lit(1)).alias("so_dong"), F.sum(nhan).alias("so_duong"))
                  .orderBy("nhom").collect()):
            kq.append({"chieu": ten_chieu, "nhom": r["nhom"], "so_dong": int(r["so_dong"]),
                       "so_duong": int(r["so_duong"] or 0)})
    return kq


def _thong_ke_bang_ai(bang_ai, cau_hinh: dict) -> dict:
    """(Spark) Mọi số liệu cần cho kiểm tra trên chính bảng AI-ready."""
    nhan = _cot_nhan(cau_hinh)
    return {"theo_nguon": _nhan_theo_nguon(bang_ai, nhan), "trung": _so_dong_trung(bang_ai),
            "k_anon": _k_anonymity(bang_ai, cau_hinh), "nhom_con": _nhom_con(bang_ai, nhan)}


def tinh_thong_ke(bang_ai, dau_vao: dict, hop_dong: Optional[dict], nhom_xet_nghiem: Optional[dict] = None) -> dict:
    """
    Mọi số liệu gate3 cần, từ bảng AI-ready `bang_ai` (Spark, chưa ghi) và `dau_vao` = {tên bảng standardized: df}.
    Hợp đồng không có mục readiness -> chỉ danh sách cột (để kiểm tra cột định danh).
    """
    cau_hinh = (hop_dong or {}).get("readiness")
    ket_qua = {"cac_cot": list(bang_ai.columns)}
    if not cau_hinh:
        return ket_qua
    pp = per_patient_values(dau_vao, cau_hinh.get("consistency"), nhom_xet_nghiem or {})
    if cau_hinh.get("grain") == "event":
        # Bảng sự kiện (vitals / labs): không nhãn, patient_hash lặp là đúng, không k-anonymity -> chỉ B1 + số dòng.
        # governance/readiness.py (_gate3_su_kien) không đọc "tk" / "dem" của loại bảng này.
        ket_qua.update({"nhat_quan": tom_tat_nhat_quan(pp), "so_dong": bang_ai.count()})
        return ket_qua
    tk = _thong_ke_bang_ai(bang_ai, cau_hinh)
    ket_qua.update({
        "nhat_quan": tom_tat_nhat_quan(pp),
        "dem": _dem_dau_vao(dau_vao, cau_hinh),
        "tk": {**tk, "theo_nguon": tk["theo_nguon"].to_dict(orient="records")},
    })
    return ket_qua

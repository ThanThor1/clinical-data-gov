"""
Tạo tầng AI-READY bằng Apache Spark: các bảng GOLD TỔNG QUÁT (task-agnostic), không đặc trưng hóa cho bài toán nào.
  - ai_ready_encounters : standardized_patients -> mỗi lượt nằm ICU một dòng (hành chính + nhân khẩu + trạng thái ra ICU / viện)
  - ai_ready_vitals     : standardized_vitals   -> mỗi lần đo sinh hiệu một dòng, giữ nguyên observation_offset
  - ai_ready_labs       : standardized_labs     -> mỗi kết quả xét nghiệm một dòng, giữ nguyên lab_offset
  - ai_ready_icu_mortality : bảng mẫu nhỏ cũ (6 đặc trưng, nhãn tử vong lúc ra ICU), giữ lại cho tới khi có quyết định khác
Người dùng AI phía sau tự lọc cửa sổ thời gian (24h / 48h ...), tự gom đặc trưng và tự định nghĩa nhãn từ các bảng này.
Hệ thống quản trị CHỈ: kiểm tra nguồn gốc, giả danh hóa, chặn bằng gate3, ghi datasheet, đăng ký catalog, thu lineage.
(Đã bỏ ai_ready_mortality_24h: 23 đặc trưng 24 giờ đầu nằm ngoài ranh giới trách nhiệm của tầng quản trị.)

Mỗi bảng đi qua các bước:

  1. Kiểm tra nguồn gốc đầu vào (verify_input): chỉ dùng bảng standardized do pipeline tạo ra. Ghi ngoài pipeline -> chặn.
  2. Giả danh patient_id -> patient_hash (và person_id -> person_hash ở bảng encounters) bằng HMAC-SHA256
     (governance/privacy.py), tính bằng hàm có sẵn của Spark. Vitals / labs chỉ giữ dòng của bệnh nhân có trong
     standardized_patients (left_semi), không có dòng mồ côi.
  3. Kiểm tra lệch đầu ra khi code đổi (pipeline_drift), rồi gate3 (governance/readiness.py): quyền riêng tư và các
     kiểm tra mức bộ dữ liệu; ghi báo cáo + datasheet vào readiness_reports.
  4. Ghi Delta Lake (write_table_spark), ghi phiên bản, đăng ký catalog.
  5. Lineage standardized -> ai_ready thu TỰ ĐỘNG từ kế hoạch thực thi của Spark (OpenLineage).

Chạy: python -m pipeline.build_ai_ready   (từ gốc repo)
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import lake
# Mọi trao đổi với nền tảng governance đi qua governance-api (thư viện governance_client)
from governance_client import openlineage as openlineage_ingest
from governance_client.catalog import register_dataset
from governance_client.cong import check_pipeline_drift, check_readiness
from governance_client.gia_danh import pseudonymize_spark
from governance_client.hop_dong import catalog_metadata, contract_rule, find_contract, load_sources
from governance_client.ho_so import profile_spark
from governance_client.kho import is_delta_table, read_table_spark, to_catalog_path, write_table_spark
from governance_client.provenance import pipeline_run, record_dataset_version, verify_input
from pipeline.inject_errors import loi_pipeline
from pipeline.spark_session import get_spark

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, "data")
STD_DIR = lake.tier_dir("standardized")       # MinIO khi có LAKE_URI, không thì data/standardized
AI_DIR = lake.tier_dir("ai_ready")

AI = "ai_ready_icu_mortality"
ACTOR = "pipeline_service"

COT_AI = ["patient_hash", "person_hash", "age", "gender", "weight_kg", "heartrate_mean",
          "creatinine_max", "glucose_mean", "icu_mortality"]

# ----- Ba bảng gold tổng quát -----
AI_ENC, AI_VIT, AI_LAB = "ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs"
COT_SINH_HIEU = ("heartrate", "systemicmean", "sao2", "respiration", "temperature")

# Tên xét nghiệm (chữ thường, bỏ khoảng trắng hai đầu) -> nhóm. CHỈ để gate3 so phân phối giữa các lô / nguồn
# (B1, thống kê của governance_client.thong_ke_ai); bảng ai_ready_labs vẫn giữ nguyên lab_name gốc.
TEN_XET_NGHIEM_24H = {
    "creatinine": "creatinine", "bun": "bun", "lactate": "lactate",
    "wbc": "wbc", "wbc x 1000": "wbc", "hemoglobin": "hemoglobin", "hgb": "hemoglobin",
    "platelets": "platelets", "platelets x 1000": "platelets", "bilirubin": "bilirubin",
    "total bilirubin": "bilirubin", "glucose": "glucose", "bedside glucose": "glucose",
}

# Mặc định khi hợp đồng thiếu khóa (contract_rule in cảnh báo); ngưỡng thật nằm ở contracts/ai_ready_encounters.yaml
MAC_DINH_ENC = {
    "feature_rules.bmi_weight_kg_min": 20, "feature_rules.bmi_weight_kg_max": 300,
    "columns.bmi.min": 10, "columns.bmi.max": 80,
}


def quy_tac_enc() -> dict:
    """Ngưỡng làm sạch BMI của bảng encounters đọc từ hợp đồng; khóa thiếu -> mặc định + cảnh báo."""
    return {khoa: contract_rule(AI_ENC, khoa, mac_dinh) for khoa, mac_dinh in MAC_DINH_ENC.items()}


def _cot_nguoi(df):
    """Cột person_id (mã NGƯỜI); bảng standardized cũ / nguồn không có -> trống."""
    from pyspark.sql import functions as F

    return (F.col("person_id") if "person_id" in df.columns else F.lit(None).cast("string")).alias("person_id")


def _gia_danh(df, secret=None):
    """
    patient_id -> patient_hash (mã lượt nằm ICU) và person_id -> person_hash (mã NGƯỜI, để chia train / test theo
    người khi một người nằm ICU nhiều lượt), cùng HMAC-SHA256 với khóa bí mật; person_id trống -> person_hash trống.
    """
    if "person_id" not in df.columns:
        df = df.select("*", _cot_nguoi(df))
    df = pseudonymize_spark(df, "patient_id", "patient_hash", secret)
    return pseudonymize_spark(df, "person_id", "person_hash", secret)


def calc_lab_features(lab):
    """Mỗi bệnh nhân một dòng: creatinine cao nhất, glucose trung bình (mg/dL)."""
    from pyspark.sql import functions as F

    ten = F.col("lab_name")
    return (lab.where(ten.isin("creatinine", "glucose"))
            .groupBy("patient_id")
            .agg(F.max(F.when(ten == "creatinine", F.col("lab_value"))).alias("creatinine_max"),
                 F.round(F.avg(F.when(ten == "glucose", F.col("lab_value"))), 2).alias("glucose_mean")))


def build_ai_ready(benh_nhan, xet_nghiem=None, secret=None):
    from pyspark.sql import functions as F

    # Đặc trưng xét nghiệm (bệnh nhân không làm xét nghiệm -> trống)
    if xet_nghiem is not None:
        benh_nhan = benh_nhan.join(calc_lab_features(xet_nghiem), "patient_id", "left")
    else:
        benh_nhan = (benh_nhan.withColumn("creatinine_max", F.lit(None).cast("double"))
                     .withColumn("glucose_mean", F.lit(None).cast("double")))

    # Giả danh patient_id -> patient_hash (HMAC-SHA256, không dò ngược được nếu không có khóa)
    benh_nhan = _gia_danh(benh_nhan, secret)
    return benh_nhan.select(
        "patient_hash", "person_hash", "age", "gender", "weight_kg",
        F.col("heartrate_mean").cast("double").alias("heartrate_mean"),
        "creatinine_max", "glucose_mean",
        # Nhãn icu_mortality: 1 nếu tử vong trong ICU, còn lại 0 (lỗi pipeline giả lập: đảo nhãn)
        (F.when(F.col("unitdischargestatus") == "Expired", 0).otherwise(1) if loi_pipeline() == "dao_nhan_tu_vong"
         else F.when(F.col("unitdischargestatus") == "Expired", 1).otherwise(0)).alias("icu_mortality"),
    )


def source_system_col(cot_vien="source_hospital"):
    """Cột hệ thống nguồn (tên trong sources/*.yaml) suy từ mã viện gửi dữ liệu."""
    from pyspark.sql import functions as F

    cac_nguon = load_sources()
    mac_dinh = next(n["name"] for n in cac_nguon if n["hospitals"] == "default")
    ket_qua = F.lit(mac_dinh)
    for nguon in cac_nguon:
        if nguon["hospitals"] != "default":
            ket_qua = F.when(F.col(cot_vien).isin(nguon["hospitals"]), F.lit(nguon["name"])).otherwise(ket_qua)
    return ket_qua


def _trong_khoang(cot, thap=None, cao=None):
    """Giá trị ngoài [thap, cao] -> trống."""
    from pyspark.sql import functions as F

    ngoai = F.lit(False)
    if thap is not None:
        ngoai = ngoai | (cot < thap)
    if cao is not None:
        ngoai = ngoai | (cot > cao)
    return F.when(ngoai, F.lit(None).cast("double")).otherwise(cot)


def build_encounters(benh_nhan, secret=None, quy_tac=None):
    """
    ai_ready_encounters: mỗi lượt nằm ICU một dòng, KHÔNG lọc cohort (tuổi, thời gian nằm, nhãn thiếu vẫn giữ: người
    dùng AI tự lọc). Chỉ giả danh hóa, ghép source_system và tính BMI (cân nặng / chiều cao đã chuẩn hóa).
    """
    from pyspark.sql import functions as F

    quy_tac = quy_tac or quy_tac_enc()
    chieu_cao_m = F.col("height_cm") / 100
    if loi_pipeline() == "bmi_bo_chieu_cao":          # đổi công thức giả lập (inject_errors.DOI_CONG_THUC)
        chieu_cao_m = F.lit(1.70)
    can_nang = _trong_khoang(F.col("weight_kg"), float(quy_tac["feature_rules.bmi_weight_kg_min"]),
                             float(quy_tac["feature_rules.bmi_weight_kg_max"]))
    bmi = _trong_khoang(can_nang / (chieu_cao_m * chieu_cao_m), float(quy_tac["columns.bmi.min"]),
                        float(quy_tac["columns.bmi.max"]))
    # _gia_danh tự thêm person_id trống khi bảng standardized cũ không có cột này: KHÔNG thêm ở đây
    # (select("*", person_id) khi cột đã có sẽ sinh hai cột trùng tên -> AMBIGUOUS_REFERENCE)
    benh_nhan = benh_nhan.select("*", source_system_col().alias("_source_system"))
    benh_nhan = _gia_danh(benh_nhan, secret)
    return benh_nhan.select(
        "patient_hash", "person_hash", F.col("_source_system").alias("source_system"),
        F.col("age").cast("int").alias("age"), "gender", F.col("weight_kg").cast("double").alias("weight_kg"),
        F.col("height_cm").cast("double").alias("height_cm"), bmi.alias("bmi"), F.col("gcs").cast("int").alias("gcs"),
        F.col("icu_los_min").cast("int").alias("icu_los_min"), "unitdischargestatus", "hospitaldischargestatus")


def build_vitals(sinh_hieu, benh_nhan, secret=None):
    """ai_ready_vitals: mỗi lần đo một dòng, giữ observation_offset; chỉ bệnh nhân có trong standardized_patients."""
    from pyspark.sql import functions as F

    sinh_hieu = sinh_hieu.join(benh_nhan.select("patient_id").distinct(), "patient_id", "left_semi")
    sinh_hieu = pseudonymize_spark(sinh_hieu, "patient_id", "patient_hash", secret)
    return sinh_hieu.select("patient_hash", F.col("observation_offset").cast("int").alias("observation_offset"),
                            *[F.col(c).cast("double").alias(c) for c in COT_SINH_HIEU])


def build_labs(xet_nghiem, benh_nhan, secret=None):
    """ai_ready_labs: mỗi kết quả một dòng, giữ lab_offset và lab_name gốc (không gom nhóm, không đổi đơn vị)."""
    from pyspark.sql import functions as F

    xet_nghiem = xet_nghiem.join(benh_nhan.select("patient_id").distinct(), "patient_id", "left_semi")
    xet_nghiem = pseudonymize_spark(xet_nghiem, "patient_id", "patient_hash", secret)
    return xet_nghiem.select("patient_hash", F.col("lab_offset").cast("int").alias("lab_offset"), "lab_name",
                             F.col("lab_value").cast("double").alias("lab_value"))


def _kiem_tra_va_ghi(spark, db_path, ten_bang, bang, dau_vao, out, mo_ta_dau_vao, bang_std=None):
    """
    Lệch đầu ra khi code đổi + gate3 (quyền riêng tư + AI readiness, trên `bang` và các bảng standardized
    `bang_std`), rồi ghi Delta, ghi phiên bản, đăng ký catalog. Trả về hồ sơ hoặc None nếu bị chặn.
    """
    ho_so = profile_spark(bang, find_contract(ten_bang))
    print(f"Tạo {ho_so['so_dong']} dòng {ten_bang} từ {mo_ta_dau_vao}")
    dat, lech = check_pipeline_drift(ten_bang, ho_so, dau_vao, db_path)
    if not dat:
        print(f"{ten_bang.upper()} BỊ CHẶN: đầu ra lệch khi code pipeline đổi:")
        print("\n".join(lech))
        return None
    dat, loi, bao_cao = check_readiness(ten_bang, bang, bang_std or {}, db_path, TEN_XET_NGHIEM_24H)
    if bao_cao:
        print(f"gate3 (AI readiness) {ten_bang}: {'ĐẠT' if dat else 'BỊ CHẶN'} - {bao_cao['so_chan']} lỗi chặn, "
              f"{bao_cao['so_canh_bao']} cảnh báo")
    if not dat:
        print(f"{ten_bang.upper()} BỊ CHẶN ở gate3 (AI readiness):")
        print("\n".join(x for x in loi if x.startswith("[BREAKING]")))
        return None
    moc = openlineage_ingest.vi_tri(spark, db_path)
    write_table_spark(spark, ACTOR, ten_bang, bang, path=out, db_path=db_path, so_file=1)
    print(f"Đã lưu bảng Delta {out}")
    record_dataset_version(ten_bang, "ai_ready", out, ho_so["so_dong"], dau_vao, db_path=db_path, ho_so=ho_so)
    register_dataset(ten_bang, hospital="Toàn hệ thống", tier="ai_ready", owner="Nhóm nghiên cứu AI",
                     registered_by=ACTOR, db_path=db_path, file_path=to_catalog_path(out),
                     row_count=ho_so["so_dong"], **catalog_metadata(ten_bang))
    openlineage_ingest.thu_lineage(spark, ten_bang, out, bang.columns, moc, db_path)
    return ho_so


def _doc_dau_vao(spark, db_path, std_dir, ten_bang, bat_buoc, dau_vao, bang_ai):
    """
    Đọc một bảng standardized qua bước kiểm tra nguồn gốc đầu vào (checksum phải khớp một phiên bản pipeline đã ghi).
    Trả về (DataFrame hoặc None, đạt?). Bảng không bắt buộc chưa có -> (None, True).
    """
    duong_dan = lake.join(std_dir, ten_bang)
    if not is_delta_table(duong_dan):
        if bat_buoc:
            print(f"Không tìm thấy bảng Delta {duong_dan}")
        return None, not bat_buoc
    ma = verify_input(ten_bang, duong_dan, db_path)
    if ma is None:
        print(f"{bang_ai.upper()} BỊ CHẶN: {ten_bang} không truy được nguồn gốc")
        return None, False
    dau_vao.append(("dataset_version", ma))
    return read_table_spark(spark, ACTOR, ten_bang, path=duong_dan, db_path=db_path), True


def _tao_gold(spark, db_path, std_dir, ai_dir):
    """
    Tạo ba bảng gold. Trả về {"encounters": DataFrame pandas, "vitals": số dòng, "labs": số dòng}; bảng bị chặn / thiếu
    đầu vào -> None. Mỗi bảng đi qua gate3 riêng; bảng này bị chặn không kéo các bảng kia.
    """
    doc, dau_vao = {}, {}
    for ten_bang, bat_buoc in (("standardized_patients", True), ("standardized_vitals", False),
                               ("standardized_labs", False)):
        dau_vao[ten_bang] = []
        doc[ten_bang], dat = _doc_dau_vao(spark, db_path, std_dir, ten_bang, bat_buoc, dau_vao[ten_bang], "tầng AI-ready")
        if not dat:
            return {"encounters": None, "vitals": None, "labs": None}
    thieu = {"height_cm", "icu_los_min", "hospitaldischargestatus", "gcs"} - set(doc["standardized_patients"].columns)
    if thieu:
        print(f"Bỏ qua bảng gold: standardized_patients chưa có cột {sorted(thieu)} (chạy lại pipeline.standardize)")
        return {"encounters": None, "vitals": None, "labs": None}

    from pyspark import StorageLevel

    benh_nhan = doc["standardized_patients"]
    ket_qua = {"encounters": None, "vitals": None, "labs": None}
    # (khóa, tên bảng, hàm dựng, các bảng standardized đi vào)
    ke_hoach = [("encounters", AI_ENC, lambda: build_encounters(benh_nhan), ["standardized_patients"])]
    if doc["standardized_vitals"] is not None:
        ke_hoach.append(("vitals", AI_VIT, lambda: build_vitals(doc["standardized_vitals"], benh_nhan),
                         ["standardized_patients", "standardized_vitals"]))
    if doc["standardized_labs"] is not None:
        ke_hoach.append(("labs", AI_LAB, lambda: build_labs(doc["standardized_labs"], benh_nhan),
                         ["standardized_patients", "standardized_labs"]))
    for khoa, ten_bang, dung, can in ke_hoach:
        bang = dung().persist(StorageLevel.MEMORY_AND_DISK)      # bảng sự kiện có thể lớn: cho tràn ra đĩa
        out = lake.join(ai_dir, ten_bang)
        vao = [x for t in can for x in dau_vao[t]]
        try:
            ho_so = _kiem_tra_va_ghi(spark, db_path, ten_bang, bang, vao, out, " + ".join(can),
                                     {t: doc[t] for t in can})
        finally:
            bang.unpersist()
        if ho_so is None:
            continue
        # Chỉ encounters (vài nghìn dòng) trả về pandas; bảng chuỗi thời gian chỉ trả số dòng
        ket_qua[khoa] = lake.delta_table(out).to_pandas() if khoa == "encounters" else ho_so["so_dong"]
    return ket_qua


def _tao_ai_ready(spark, db_path, std_dir, ai_dir):
    """Tạo ai_ready_icu_mortality. Trả về DataFrame pandas đã lưu, None nếu bị chặn / thiếu đầu vào."""
    # Kiểm tra nguồn gốc đầu vào: phải đúng là phiên bản pipeline đã ghi (khớp checksum)
    dau_vao = []
    doc = {}
    for ten_bang, bat_buoc in (("standardized_patients", True), ("standardized_labs", False)):
        doc[ten_bang], dat = _doc_dau_vao(spark, db_path, std_dir, ten_bang, bat_buoc, dau_vao, AI)
        if not dat:
            return None

    # Giữ trong bộ nhớ: bảng được dùng nhiều lần (hồ sơ cho cổng, gate3, rồi ghi Delta).
    # Lineage standardized -> ai_ready thu sau khi ghi (openlineage_ingest.thu_lineage trong _kiem_tra_va_ghi)
    ai = build_ai_ready(doc["standardized_patients"], doc["standardized_labs"]).cache()
    out = lake.join(ai_dir, AI)
    try:
        ho_so = _kiem_tra_va_ghi(spark, db_path, AI, ai, dau_vao, out,
                                 " + ".join(t for t, df in doc.items() if df is not None), doc)
    finally:
        ai.unpersist()
    if ho_so is None:
        return None
    # Bảng AI-ready chỉ vài nghìn dòng: trả về dạng pandas cho tiện in / so sánh (đọc bằng deltalake)
    return lake.delta_table(out).to_pandas()


def main(db_path=None, std_dir=STD_DIR, ai_dir=AI_DIR, spark=None, ket_qua_24h=None, ket_qua_gold=None):
    """
    Tạo tầng AI-ready từ tầng standardized (cùng một lần chạy pipeline). Trả về DataFrame pandas của
    ai_ready_icu_mortality, None nếu bị chặn. Truyền dict `ket_qua_gold` để nhận ba bảng gold (xem _tao_gold).
    `ket_qua_24h` giữ lại cho lời gọi cũ: bảng ai_ready_mortality_24h đã bỏ nên khóa "df" luôn là None.
    """
    lake.makedirs(ai_dir)
    spark = spark or get_spark()
    with pipeline_run(ACTOR, "tạo tầng AI-ready", db_path):
        ket_qua = _tao_ai_ready(spark, db_path, std_dir, ai_dir)
        gold = _tao_gold(spark, db_path, std_dir, ai_dir)
        if ket_qua_gold is not None:
            ket_qua_gold.update(gold)
        if ket_qua_24h is not None:
            ket_qua_24h["df"] = None
        return ket_qua


if __name__ == "__main__":
    # Chạy riêng bước này (gỡ lỗi). Một lần chạy đầy đủ: python -m pipeline.run_pipeline
    main()
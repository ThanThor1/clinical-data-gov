"""
Ngưỡng của phép biến đổi nằm trong hợp đồng: sửa một ngưỡng trong bản hợp đồng tạm -> đầu ra Spark đổi theo,
phiên bản cấu hình đổi, ly_do_can_chay báo "hợp đồng dữ liệu đổi". (Dùng fixture spark -> tự gắn nhãn spark.)
"""

import shutil

from governance import contracts as hd
from governance import provenance as pv
from governance_client import hop_dong as hd_khach
from pipeline import build_ai_ready, standardize
from pipeline.run_pipeline import ly_do_can_chay

BENH_NHAN = [  # patient_id, age, icu_los_min, status, gender, weight_kg, height_cm, gcs
    (1, 25, 300, "Alive", "M", 70.0, 175.0, 15),
    (2, 45, 300, "Expired", "F", 350.0, 160.0, 9),     # cân nặng ngoài [20, 300] -> BMI trống
    (3, 70, 300, "Alive", "F", 60.0, 150.0, 14),
    (4, 85, 100, "Alive", "M", 80.0, 180.0, 15),       # nằm ICU ngắn: encounters KHÔNG lọc cohort nên vẫn giữ
]


def _bang_benh_nhan(spark):
    from pyspark.sql import functions as F

    return (spark.createDataFrame(BENH_NHAN, "patient_id long, age int, icu_los_min int, hospitaldischargestatus "
                                             "string, gender string, weight_kg double, height_cm double, gcs int")
            .withColumn("source_hospital", F.lit("A"))
            .withColumn("unitdischargestatus", F.col("hospitaldischargestatus")))


def test_sua_nguong_trong_hop_dong_thi_dau_ra_va_phien_ban_doi(spark, tmp_path, monkeypatch, db_path):
    thu_muc = tmp_path / "contracts"
    shutil.copytree(hd.CONTRACTS_DIR, thu_muc)
    monkeypatch.setenv("CONTRACTS_DIR", str(thu_muc))
    raw = tmp_path / "raw"
    raw.mkdir()
    with pv.pipeline_run("pipeline_service", "trước khi sửa hợp đồng", db_path):
        pass
    phien_ban_cu = pv.get_config_version()

    truoc = build_ai_ready.build_encounters(_bang_benh_nhan(spark)).toPandas()
    assert sorted(truoc["age"]) == [25, 45, 70, 85]          # không lọc cohort
    assert truoc.sort_values("age")["bmi"].isna().tolist() == [False, True, False, False]

    tep = thu_muc / "ai_ready_encounters.yaml"
    noi_dung = tep.read_text(encoding="utf-8")
    tep.write_text(noi_dung.replace("bmi_weight_kg_max: 300", "bmi_weight_kg_max: 75"), encoding="utf-8")
    hd_khach.lam_moi()              # pipeline giữ hợp đồng trong bộ nhớ vài giây; lần chạy mới thì tải lại

    sau = build_ai_ready.build_encounters(_bang_benh_nhan(spark)).toPandas()
    assert sorted(sau["age"]) == [25, 45, 70, 85]
    # cân nặng tối đa 75 kg: BMI của người 350 kg và 80 kg trống, người 70 kg và 60 kg vẫn có
    assert sau.sort_values("age")["bmi"].isna().tolist() == [False, True, False, True]
    assert pv.get_config_version() != phien_ban_cu
    assert ly_do_can_chay(db_path, str(raw)) == [
        f"hợp đồng dữ liệu đổi: ai_ready_encounters.yaml ({phien_ban_cu} -> {pv.get_config_version()})"]


def test_nguong_do_f_doc_tu_hop_dong(spark, tmp_path, monkeypatch):
    thu_muc = tmp_path / "contracts"
    shutil.copytree(hd.CONTRACTS_DIR, thu_muc)
    monkeypatch.setenv("CONTRACTS_DIR", str(thu_muc))
    v = spark.createDataFrame([("1", "0", "80", "98", "90", "16", "40")],
                              "patientunitstayid string, observationoffset string, heartrate string, sao2 string, "
                              "systemicmean string, respiration string, temperature string") \
        .selectExpr("*", "'x/hospital_A/d1/vitalPeriodic.csv' AS _file")
    hop_dong_raw = hd.find_contract("raw_vital_hospital_A")
    assert standardize.chuan_hoa_sinh_hieu(v, hop_dong_raw).first()["temperature"] == 40.0
    tep = thu_muc / "standardized_vitals.yaml"
    tep.write_text(tep.read_text(encoding="utf-8").replace("temperature_fahrenheit_above: 45",
                                                           "temperature_fahrenheit_above: 39"), encoding="utf-8")
    hd_khach.lam_moi()
    # 40 > 39 -> coi là °F: (40 - 32) * 5 / 9 = 4.4 °C, ngoài khoảng làm sạch [30, 45] -> trống
    assert standardize.chuan_hoa_sinh_hieu(v, hop_dong_raw).first()["temperature"] is None

"""
Kiểm thử lineage tự động bằng OpenLineage trên Spark thật: đổi code biến đổi thì bản đồ lineage đổi theo.
(Test dùng fixture spark -> tự gắn nhãn spark; bỏ qua bằng pytest -m "not spark".)
"""

import pytest

from governance import openlineage_ingest as ol
from governance.lineage import get_lineage_edges
from governance.violation_engine import get_violations
from pipeline import build_ai_ready, inject_errors, standardize

AI_24H = "ai_ready_mortality_24h"


@pytest.fixture
def can_openlineage(spark):
    ly_do = ol.ly_do_tat(spark)
    if ly_do is not None:
        pytest.skip(f"OpenLineage không chạy trong phiên Spark của test: {ly_do}")
    return spark


def _ghi_va_thu(spark, df, bang, duong_dan, db_path):
    moc = ol.vi_tri(spark)
    df.write.format("delta").mode("overwrite").save(duong_dan)
    return ol.thu_lineage(spark, bang, duong_dan, df.columns, moc, db_path)


def test_doi_cong_thuc_bmi_thi_canh_chieu_cao_bien_mat(can_openlineage, tmp_path, db_path):
    from pyspark.sql import functions as F

    spark = can_openlineage
    std = str(tmp_path / "standardized_patients")
    spark.createDataFrame([(1, 70.0, 170.0), (2, 80.0, 180.0)], "patient_id long, weight_kg double, height_cm double") \
        .write.format("delta").save(std)
    nguon = spark.read.format("delta").load(std)
    dich = str(tmp_path / "ai_ready_thu_bmi")

    kq_1 = _ghi_va_thu(spark, nguon.select("patient_id", (F.col("weight_kg") / (F.col("height_cm") / 100) ** 2)
                                           .alias("bmi")), "ai_ready_thu_bmi", dich, db_path)
    assert kq_1["nguon"] == "openlineage"
    canh = {(c["source_table"], c["source_column"], c["target_column"], c["kind"])
            for c in get_lineage_edges(db_path, "ai_ready_thu_bmi")}
    assert {("standardized_patients", "weight_kg", "bmi", "direct"),
            ("standardized_patients", "height_cm", "bmi", "direct")} <= canh

    # Đổi công thức: BMI không dùng chiều cao nữa -> cạnh height_cm -> bmi phải biến mất, có LINEAGE_CHANGED
    kq_2 = _ghi_va_thu(spark, nguon.select("patient_id", (F.col("weight_kg") / F.lit(1.7) ** 2).alias("bmi")),
                       "ai_ready_thu_bmi", dich, db_path)
    assert kq_2["bot"] == [("standardized_patients", "height_cm", "bmi", "direct")]
    assert {c["source_column"] for c in get_lineage_edges(db_path, "ai_ready_thu_bmi") if c["target_column"] == "bmi"} \
        == {"weight_kg"}
    doi = [v for v in get_violations(db_path) if v["error_type"] == "LINEAGE_CHANGED"]
    assert len(doi) == 1 and "height_cm -> bmi" in doi[0]["details"] and doi[0]["severity"] == "INFO"


def _chay(mt, spark):
    from governance import provenance

    with provenance.pipeline_run("pipeline_service", "kiểm thử lineage", mt["db"]) as run_id:
        standardize.main(mt["db"], mt["raw"], mt["std"], spark)
        build_ai_ready.main(mt["db"], mt["std"], mt["ai"], spark)
    return run_id


def test_pipeline_thu_lineage_tu_dong_va_bat_doi_cong_thuc(mt, can_openlineage):
    spark = can_openlineage
    _chay(mt, spark)
    canh = get_lineage_edges(mt["db"])
    # Giữa các tầng chỉ còn cạnh tự động: không bảng nào dùng danh sách viết tay
    assert {c["origin"] for c in canh if c["target_table"].startswith(("standardized_", "ai_ready_"))} == {"openlineage"}
    assert {c["target_table"] for c in canh} >= {"standardized_patients", "standardized_labs", "standardized_vitals",
                                                 "ai_ready_icu_mortality", AI_24H}
    assert not [v for v in get_violations(mt["db"]) if v["error_type"] in ("LINEAGE_FALLBACK", "LINEAGE_CHANGED")]

    with inject_errors.gay_loi_pipeline("bmi_bo_chieu_cao"):
        run_id = _chay(mt, spark)
    bmi = {c["source_column"] for c in get_lineage_edges(mt["db"], AI_24H) if c["target_column"] == "bmi"
           and c["kind"] == "direct"}
    assert bmi == {"weight_kg"}
    doi = [v for v in get_violations(mt["db"], run_id=run_id) if v["error_type"] == "LINEAGE_CHANGED"]
    assert [(v["affected_table"], v["severity"]) for v in doi] == [(AI_24H, "INFO")]
    assert "bớt 1 cạnh: standardized_patients.height_cm -> bmi (direct)" in doi[0]["details"]

"""
Pipeline chỉ xử lý tệp raw ĐÃ BÁO GỬI (raw_submissions): tệp ai đó ghi thẳng vào raw/hospital_<mã>/ mà không báo,
hoặc ghi đè tệp đã báo mà không báo lại, bị bỏ qua và để lại WARNING UNSUBMITTED_RAW_FILE (một lần mỗi lần chạy).
Dữ liệu demo nạp bằng pipeline/ingest_raw tự ghi raw_submissions nên vẫn được xử lý.
"""

import pandas as pd

import lake
from governance.violation_engine import get_violations
from governance_client.provenance import pipeline_run
from governance_client.tiep_nhan import bao_tep_nen_tang
from pipeline import inject_errors, standardize

DOT_LA = "2026-12-24_10-00-00"


def _ghi_tay(mt, vien="B", dot=DOT_LA):
    """Ghi thẳng một tệp patient.csv vào raw/hospital_<vien>/<dot>/ (không qua API báo gửi)."""
    duong_dan = lake.join(mt["raw"], f"hospital_{vien}", dot, "patient.csv")
    lake.makedirs(lake.dirname(duong_dan))
    with lake.open(duong_dan, "w", newline="", encoding="utf-8") as f:
        pd.DataFrame({"patientunitstayid": [999001], "gender": ["Male"], "age": ["50"]}).to_csv(f, index=False)
    return duong_dan


def _canh_bao(mt):
    return [v for v in get_violations(mt["db"]) if v["error_type"] == "UNSUBMITTED_RAW_FILE"]


def test_du_lieu_demo_nap_san_duoc_bao_gui(mt):
    """ingest_raw đã ghi raw_submissions cho mọi tệp: pipeline nhận đủ 3 viện x 3 đợt x 3 loại."""
    cac_file = standardize.tim_file_gui(mt["raw"], mt["db"])
    assert len(cac_file) == len(standardize._quet_tang_raw(mt["raw"])) == 27
    assert _canh_bao(mt) == []


def test_tep_ghi_tay_khong_bao_gui_bi_bo_qua_va_canh_bao(mt):
    _ghi_tay(mt)
    with pipeline_run(standardize.ACTOR, "kiểm thử tệp chưa báo gửi", mt["db"]):
        cac_file = standardize.tim_file_gui(mt["raw"], mt["db"], bao_chua_gui=True)
        standardize.tim_file_gui(mt["raw"], mt["db"], bao_chua_gui=True)     # cùng lần chạy: không ghi lại
    assert DOT_LA not in {f.dot for f in cac_file} and len(cac_file) == 27
    canh_bao = _canh_bao(mt)
    assert len(canh_bao) == 1
    v = canh_bao[0]
    assert (v["severity"], v["affected_table"], v["batch"]) == ("WARNING", "raw_patient_hospital_B",
                                                                f"hospital_B/{DOT_LA}")
    assert "không có lần báo gửi" in v["details"]

    # Không bật bao_chua_gui (run_pipeline.ly_do_can_chay) -> vẫn bỏ qua, không ghi thêm vi phạm
    assert len(standardize.tim_file_gui(mt["raw"], mt["db"])) == 27 and len(_canh_bao(mt)) == 1

    # Lần chạy sau: cảnh báo lại đúng một lần
    with pipeline_run(standardize.ACTOR, "lần 2", mt["db"]):
        standardize.tim_file_gui(mt["raw"], mt["db"], bao_chua_gui=True)
    assert len(_canh_bao(mt)) == 2


def test_tep_da_bao_gui_bi_ghi_de_khong_bao_lai_bi_bo_qua(mt):
    duong_dan = lake.join(inject_errors.get_batch_3_dir("B", mt["raw"]), "patient.csv")
    with lake.open(duong_dan, "ab") as f:
        f.write(b"999002,Male,50\n")
    with pipeline_run(standardize.ACTOR, "kiểm thử ghi đè", mt["db"]):
        cac_file = standardize.tim_file_gui(mt["raw"], mt["db"], bao_chua_gui=True)
    assert duong_dan not in {f.duong_dan for f in cac_file} and len(cac_file) == 26
    assert "khác bản báo gửi mới nhất" in _canh_bao(mt)[0]["details"]

    # Báo gửi lại (như viện gửi lại qua API) -> tệp được nhận
    bao_tep_nen_tang(mt["raw"], vien="B", db_path=mt["db"])
    assert len(standardize.tim_file_gui(mt["raw"], mt["db"])) == 27


def test_standardize_bo_qua_tep_chua_bao_gui(mt, spark):
    """Chạy pipeline thật (Spark): bệnh nhân trong tệp ghi tay không vào standardized; có đúng một cảnh báo."""
    _ghi_tay(mt)
    kq = standardize.main(mt["db"], mt["raw"], mt["std"], spark)
    assert kq["so_dot"] == 9                                      # 3 viện x 3 đợt, không có đợt ghi tay
    benh_nhan = spark.read.format("delta").load(lake.spark_uri(lake.join(mt["std"], "standardized_patients")))
    assert benh_nhan.filter(benh_nhan.patient_id == 999001).count() == 0
    assert len(_canh_bao(mt)) == 1

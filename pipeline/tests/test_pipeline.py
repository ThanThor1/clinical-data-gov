"""
Kiểm thử pipeline Spark đầu-cuối trên dữ liệu GIẢ (governance/sample_data.py), không cần dữ liệu thật:
staging -> raw (3 đợt mỗi viện) -> standardized (Delta) -> AI-ready (Delta), kèm lỗi giả lập của inject_errors.
Mọi thứ nằm trong thư mục tạm và metadata.db tạm (fixture `mt`, `spark` ở conftest.py gốc repo).
Máy chưa có Spark / Java thì các test cần Spark tự bỏ qua.
"""

import pandas as pd
import pytest

import lake

from catalog_access import AccessDenied, get_audit_logs, get_dataset, read_table
from governance import provenance as pv
from governance.violation_engine import get_violations
from governance_client.tiep_nhan import bao_tep_nen_tang
from pipeline import build_ai_ready, inject_errors, run_pipeline, standardize

AI_ENC, AI_VIT, AI_LAB = build_ai_ready.AI_ENC, build_ai_ready.AI_VIT, build_ai_ready.AI_LAB
AI = AI_ENC                     # bảng AI-ready mỗi lượt nằm ICU một dòng (kq["ai_enc"] của một lần chạy)
COT_ENC = ["patient_hash", "person_hash", "source_system", "age", "gender", "weight_kg", "height_cm", "bmi", "gcs",
           "icu_los_min", "unitdischargestatus", "hospitaldischargestatus"]
COT_VIT = ["patient_hash", "observation_offset", *build_ai_ready.COT_SINH_HIEU]
COT_LAB = ["patient_hash", "lab_offset", "lab_name", "lab_value"]


def _chay(mt, spark):
    """Một lần chạy đầy đủ, cùng luồng với vận hành (run_pipeline.chay_mot_lan)."""
    kq = run_pipeline.chay_mot_lan(spark, mt["db"], mt["raw"], mt["std"], mt["ai"])
    return kq["standardize"], kq["ai_enc"]


def _dot_3(mt, vien):
    with lake.open(lake.join(inject_errors.get_batch_3_dir(vien, mt["raw"]), "patient.csv"), "rb") as f:
        return pd.read_csv(f)


def _trang_thai(mt, run_id):
    return next(r["status"] for r in pv.get_runs(db_path=mt["db"]) if r["run_id"] == run_id)


# ---------------------------------------------------------------------------
# Tầng raw (không cần Spark)
# ---------------------------------------------------------------------------

def test_dang_ky_bang_raw_cho_moi_vien(mt):
    for vien in "ABC":
        ds = get_dataset(f"raw_patient_hospital_{vien}", mt["db"])
        assert ds["tier"] == "raw" and ds["file_path"].endswith("*/patient.csv")
        assert ds["contract"] == "raw_patient v1.2" and "patientunitstayid" in ds["sensitive_columns"]
    assert get_dataset("raw_patient_hospital_A", mt["db"])["row_count"] == 40
    assert get_dataset("raw_vital_hospital_B", mt["db"])["row_count"] == 0


def test_xep_hang_vien_theo_so_benh_nhan(mt):
    assert inject_errors.xep_hang_vien(mt["raw"]) == ["A", "B", "C"]


# ---------------------------------------------------------------------------
# Dữ liệu sạch
# ---------------------------------------------------------------------------

def test_du_lieu_sach_di_qua_3_tang(mt, spark):
    kq, ai_df = _chay(mt, spark)
    assert (kq["so_dot"], kq["so_dot_dat"], kq["bi_chan"], kq["so_dong"]) == (9, 9, [], 95)
    assert kq["trang_thai_lo"] == {"lab:ACCEPTED": 9, "patient:ACCEPTED": 9, "vital:ACCEPTED": 9}
    assert get_violations(mt["db"], severity="BREAKING") == []

    assert list(ai_df.columns) == COT_ENC and len(ai_df) == 95
    assert ai_df["patient_hash"].str.fullmatch(r"[0-9a-f]{64}").all()
    assert len(_bang_tren_dia(mt, AI_VIT)) > 0 and len(_bang_tren_dia(mt, AI_LAB)) > 0

    for bang, tang, thu_muc in (("standardized_patients", "standardized", mt["std"]),
                                ("standardized_labs", "standardized", mt["std"]),
                                *((b, "ai_ready", mt["ai"]) for b in (AI_ENC, AI_VIT, AI_LAB))):
        ds = get_dataset(bang, mt["db"])
        assert ds["tier"] == tang and ds["row_count"] > 0 and ds["file_path"].endswith(bang)
        assert lake.isdir(lake.join(thu_muc, bang, "_delta_log"))                # bảng Delta Lake
    std = read_table("engineer_alice", "standardized_patients", db_path=mt["db"])
    assert std["source_batch"].str.match(r"hospital_[ABC]/").all() and std["source_batch"].nunique() == 9
    assert {r["status"] for r in pv.get_runs(db_path=mt["db"])} == {"SUCCESS"}


def test_chay_lai_dung_lai_ho_so_cu(mt, spark):
    """Xử lý tăng dần: file không đổi thì không phải tính lại hồ sơ bằng Spark."""
    kq_1, _ = _chay(mt, spark)
    kq_2, ai_2 = _chay(mt, spark)
    assert (kq_1["ho_so_moi_tinh"], kq_2["ho_so_moi_tinh"]) == (27, 0)
    assert kq_2["bi_chan"] == [] and len(ai_2) == 95

    inject_errors.gay_loi("doi_ten", mt["raw"], mt["backup"], db_path=mt["db"])
    kq_3, _ = _chay(mt, spark)
    assert kq_3["ho_so_moi_tinh"] == 1                                         # chỉ file vừa bị sửa


def test_provenance_truy_nguoc_ve_27_lo(mt, spark):
    _chay(mt, spark)
    cac_phien_ban = [pv.get_latest_version(b, mt["db"]) for b in (AI_ENC, AI_VIT, AI_LAB)]
    assert {p["table_version"] for p in cac_phien_ban} == {0}
    # Hợp các lô nguồn của ba bảng gold: 3 viện x 3 đợt x 3 loại bảng (vital viện B rỗng vẫn được ghi lại)
    lo = {b["id"]: b for p in cac_phien_ban for b in pv.source_batches(p["id"], mt["db"])}.values()
    assert len(lo) == 27 and {b["status"] for b in lo} == {"ACCEPTED"}
    assert {b["table_name"] for b in lo if b["row_count"] == 0} == {"raw_vital_hospital_B"}
    assert all(pv.verify_version(p["id"], mt["db"])["ok"] for p in cac_phien_ban)


def test_time_travel_kiem_tra_lai_phien_ban_cu(mt, spark):
    _chay(mt, spark)
    cu = pv.get_latest_version(AI, mt["db"])
    inject_errors.gay_loi("doi_ten", mt["raw"], mt["backup"], db_path=mt["db"])
    _chay(mt, spark)
    moi = pv.get_latest_version(AI, mt["db"])
    assert (cu["table_version"], moi["table_version"]) == (0, 1) and cu["checksum"] != moi["checksum"]
    assert pv.verify_version(moi["id"], mt["db"])["ok"]

    # Phiên bản cũ: các bảng Delta đọc lại được (time travel), nhưng file raw đợt 3 viện B mà nó từng dùng
    # vừa bị inject_errors sửa trực tiếp -> provenance chỉ ra đúng file đó
    kiem_tra = pv.verify_version(cu["id"], mt["db"])
    assert not kiem_tra["ok"] and len(kiem_tra["van_de"]) == 1
    assert "raw_patient_hospital_B" in kiem_tra["van_de"][0] and "20-00-00" in kiem_tra["van_de"][0]

    # Bệnh viện khôi phục file -> phiên bản 0 của bảng AI-ready lại kiểm tra khớp hoàn toàn
    inject_errors.sua_lai("B", mt["raw"], mt["backup"], db_path=mt["db"])
    assert pv.verify_version(cu["id"], mt["db"]) == {"ok": True, "da_kiem": 20, "van_de": []}


def test_pipeline_doc_ghi_qua_kiem_soat_quyen(mt, spark):
    _chay(mt, spark)
    audit = get_audit_logs(ai="pipeline_service", limit=10_000, db_path=mt["db"])
    assert {"read:raw", "write:standardized", "read:standardized", "write:ai_ready"} <= {a["lam_gi"] for a in audit}
    assert {a["ket_qua"] for a in audit if a["lam_gi"].startswith(("read:", "write:"))} == {"ALLOWED"}


def test_tai_khoan_khong_co_quyen_thi_pipeline_dung(mt, spark, monkeypatch):
    monkeypatch.setattr(standardize, "ACTOR", "researcher_bob")
    with pytest.raises(AccessDenied):
        standardize.main(mt["db"], mt["raw"], mt["std"], spark)
    assert pv.get_runs(db_path=mt["db"])[0]["status"] == "FAILED"
    assert get_audit_logs(ket_qua="DENIED", db_path=mt["db"])[0]["ai"] == "researcher_bob"
    assert not lake.exists(lake.join(mt["std"], "standardized_patients"))


def test_sau_khi_chay_nguoi_dung_doc_theo_quyen(mt, spark):
    _chay(mt, spark)
    assert len(read_table("researcher_bob", AI, db_path=mt["db"])) == 95
    assert "patient_id" not in read_table("analyst_dave", "standardized_patients", db_path=mt["db"]).columns
    with pytest.raises(AccessDenied):
        read_table("researcher_bob", "standardized_patients", db_path=mt["db"])


# ---------------------------------------------------------------------------
# Lỗi giả lập (inject_errors) trên dữ liệu giả
# ---------------------------------------------------------------------------

def test_doi_ten_cot_vien_B_bi_chan_dung_lo(mt, spark):
    _chay(mt, spark)
    so_bn_dot_3 = len(_dot_3(mt, "B"))
    assert inject_errors.gay_loi("doi_ten", mt["raw"], mt["backup"], db_path=mt["db"]) == "B"
    kq, ai_df = _chay(mt, spark)

    assert len(kq["bi_chan"]) == 1 and kq["bi_chan"][0].startswith("raw_patient_hospital_B / ")
    assert len(ai_df) == 95 - so_bn_dot_3
    run_id = kq["run_id"]
    v = get_violations(mt["db"], severity="BREAKING", run_id=run_id)
    assert [(x["error_type"], x["affected_ai_table"]) for x in v] == [("SCHEMA_COLUMN_RENAMED", AI_ENC)]
    assert v[0]["batch"].startswith("hospital_B/") and v[0]["batch"].endswith("20-00-00")
    lo_b = {(b["table_name"], b["status"]) for b in pv.get_batches(run_id, mt["db"])
            if b["batch"] == v[0]["batch"]}
    assert lo_b == {("raw_patient_hospital_B", "BLOCKED"), ("raw_vital_hospital_B", "SKIPPED"),
                    ("raw_lab_hospital_B", "SKIPPED")}
    # Lần chạy chuẩn hóa có lô bị chặn nhưng vẫn ra được bảng -> PARTIAL
    assert _trang_thai(mt, run_id) == "PARTIAL"

    inject_errors.sua_lai("B", mt["raw"], mt["backup"], db_path=mt["db"])
    kq, ai_df = _chay(mt, spark)
    assert kq["bi_chan"] == [] and len(ai_df) == 95


def test_nhip_tim_500_chan_lo_vital_giu_benh_nhan(mt, spark):
    _chay(mt, spark)
    inject_errors.gay_loi("nhip_tim_500", mt["raw"], mt["backup"], db_path=mt["db"])
    kq, ai_df = _chay(mt, spark)
    assert len(kq["bi_chan"]) == 1 and kq["bi_chan"][0].startswith("raw_vital_hospital_A / ")
    assert len(ai_df) == 95 and _bang_tren_dia(mt, AI_VIT)["heartrate"].max() <= 300
    v = get_violations(mt["db"], severity="BREAKING", run_id=kq["run_id"])
    assert [x["error_type"] for x in v] == ["PLAUSIBILITY"]


@pytest.mark.parametrize("loi, bang, loai_vi_pham", [
    ("doi_kieu", "raw_patient_hospital_A", "SCHEMA_TYPE_CHANGED"),
    ("xoa_cot", "raw_patient_hospital_C", "SCHEMA_COLUMN_REMOVED"),
    ("thieu_can_nang", "raw_patient_hospital_B", "COMPLETENESS"),
])
def test_cac_loi_con_lai_deu_bi_chan(mt, spark, loi, bang, loai_vi_pham):
    _chay(mt, spark)
    vien = inject_errors.gay_loi(loi, mt["raw"], mt["backup"], db_path=mt["db"])
    so_bn_dot_3 = len(_dot_3(mt, vien))
    kq, ai_df = _chay(mt, spark)
    v = get_violations(mt["db"], severity="BREAKING", run_id=kq["run_id"])
    assert [(x["error_type"], x["affected_table"]) for x in v] == [(loai_vi_pham, bang)]
    assert len(ai_df) == 95 - so_bn_dot_3


def test_bang_standardized_ghi_ngoai_pipeline_bi_chan(mt, spark):
    from pyspark.sql import functions as F

    _chay(mt, spark)
    duong_dan = lake.spark_uri(lake.join(mt["std"], "standardized_patients"))
    goc = spark.read.format("delta").load(duong_dan)
    (goc.withColumn("weight_kg", F.when(F.col("patient_id") == 140000, F.lit(999.0)).otherwise(F.col("weight_kg")))
     .write.format("delta").mode("overwrite").save(duong_dan))
    assert build_ai_ready.main(mt["db"], mt["std"], mt["ai"], spark) is None
    v = get_violations(mt["db"], severity="BREAKING")[0]
    assert (v["error_type"], v["affected_table"]) == ("PROVENANCE_UNVERIFIED", "standardized_patients")
    assert pv.get_runs(db_path=mt["db"])[0]["status"] == "BLOCKED"


# ---------------------------------------------------------------------------
# Đọc CSV nhiều file và các phép chuẩn hóa (Spark)
# ---------------------------------------------------------------------------

def _file_gui(thu_muc, vien, dot, df):
    duong_dan = thu_muc / f"hospital_{vien}" / dot / "patient.csv"
    duong_dan.parent.mkdir(parents=True)
    df.to_csv(duong_dan, index=False)
    return standardize.FileGui(vien, dot, "patient", str(duong_dan), tuple(df.columns), "")


def test_doc_nhieu_file_khong_lech_cot_khi_mot_vien_xoa_cot(tmp_path, spark):
    """Spark khớp cột theo vị trí khi đọc lẫn nhiều file CSV; doc_csv_spark gom theo tiêu đề nên không lệch."""
    du = pd.DataFrame({"patientunitstayid": [1], "gender": ["Male"], "age": ["45"]})
    thieu = pd.DataFrame({"patientunitstayid": [2], "age": ["50"]})            # viện 2 xóa cột gender
    cac_file = [_file_gui(tmp_path, "1", "dot_1", du), _file_gui(tmp_path, "2", "dot_1", thieu)]

    dong = {r["patientunitstayid"]: r for r in standardize.doc_csv_spark(spark, cac_file).collect()}
    assert (dong["1"]["gender"], dong["1"]["age"]) == ("Male", "45")
    assert (dong["2"]["gender"], dong["2"]["age"]) == (None, "50")

    # Đọc ngây thơ một lần cả hai file: Spark lấy tiêu đề của một file rồi khớp theo vị trí -> lệch cột
    ngay_tho = spark.read.option("header", True).csv([f.duong_dan for f in cac_file]).collect()
    assert {(r["patientunitstayid"], r.asDict().get("age")) for r in ngay_tho} != {("1", "45"), ("2", "50")}


def test_chuan_hoa_benh_nhan(tmp_path, spark):
    # "60.0": file bị pandas ghi lại (ví dụ inject_errors) -> vẫn là tuổi 60, không được thành trống
    raw = pd.DataFrame({"patientunitstayid": [1, 2, 3, 4], "age": ["> 89", "45", None, "60.0"],
                        "gender": ["Male", "Female", "Other", None],
                        "admissionweight": [70.5, None, 0.5, 80.0],
                        "unitdischargestatus": ["Alive", "Expired", "Alive", None]})
    f = _file_gui(tmp_path, "146", "2026-10-29_08-00-00", raw)
    from governance.contracts import find_contract
    df = standardize.chuan_hoa_benh_nhan(standardize.doc_csv_spark(spark, [f]), find_contract("raw_patient_hospital_x"))
    dong = {r["patient_id"]: r.asDict() for r in df.collect()}
    assert [dong[i]["age"] for i in (1, 2, 3, 4)] == [90, 45, None, 60]
    # Cột không bắt buộc mà file không có -> trống
    assert (dong[1]["height_cm"], dong[1]["icu_los_min"], dong[1]["hospitaldischargestatus"]) == (None, None, None)
    assert [dong[i]["gender"] for i in (1, 2, 3, 4)] == ["M", "F", "U", "U"]
    assert (dong[1]["weight_kg"], dong[3]["weight_kg"]) == (70.5, None)        # 0.5 kg ngoài [20, 400] -> trống
    assert {(d["source_hospital"], d["source_batch"]) for d in dong.values()} == {
        ("146", "hospital_146/2026-10-29_08-00-00")}


# ---------------------------------------------------------------------------
# Lỗi do PIPELINE đổi code: dữ liệu vẫn đúng hợp đồng nhưng sai nghĩa
# ---------------------------------------------------------------------------

def _bang_tren_dia(mt, ten):
    df = lake.delta_table(lake.join(mt["ai"], ten)).to_pandas()
    return df.sort_values(list(df.columns)).reset_index(drop=True)


def _ai_tren_dia(mt):
    return _bang_tren_dia(mt, AI)


@pytest.mark.parametrize("loi, bang, cot", [("can_nang_pound", "standardized_patients", "weight_kg")])
def test_loi_pipeline_qua_hop_dong_nhung_bi_chan(mt, spark, loi, bang, cot):
    _chay(mt, spark)
    sach = _ai_tren_dia(mt)
    moc = max([v["id"] for v in get_violations(mt["db"])], default=0)
    with inject_errors.gay_loi_pipeline(loi):
        _chay(mt, spark)
    breaking = get_violations(mt["db"], severity="BREAKING", since_id=moc)
    # Hợp đồng không bắt được (giá trị vẫn đúng luật) - chỉ bộ phát hiện lệch đầu ra chặn
    assert {(v["error_type"], v["affected_table"]) for v in breaking} == {("PIPELINE_OUTPUT_DRIFT", bang)}
    assert any(f"[Cột: {cot}]" in v["details"] and f"+loi.{loi}" in v["details"] for v in breaking)
    assert AI in breaking[0]["affected_ai_table"].split(",")
    pd.testing.assert_frame_equal(_ai_tren_dia(mt), sach)          # tầng AI-ready không bị nhiễm bẩn


def test_loi_pipeline_cung_luc_co_lo_moi_van_bi_chan(mt, spark):
    """Code lỗi (cân nặng x2,2) và viện B gửi đè đợt 3 trong CÙNG một lần chạy: đầu vào cả bảng đổi, nhưng viện A, C
    có đầu vào y hệt -> so trên phần đó, lệch chắc chắn do code -> chặn (trước đây chỉ cảnh báo)."""
    _chay(mt, spark)
    sach = _ai_tren_dia(mt)
    moc = max([v["id"] for v in get_violations(mt["db"])], default=0)
    du_lieu = inject_errors.doc_csv(f"{inject_errors.get_batch_3_dir('B', mt['raw'])}/patient.csv")
    du_lieu.loc[0, "age"] = 71                                    # bản sửa hợp lệ của viện B
    inject_errors.ghi_csv(du_lieu, f"{inject_errors.get_batch_3_dir('B', mt['raw'])}/patient.csv")
    bao_tep_nen_tang(mt["raw"], vien="B", db_path=mt["db"])     # viện B báo gửi lại
    with inject_errors.gay_loi_pipeline("can_nang_pound"):
        kq, _ = _chay(mt, spark)
    breaking = get_violations(mt["db"], severity="BREAKING", since_id=moc)
    assert {(v["error_type"], v["affected_table"]) for v in breaking} == {("PIPELINE_OUTPUT_DRIFT",
                                                                          "standardized_patients")}
    assert any("[Cột: weight_kg]" in v["details"] and "2/3 viện không đổi đầu vào" in v["details"] for v in breaking)
    assert kq["bi_chan"] == [] and "standardized_patients" not in kq["phien_ban"]
    pd.testing.assert_frame_equal(_ai_tren_dia(mt), sach)          # tầng AI-ready không bị nhiễm bẩn


def test_code_lam_lech_nhieu_bang_standardized_thi_bao_du_va_khong_ghi_bang_nao(mt, spark, monkeypatch):
    """standardized_patients bị chặn vẫn kiểm nốt labs, vitals: người duyệt code thấy đủ chỗ lệch trong một lần chạy."""
    _chay(mt, spark)
    so_phien_ban = len(pv.get_dataset_versions(db_path=mt["db"]))
    cac_bang = ("standardized_patients", "standardized_labs", "standardized_vitals")
    delta_truoc = {b: lake.delta_table(lake.join(mt["std"], b)).version() for b in cac_bang}
    goc = standardize.chuan_hoa_xet_nghiem
    monkeypatch.setattr(standardize, "chuan_hoa_xet_nghiem",
                        lambda lab: (lambda df: df.withColumn("lab_value", df["lab_value"] * 3))(goc(lab)))
    with inject_errors.gay_loi_pipeline("can_nang_pound"):
        kq = standardize.main(mt["db"], mt["raw"], mt["std"], spark)
    breaking = [v for v in get_violations(mt["db"], severity="BREAKING") if v["run_id"] == kq["run_id"]]
    assert {(v["error_type"], v["affected_table"]) for v in breaking} == {
        ("PIPELINE_OUTPUT_DRIFT", "standardized_patients"), ("PIPELINE_OUTPUT_DRIFT", "standardized_labs")}
    assert kq["phien_ban"] == {} and kq["so_dong"] is None
    assert len(pv.get_dataset_versions(db_path=mt["db"])) == so_phien_ban
    assert {b: lake.delta_table(lake.join(mt["std"], b)).version() for b in cac_bang} == delta_truoc


def test_tat_loi_pipeline_thi_chay_lai_binh_thuong_va_dong_vi_pham(mt, spark):
    _chay(mt, spark)
    with inject_errors.gay_loi_pipeline("can_nang_pound"):
        kq_loi, _ = _chay(mt, spark)
    kq, ai_df = _chay(mt, spark)
    assert "standardized_patients" in kq["phien_ban"] and len(ai_df) == 95
    v = next(x for x in get_violations(mt["db"]) if x["error_type"] == "PIPELINE_OUTPUT_DRIFT")
    assert (v["run_id"], v["status"]) == (kq_loi["run_id"], "RESOLVED")


# ---------------------------------------------------------------------------
# Duyệt thay đổi schema và nguồn không đồng nhất
# ---------------------------------------------------------------------------

def test_duyet_doi_ten_cot_thi_lo_qua_cong_va_dong_vi_pham(mt, spark):
    from governance.lineage import get_impact_paths
    from governance.schema_registry import approve_rename

    _chay(mt, spark)
    sach = _ai_tren_dia(mt)
    vien = inject_errors.gay_loi("doi_ten", mt["raw"], mt["backup"], db_path=mt["db"])
    bang = f"raw_patient_hospital_{vien}"
    kq_loi, _ = _chay(mt, spark)
    assert kq_loi["bi_chan"] == [f"{bang} / {inject_errors.get_batch_3_dir(vien, mt['raw']).split('/')[-1]}"]

    ma = approve_rename("engineer_alice", bang, "weight", "admissionweight", "viện đổi tên cột cân nặng", mt["db"])
    kq, ai_df = _chay(mt, spark)
    assert kq["bi_chan"] == [] and len(ai_df) == 95
    pd.testing.assert_frame_equal(_ai_tren_dia(mt), sach)          # cân nặng đọc từ cột 'weight' như cũ
    v = next(x for x in get_violations(mt["db"]) if x["error_type"] == "SCHEMA_COLUMN_RENAMED")
    assert (v["run_id"], v["status"]) == (kq_loi["run_id"], "RESOLVED")
    lo = [b for b in pv.get_batches(kq["run_id"], mt["db"]) if b["mapping"]]
    assert [(b["table_name"], b["status"], b["mapping"]) for b in lo] == [
        (bang, "ACCEPTED", f"weight -> admissionweight (duyệt #{ma})")]
    assert any("standardized_patients.weight_kg" in d for d in get_impact_paths(bang, "weight", mt["db"]))


def test_nguon_khong_dong_nhat_len_toi_ai_ready(mt, spark, tmp_path):
    from governance.sample_data import make_eav_source
    from governance.sources import source_of_hospital
    from pipeline import ingest_raw, source_adapters

    landing = tmp_path / "landing_c2012"
    landing.mkdir()
    ky_vong = make_eav_source(landing)
    source_adapters.chuyen_ra_staging(source_of_hospital("c2012"), str(landing), str(tmp_path / "staging"))
    ingest_raw.main(mt["db"], str(tmp_path / "staging"), mt["raw"])
    kq, ai_df = _chay(mt, spark)

    assert kq["bi_chan"] == [] and len(ai_df) == 95 + len(ky_vong)
    ds = get_dataset("raw_patient_hospital_c2012", mt["db"])
    assert (ds["source_system"], ds["source_format"]) == ("challenge2012", "eav_long")
    assert get_dataset("raw_patient_hospital_A", mt["db"])["source_system"] == "eicu_demo"
    canh_bao = [v for v in get_violations(mt["db"], run_id=kq["run_id"]) if v["error_type"] == "SEMANTIC_MISMATCH"]
    assert sorted(v["affected_table"] for v in canh_bao) == ["raw_apache_hospital_c2012", "raw_patient_hospital_c2012",
                                                             "raw_vital_hospital_c2012"]
    assert 77.5 in set(ai_df["weight_kg"])
    assert int((ai_df["unitdischargestatus"] == "Expired").sum()) >= len(ky_vong) // 2


# ---------------------------------------------------------------------------
# Ba bảng gold tổng quát: ai_ready_encounters / ai_ready_vitals / ai_ready_labs (không đặc trưng hóa, không lọc cohort)
# ---------------------------------------------------------------------------

def test_bang_gold_giu_nguyen_chuoi_thoi_gian_va_khong_loc_cohort(spark):
    from governance.privacy import pseudonymize_id

    cot_bn = ["patient_id", "age", "gender", "weight_kg", "height_cm", "icu_los_min", "unitdischargestatus",
              "hospitaldischargestatus", "gcs", "source_hospital"]
    bn = spark.createDataFrame([
        (1, 70, "M", 80.0, 200.0, 300, "Alive", "Alive", 14, "A"),
        (2, 17, "F", 60.0, 160.0, 500, "Alive", "Alive", 15, "A"),        # dưới 18 tuổi: VẪN giữ (người dùng tự lọc)
        (3, 50, "F", 60.0, 160.0, 100, "Expired", "Expired", 15, "A"),    # nằm ICU < 240 phút: vẫn giữ
        (4, 60, "M", 70.0, 170.0, 900, "Alive", None, 15, "A"),           # thiếu nhãn bệnh viện: vẫn giữ, nhãn trống
        (5, 40, "F", 350.0, 170.0, None, "Expired", "Expired", None, "c2012"),
    ], cot_bn)
    sh = spark.createDataFrame([
        (1, -10, 200.0, 70.0, 99.0, 18.0, 37.0),                 # ngoài cửa sổ 24 giờ: vẫn giữ nguyên dòng
        (1, 0, 80.0, 60.0, 95.0, 20.0, 37.0),
        (1, 1440, 100.0, 90.0, 97.0, 30.0, 38.0),
        (1, 1500, 300.0, 200.0, 50.0, 60.0, 40.0),
        (99, 5, 80.0, 60.0, 95.0, 20.0, 37.0),                   # bệnh nhân không có trong patients -> bị loại
    ], ["patient_id", "observation_offset", "heartrate", "systemicmean", "sao2", "respiration", "temperature"])
    xn = spark.createDataFrame([
        (1, "Hgb", 10.0, 10), (1, "bedside glucose", 100.0, 20), (1, "Glucose", 200.0, 30),
        (1, "WBC x 1000", 150.0, 40), (1, "creatinine", 2.0, 2000), (1, "BUN", None, 50),
        (99, "Glucose", 90.0, 5),                                # mồ côi -> bị loại
    ], "patient_id long, lab_name string, lab_value double, lab_offset int")

    bang_enc = build_ai_ready.build_encounters(bn)
    assert bang_enc.columns == COT_ENC
    enc = {r["patient_hash"]: r.asDict() for r in bang_enc.collect()}
    assert set(enc) == {pseudonymize_id(i) for i in range(1, 6)}          # không lọc cohort
    r = enc[pseudonymize_id(1)]
    assert (r["source_system"], r["age"], r["gender"], r["gcs"], r["hospitaldischargestatus"]) == (
        "eicu_demo", 70, "M", 14, "Alive")
    assert r["bmi"] == 20.0 and r["person_hash"] is None                  # 80 / 2^2; nguồn không có mã người
    assert enc[pseudonymize_id(2)]["age"] == 17 and enc[pseudonymize_id(3)]["icu_los_min"] == 100
    assert enc[pseudonymize_id(4)]["hospitaldischargestatus"] is None
    r = enc[pseudonymize_id(5)]
    assert (r["source_system"], r["bmi"], r["gcs"], r["icu_los_min"]) == ("challenge2012", None, None, None)  # 350 kg

    bang_vit = build_ai_ready.build_vitals(sh, bn)
    assert bang_vit.columns == COT_VIT
    vit = bang_vit.collect()
    assert len(vit) == 4 and {r["patient_hash"] for r in vit} == {pseudonymize_id(1)}
    assert sorted(r["observation_offset"] for r in vit) == [-10, 0, 1440, 1500]
    assert {r["heartrate"] for r in vit} == {200.0, 80.0, 100.0, 300.0}   # không làm sạch / gom ở tầng này

    bang_lab = build_ai_ready.build_labs(xn, bn)
    assert bang_lab.columns == COT_LAB
    lab = bang_lab.collect()
    assert len(lab) == 6 and {r["patient_hash"] for r in lab} == {pseudonymize_id(1)}
    assert {r["lab_name"] for r in lab} == {"Hgb", "bedside glucose", "Glucose", "WBC x 1000", "creatinine", "BUN"}
    assert sorted(r["lab_offset"] for r in lab) == [10, 20, 30, 40, 50, 2000]
    assert any(r["lab_name"] == "BUN" and r["lab_value"] is None for r in lab)       # giá trị trống giữ nguyên


def test_gcs_tu_bang_apache(spark):
    from pipeline.standardize import gcs_theo_benh_nhan

    eicu = spark.createDataFrame([("1", "4", "6", "5"), ("2", "-1", "6", "5"), ("3", "4", "6", "9")],
                                 ["patientunitstayid", "eyes", "motor", "verbal"])
    assert {r["patient_id"]: r["gcs"] for r in gcs_theo_benh_nhan(eicu).collect()} == {1: 15, 2: None, 3: None}
    chi_tong = spark.createDataFrame([("7", "9"), ("8", "2")], ["patientunitstayid", "gcs"])   # 2 < 3 -> trống
    assert {r["patient_id"]: r["gcs"] for r in gcs_theo_benh_nhan(chi_tong).collect()} == {7: 9, 8: None}


def test_lam_sach_sinh_hieu(spark):
    from pipeline.standardize import chuan_hoa_sinh_hieu
    from governance.contracts import find_contract

    v = spark.createDataFrame([("1", "5", "80", "10", "0", "3", "98.6"), ("1", "10", "10", "70", "97", "20", "25")],
                              ["patientunitstayid", "observationoffset", "heartrate", "systemicmean", "sao2",
                               "respiration", "temperature"])
    v = v.withColumn("_file", F_lit("/x/hospital_A/2024-01-01_08-00-00/vitalPeriodic.csv"))
    dong = chuan_hoa_sinh_hieu(v, find_contract("raw_vital_hospital_A")).orderBy("observation_offset").collect()
    # Dòng 1: MAP 10 < 20, SaO2 0, nhịp thở 3 < 5 -> trống; 98,6 °F -> 37 °C
    assert (dong[0]["heartrate"], dong[0]["systemicmean"], dong[0]["sao2"], dong[0]["respiration"]) == (
        80.0, None, None, None)
    assert round(dong[0]["temperature"], 1) == 37.0 and dong[0]["source_hospital"] == "A"
    # Dòng 2: nhịp tim 10 < 20 (hợp đồng raw_vital) và nhiệt độ 25 °C < 30 -> trống
    assert (dong[1]["heartrate"], dong[1]["temperature"], dong[1]["systemicmean"]) == (None, None, 70.0)


def F_lit(gia_tri):
    from pyspark.sql import functions as F
    return F.lit(gia_tri)


def _them_apache(mt, vien="A"):
    """Thêm file apacheApsVar.csv (dữ liệu giả) vào mọi đợt của viện `vien` ở tầng raw rồi đăng ký lại catalog."""
    from governance.sample_data import make_apache
    from pipeline import ingest_raw

    for thu_muc in lake.glob(lake.join(mt["raw"], f"hospital_{vien}", "*")):
        with lake.open(lake.join(thu_muc, "patient.csv"), "rb") as f:
            apache = make_apache(pd.read_csv(f))
        with lake.open(lake.join(thu_muc, "apacheApsVar.csv"), "wb") as f:
            apache.to_csv(f, index=False)
    ingest_raw.register_raw_tables(mt["db"], mt["raw"])


def test_bang_gold_qua_3_tang(mt, spark):
    from governance.lineage import get_impact_paths

    _them_apache(mt, "A")
    kq = standardize.main(mt["db"], mt["raw"], mt["std"], spark)
    gold = {}
    build_ai_ready.main(mt["db"], mt["std"], mt["ai"], spark, ket_qua_gold=gold)
    enc = gold["encounters"]

    # Lô APACHE là không bắt buộc: chỉ viện A gửi, các viện khác vẫn qua cổng đủ
    assert kq["bi_chan"] == [] and kq["trang_thai_lo"]["apache:ACCEPTED"] == 3
    assert get_dataset("raw_apache_hospital_A", mt["db"])["row_count"] == 40
    assert get_dataset("raw_apache_hospital_B", mt["db"]) is None
    assert kq["phien_ban"].keys() == {"standardized_patients", "standardized_labs", "standardized_vitals"}

    # encounters: mọi lượt nằm ICU, KHÔNG lọc cohort; patient_hash duy nhất, đã giả danh
    assert list(enc.columns) == COT_ENC and len(enc) == 95
    assert enc["patient_hash"].str.fullmatch(r"[0-9a-f]{64}").all() and enc["patient_hash"].is_unique
    assert set(enc["source_system"]) == {"eicu_demo"}

    # Chỉ viện A gửi APACHE nên chỉ một phần lượt nằm ICU có GCS; BMI được tính
    assert 0 < enc["gcs"].notna().sum() < len(enc) and enc["bmi"].between(10, 80).sum() > 0

    # vitals / labs: chuỗi thời gian nguyên vẹn, mọi patient_hash đều thuộc encounters
    cot_mong_doi = {AI_VIT: COT_VIT, AI_LAB: COT_LAB}
    for ten, so_dong in ((AI_VIT, gold["vitals"]), (AI_LAB, gold["labs"])):
        df = lake.delta_table(lake.join(mt["ai"], ten)).to_pandas()
        assert list(df.columns) == cot_mong_doi[ten] and len(df) == so_dong > 0
        assert set(df["patient_hash"]) <= set(enc["patient_hash"])
    vit = lake.delta_table(lake.join(mt["ai"], AI_VIT)).to_pandas()
    assert vit["respiration"].notna().sum() > 0 and vit["observation_offset"].notna().all()

    # Catalog, Delta Lake, provenance: truy ngược về đủ các lô nguồn (cả lô APACHE ở encounters)
    for ten, so_dong in ((AI_ENC, len(enc)), (AI_VIT, gold["vitals"]), (AI_LAB, gold["labs"])):
        ds = get_dataset(ten, mt["db"])
        assert ds["tier"] == "ai_ready" and ds["row_count"] == so_dong and ds["contract"] == f"{ten} v2.0"
        assert lake.isdir(lake.join(mt["ai"], ten, "_delta_log"))
        phien_ban = pv.get_latest_version(ten, mt["db"])
        assert pv.source_batches(phien_ban["id"], mt["db"]) and pv.verify_version(phien_ban["id"], mt["db"])["ok"]
    phien_ban = pv.get_latest_version(AI_ENC, mt["db"])
    lo = pv.source_batches(phien_ban["id"], mt["db"])
    assert {b["table_name"] for b in lo if "apache" in b["table_name"]} == {"raw_apache_hospital_A"}
    assert get_impact_paths("raw_apache_hospital_A", "eyes", mt["db"]) == [
        "raw_apache_hospital_A.eyes -> standardized_patients.gcs -> ai_ready_encounters.gcs"]

    # Nhà nghiên cứu đọc được cả ba bảng (đã giả danh), khách bị từ chối
    for ten in (AI_ENC, AI_VIT, AI_LAB):
        assert len(read_table("researcher_bob", ten, db_path=mt["db"])) == get_dataset(ten, mt["db"])["row_count"]
    with pytest.raises(AccessDenied):
        read_table("guest_charlie", AI_ENC, db_path=mt["db"])


# ---------------------------------------------------------------------------
# gate3 - AI readiness: lỗi đúng từng dòng nhưng sai ở mức bộ dữ liệu
# ---------------------------------------------------------------------------

def test_glucose_sai_don_vi_qua_gate12_nhung_bi_gate3_chan(mt, spark, monkeypatch):
    from governance import readiness

    # Dữ liệu giả: mỗi đợt chỉ ~8 bệnh nhân có glucose (dữ liệu thật: >= 10)
    monkeypatch.setattr(readiness, "MIN_BN_LO", 5)
    _chay(mt, spark)
    sach = _bang_tren_dia(mt, AI_LAB)
    vien = inject_errors.gay_loi("glucose_mmol", mt["raw"], mt["backup"], db_path=mt["db"])
    lo = f"hospital_{vien}/{inject_errors.get_batch_3_dir(vien, mt['raw']).split('/')[-1]}"
    moc = max([v["id"] for v in get_violations(mt["db"])], default=0)
    kq_loi, ai_loi = _chay(mt, spark)
    assert kq_loi["bi_chan"] == []                                  # gate1 / gate2: giá trị vẫn hợp lệ từng dòng
    breaking = get_violations(mt["db"], severity="BREAKING", since_id=moc)
    glucose = [v for v in breaking if v["error_type"] == "DISTRIBUTION_INCONSISTENCY" and lo in v["details"]
               and "'glucose'" in v["details"]]
    # Một vi phạm, ghi vào bảng nguồn (standardized_labs), chỉ ra ai_ready_labs bị ảnh hưởng: chỉ gate3 bắt được
    assert [v["affected_table"] for v in glucose] == ["standardized_labs"]
    assert AI_LAB in glucose[0]["affected_ai_table"].split(",")
    assert ai_loi is not None                                       # encounters không có glucose: vẫn được ghi
    pd.testing.assert_frame_equal(_bang_tren_dia(mt, AI_LAB), sach)   # ai_ready_labs giữ phiên bản sạch

    inject_errors.sua_lai(vien, mt["raw"], mt["backup"], db_path=mt["db"])
    kq, ai_df = _chay(mt, spark)
    assert ai_df is not None and len(ai_df) == 95
    ids = {v["id"] for v in glucose}
    assert all(v["status"] == "RESOLVED" for v in get_violations(mt["db"]) if v["id"] in ids)


def test_bang_standardized_co_ma_nguoi_nhung_ai_ready_khong_co(mt, spark):
    _chay(mt, spark)
    std = lake.delta_table(lake.join(mt["std"], "standardized_patients")).to_pandas()
    assert std["person_id"].notna().all() and std["person_id"].str.startswith("00").all()
    assert "person_id" not in _ai_tren_dia(mt).columns
    assert "person_id" not in read_table("analyst_dave", "standardized_patients", db_path=mt["db"]).columns


# ---------------------------------------------------------------------------
# Chạy định kỳ: pipeline/run_pipeline.py
# ---------------------------------------------------------------------------

def test_chay_dinh_ky_chi_chay_khi_co_viec(mt, spark):
    from pipeline import run_pipeline

    tham_so = dict(db_path=mt["db"], raw_dir=mt["raw"], std_dir=mt["std"], ai_dir=mt["ai"], spark=spark)
    kq = run_pipeline.chay(chi_khi_co_moi=True, **tham_so)
    assert kq["ly_do"] == ["chưa từng chạy"] and kq["trang_thai"] == "SUCCESS"
    assert kq["ai_ready_encounters"] == 95
    # standardize + build_ai_ready nằm trong CÙNG một lần chạy
    assert {v["run_id"] for v in pv.get_dataset_versions(db_path=mt["db"])} == {kq["run_id"]}

    assert run_pipeline.ly_do_can_chay(mt["db"], mt["raw"]) == []
    assert run_pipeline.chay(chi_khi_co_moi=True, **tham_so) is None          # không có việc -> bỏ qua
    so_lan = len(pv.get_runs(db_path=mt["db"]))

    inject_errors.gay_loi("thieu_can_nang", mt["raw"], mt["backup"], db_path=mt["db"])         # viện gửi lại file đợt 3
    assert run_pipeline.ly_do_can_chay(mt["db"], mt["raw"]) == ["1 file raw bị sửa ở 1 viện (B)"]
    kq2 = run_pipeline.chay(chi_khi_co_moi=True, **tham_so)
    assert kq2["trang_thai"] == "PARTIAL" and len(pv.get_runs(db_path=mt["db"])) == so_lan + 1


def test_duyet_code_xong_thi_lich_tu_chay_lai_dung_mot_lan(mt, spark):
    from governance.pipeline_drift import approve_code_version
    from pipeline import run_pipeline

    tham_so = dict(db_path=mt["db"], raw_dir=mt["raw"], std_dir=mt["std"], ai_dir=mt["ai"], spark=spark)
    run_pipeline.chay(**tham_so)
    with inject_errors.gay_loi_pipeline("can_nang_pound"):
        run_pipeline.chay(chi_khi_co_moi=True, **tham_so)                      # code đổi -> chạy, bị chặn
        assert run_pipeline.chay(chi_khi_co_moi=True, **tham_so) is None       # chưa duyệt: không chạy lặp
        approve_code_version("engineer_alice", pv.get_code_version(), "cố ý đổi đơn vị", mt["db"])
        kq = run_pipeline.chay(chi_khi_co_moi=True, **tham_so)
        assert kq["ly_do"] == ["phiên bản code vừa được duyệt"] and kq["ai_ready_encounters"] == 95
        assert run_pipeline.ly_do_can_chay(mt["db"], mt["raw"]) == []
    lech = [v for v in get_violations(mt["db"]) if v["error_type"] == "PIPELINE_OUTPUT_DRIFT"]
    assert lech and {v["status"] for v in lech} == {"RESOLVED"}


def test_chay_dinh_ky_khong_chay_chong(mt, spark):
    from pipeline import run_pipeline

    with run_pipeline.khoa_chay(mt["db"]) as duoc:
        assert duoc
        assert run_pipeline.chay(db_path=mt["db"], raw_dir=mt["raw"], std_dir=mt["std"], ai_dir=mt["ai"],
                                 spark=spark) is None
    assert pv.get_runs(db_path=mt["db"]) == []


# ---------------------------------------------------------------------------
# Dựng lại theo viện, file đã nhận bị sửa
# ---------------------------------------------------------------------------

def _doc_std(mt, bang):
    df = read_table("engineer_alice", bang, db_path=mt["db"])
    return df.sort_values(list(df.columns)).reset_index(drop=True)[sorted(df.columns)]


def test_chi_dung_lai_vien_co_thay_doi_va_giong_dung_lai_toan_bo(mt, spark, monkeypatch):
    from governance.lineage import get_lineage_edges

    kq_1, _ = _chay(mt, spark)
    assert kq_1["dung_lai"] == "toàn bộ"
    assert dataset_partition(mt) == ["source_hospital"]
    truoc = _doc_std(mt, "standardized_patients")

    # Không có gì đổi: không đọc lại raw, không ghi; phiên bản của lần chạy này trỏ tới đúng phiên bản Delta cũ
    kq_2, ai_2 = _chay(mt, spark)
    assert kq_2["dung_lai"] == [] and len(ai_2) == 95
    for ten, ma in kq_2["phien_ban"].items():
        cu, moi = (next(v for v in pv.get_dataset_versions(ten, mt["db"]) if v["id"] == m)
                   for m in (kq_1["phien_ban"][ten], ma))
        assert ma != kq_1["phien_ban"][ten] and (moi["table_version"], moi["checksum"]) == (cu["table_version"],
                                                                                           cu["checksum"])

    # Viện B gửi đè đợt 3 (nội dung khác, gate2 chặn): cảnh báo file đã nhận bị sửa; chỉ B được dựng lại, không còn
    # đợt 3 của B
    inject_errors.gay_loi("thieu_can_nang", mt["raw"], mt["backup"], db_path=mt["db"])
    kq_3, _ = _chay(mt, spark)
    assert kq_3["dung_lai"] == ["B"] and kq_3["so_dong"] == 85
    sua = [v for v in get_violations(mt["db"]) if v["error_type"] == "RAW_BATCH_MODIFIED"]
    assert [(v["affected_table"], v["severity"]) for v in sua] == [("raw_patient_hospital_B", "WARNING")]
    sau = _doc_std(mt, "standardized_patients")
    khac_b = truoc["source_hospital"] != "B"
    pd.testing.assert_frame_equal(sau[sau["source_hospital"] != "B"].reset_index(drop=True),
                                  truoc[khac_b].reset_index(drop=True))
    assert set(sau.loc[sau["source_hospital"] == "B", "source_batch"]) == \
        set(truoc.loc[truoc["source_hospital"] == "B", "source_batch"]) - {_dot_3_cua(mt, "B")}
    # Lineage: cạnh của viện A, C không bị mất khi chỉ ghi lại phân vùng của B
    nguon = {c["source_table"] for c in get_lineage_edges(mt["db"], "standardized_patients", origin="openlineage")}
    assert {"raw_patient_hospital_A", "raw_patient_hospital_B", "raw_patient_hospital_C"} <= nguon

    # Dựng lại toàn bộ cho cùng kết quả
    tung_phan = {b: _doc_std(mt, b) for b in standardize.BANG_STD}
    monkeypatch.setattr(standardize, "vien_can_dung_lai", lambda *a, **k: (None, "kiểm thử"))
    kq_4, _ = _chay(mt, spark)
    assert kq_4["dung_lai"] == "toàn bộ"
    for b in standardize.BANG_STD:
        pd.testing.assert_frame_equal(_doc_std(mt, b), tung_phan[b])


def _dot_3_cua(mt, vien):
    return f"hospital_{vien}/" + lake.basename(inject_errors.get_batch_3_dir(vien, mt["raw"]))


def dataset_partition(mt):
    from catalog_access.data_access import partition_columns

    return partition_columns(lake.join(mt["std"], "standardized_patients"))
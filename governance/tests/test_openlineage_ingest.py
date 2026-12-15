"""
Kiểm thử thu lineage tự động từ sự kiện OpenLineage (governance/openlineage_ingest.py) - KHÔNG cần Spark:
sự kiện mẫu trong fixtures/openlineage_su_kien_mau.jsonl lấy từ lần chạy thật của pipeline trên dữ liệu giả
(OpenLineage 1.55.0, Spark 4.2), đường dẫn gốc thay bằng __GOC__:
  - standardized_patients (START + COMPLETE): bỏ bớt viện C và đợt 3 cho gọn;
  - ai_ready_encounters (START + COMPLETE): ghi lại ngày 12/12/2026 sau khi bỏ bảng ai_ready_mortality_24h;
  - standardized_labs (COMPLETE): sửa để input đặt tên theo THƯ MỤC đợt gửi thay vì từng file.
"""

import json
import os
from types import SimpleNamespace

import pytest

from catalog_access import get_audit_logs, register_dataset
from governance import openlineage_ingest as ol
from governance.lineage import get_affected_ai_tables, get_impact_paths, get_lineage_edges, record_lineage
from governance.violation_engine import get_violations, report_violation, update_affected_ai_tables
from pipeline.spark_session import OPENLINEAGE_LISTENER

FIXTURE = os.path.join(os.path.dirname(__file__), "fixtures", "openlineage_su_kien_mau.jsonl")
STD_P = "standardized_patients"
ENC = "ai_ready_encounters"


@pytest.fixture
def su_kien(tmp_path):
    """Sự kiện mẫu với gốc dữ liệu là thư mục tạm; ghi ra tệp JSON-lines như file transport của OpenLineage."""
    goc = str(tmp_path / "lake")
    noi_dung = open(FIXTURE, encoding="utf-8").read().replace("__GOC__", goc)
    tep = tmp_path / "su_kien"
    tep.write_text(noi_dung, encoding="utf-8")
    return SimpleNamespace(goc=goc, tep=str(tep), ds=[json.loads(d) for d in noi_dung.splitlines() if d.strip()])


def _spark_gia(tep):
    """Đủ cho openlineage_ingest: chỉ đọc cấu hình listener và nơi ghi sự kiện."""
    cau_hinh = {"spark.extraListeners": OPENLINEAGE_LISTENER, "spark.openlineage.transport.location": tep}
    return SimpleNamespace(sparkContext=SimpleNamespace(getConf=lambda: cau_hinh))


def _khoa(canh):
    return {c.khoa for c in canh}


# ---------------------------------------------------------------------------
# Phân tích sự kiện -> cạnh
# ---------------------------------------------------------------------------

def test_chi_lay_su_kien_complete_cua_dung_bang(su_kien):
    duong_dan = f"{su_kien.goc}/std/{STD_P}"
    tim = ol.su_kien_cua_bang(su_kien.ds, duong_dan)
    assert tim is not None and tim["eventType"] == "COMPLETE"          # bỏ qua START dù cũng có columnLineage
    assert ol.su_kien_cua_bang(su_kien.ds, f"{su_kien.goc}/std/bang_khong_co") is None


def test_phan_tich_standardized_patients_thanh_canh(su_kien, db_path):
    duong_dan = f"{su_kien.goc}/std/{STD_P}"
    canh, khong_ro = ol.canh_tu_su_kien(ol.su_kien_cua_bang(su_kien.ds, duong_dan), duong_dan, STD_P,
                                        ol.AnhXaDataset(db_path))
    khoa = _khoa(canh)
    assert not khong_ro
    for vien in "AB":
        assert (f"raw_patient_hospital_{vien}", "admissionweight", "weight_kg", "direct") in khoa
        assert (f"raw_patient_hospital_{vien}", "admissionheight", "height_cm", "direct") in khoa
        assert (f"raw_vital_hospital_{vien}", "heartrate", "heartrate_mean", "direct") in khoa
        # Male/Female -> M/F/U: giá trị đích là hằng số, cột nguồn chỉ quyết định nhánh -> gián tiếp
        assert (f"raw_patient_hospital_{vien}", "gender", "gender", "indirect") in khoa
        # Cột metadata _metadata.file_path của Spark -> '_file' như cạnh viết tay cũ
        assert (f"raw_patient_hospital_{vien}", "_file", "source_hospital", "direct") in khoa
    assert not any("hospital_C" in c.nguon for c in canh)              # viện C đã bị bỏ khỏi sự kiện mẫu
    can_nang = next(c for c in canh if c.khoa == ("raw_patient_hospital_A", "admissionweight", "weight_kg", "direct"))
    assert can_nang.mo_ta.startswith("ép số thực")                      # mô tả từ lineage_descriptions.yaml
    gioi = next(c for c in canh if c.khoa == ("raw_patient_hospital_A", "gender", "gender", "indirect"))
    assert gioi.mo_ta == "tự động (OpenLineage): INDIRECT/CONDITIONAL"


def test_phan_tich_bang_ai_ready_encounters(su_kien, db_path):
    duong_dan = f"{su_kien.goc}/ai/{ENC}"
    canh, khong_ro = ol.canh_tu_su_kien(ol.su_kien_cua_bang(su_kien.ds, duong_dan), duong_dan, ENC,
                                        ol.AnhXaDataset(db_path))
    khoa = _khoa(canh)
    assert not khong_ro
    assert {(STD_P, "weight_kg", "bmi", "direct"), (STD_P, "height_cm", "bmi", "direct")} <= khoa
    assert (STD_P, "source_hospital", "source_system", "indirect") in khoa    # tra sources/*.yaml theo mã viện
    # Bảng gold tổng quát: chỉ lấy từ standardized_patients, không lọc cohort (không có cạnh gián tiếp tuổi -> bmi),
    # không gom đặc trưng sinh hiệu / xét nghiệm
    assert {c.nguon for c in canh} == {STD_P}
    assert (STD_P, "age", "bmi", "indirect") not in khoa
    assert {c.kind for c in canh if c.cot_dich not in ("source_system",)} == {"direct"}
    bam = next(c for c in canh if c.khoa == (STD_P, "patient_id", "patient_hash", "direct"))
    assert "HMAC" in bam.mo_ta


def test_input_dat_ten_theo_thu_muc_dot_gui(su_kien, db_path, tmp_path):
    """OpenLineage có thể đặt tên input theo thư mục: suy loại bảng từ tiêu đề các file trong thư mục."""
    for vien in "AB":
        for dot in ("2026-12-04_08-00-00", "2026-12-04_14-00-00"):
            thu_muc = tmp_path / "lake" / "raw" / f"hospital_{vien}" / dot
            thu_muc.mkdir(parents=True)
            (thu_muc / "lab.csv").write_text("patientunitstayid,labname,labresult,labresultoffset\n")
            (thu_muc / "patient.csv").write_text("patientunitstayid,age,gender\n")
    duong_dan = f"{su_kien.goc}/std/standardized_labs"
    canh, khong_ro = ol.canh_tu_su_kien(ol.su_kien_cua_bang(su_kien.ds, duong_dan), duong_dan, "standardized_labs",
                                        ol.AnhXaDataset(db_path))
    khoa = _khoa(canh)
    assert not khong_ro
    assert ("raw_lab_hospital_A", "labresult", "lab_value", "direct") in khoa
    assert not any(c.nguon.startswith("raw_patient") and c.cot_nguon == "labresult" for c in canh)
    # Cột có ở nhiều loại file trong cùng thư mục -> cạnh từ mọi loại (thừa còn hơn thiếu khi tra tác động)
    assert {("raw_lab_hospital_B", "patientunitstayid", "patient_id", "direct"),
            ("raw_patient_hospital_B", "patientunitstayid", "patient_id", "direct")} <= khoa


def test_anh_xa_duong_dan_ve_bang(db_path):
    register_dataset("standardized_vitals", hospital="Toàn hệ thống", tier="standardized", owner="x", db_path=db_path,
                     file_path="s3://lakehouse/standardized/bang_vitals_ten_khac")
    anh_xa = ol.AnhXaDataset(db_path)
    assert anh_xa("file", "/d/raw/hospital_146/2026-01-01_08-00-00/vitalPeriodic.csv", "heartrate") == [
        ("raw_vital_hospital_146", "heartrate")]
    assert anh_xa("file", "/d/raw/hospital_7/dot/apacheApsVar.csv", "_metadata") == [("raw_apache_hospital_7", "_file")]
    assert anh_xa("s3a://lakehouse", "raw/hospital_B/dot/patient.csv", "age") == [("raw_patient_hospital_B", "age")]
    # Bảng Delta: theo datasets.file_path của catalog (s3a:// và s3:// là một), không có thì theo tên thư mục
    assert anh_xa("s3://lakehouse", "standardized/bang_vitals_ten_khac", "sao2") == [("standardized_vitals", "sao2")]
    assert anh_xa("file", "/x/ai_ready/ai_ready_encounters", "age") == [("ai_ready_encounters", "age")]
    assert anh_xa("file", "/tmp/bang_la", "a") == []


# ---------------------------------------------------------------------------
# Ghi cạnh: thay thế, báo thay đổi, kiểm tra độ đầy đủ
# ---------------------------------------------------------------------------

def _canh(*cap, kind="direct"):
    return [ol.Canh(n, cn, cd, kind, "mô tả") for n, cn, cd in cap]


def test_thay_the_canh_khi_cong_thuc_doi(db_path):
    record_lineage(STD_P, ENC, {"age": "bmi"}, "viết tay cũ", db_path)                         # origin manual
    record_lineage("nguon_x", ENC, {"p": "bmi"}, "sổ nguồn", db_path, origin="source_registry")
    ban_dau = _canh((STD_P, "weight_kg", "bmi"), (STD_P, "height_cm", "bmi"))

    lan_1 = ol.thay_the_canh(ENC, ban_dau, db_path)
    assert lan_1["lan_dau"] and ol.bao_thay_doi(ENC, lan_1, db_path) is None   # lần đầu: chỉ ghi audit
    canh = {(c["source_table"], c["source_column"], c["origin"]) for c in get_lineage_edges(db_path, ENC)}
    assert canh == {(STD_P, "weight_kg", "openlineage"), (STD_P, "height_cm", "openlineage"),
                    ("nguon_x", "p", "source_registry")}               # cạnh viết tay bị thay, sổ nguồn giữ nguyên

    lan_2 = ol.thay_the_canh(ENC, ban_dau, db_path)
    assert (lan_2["them"], lan_2["bot"], lan_2["lan_dau"]) == ([], [], False)

    lan_3 = ol.thay_the_canh(ENC, _canh((STD_P, "weight_kg", "bmi")), db_path)    # BMI bỏ chiều cao
    assert lan_3["bot"] == [(STD_P, "height_cm", "bmi", "direct")] and not lan_3["them"]
    vp = ol.bao_thay_doi(ENC, lan_3, db_path)
    assert (vp["error_type"], vp["severity"]) == ("LINEAGE_CHANGED", "INFO")
    assert "bớt 1 cạnh: standardized_patients.height_cm -> bmi (direct)" in vp["details"]
    assert {c["source_column"] for c in get_lineage_edges(db_path, ENC, origin="openlineage")} == {"weight_kg"}
    assert {"lineage_initialized", "lineage_changed"} <= {d["action"] for d in get_audit_logs(db_path=db_path)}


def test_mo_ta_thay_doi_tach_cong_thuc_va_danh_sach_vien():
    cu = [("raw_patient_hospital_1", "age", "age", "direct"), ("raw_patient_hospital_2", "age", "age", "direct")]
    moi = [("raw_patient_hospital_1", "age", "age", "direct")]
    mo_ta = ol.mo_ta_thay_doi(STD_P, cu, moi)
    assert "viện không còn dữ liệu chảy vào: 2" in mo_ta and "công thức" not in mo_ta


def test_kiem_tra_do_day_du_va_loi_thoi(db_path):
    record_lineage("raw_vital_hospital_A", "standardized_vitals", {"heartrate": "heartrate", "sao2": "sao2"},
                   db_path=db_path, origin="openlineage")
    record_lineage("standardized_vitals", "ai_ready_vitals", {"sao2": "sao2"}, db_path=db_path, origin="openlineage")
    vi_pham = ol.kiem_tra_do_day_du("standardized_vitals", ["heartrate", "temperature"], db_path)
    assert sorted((v["error_type"], v["column"]) for v in vi_pham) == [
        ("LINEAGE_INCOMPLETE", "temperature"), ("LINEAGE_STALE", "sao2"), ("LINEAGE_STALE", "sao2")]
    assert all(v["severity"] == "WARNING" for v in vi_pham)


def test_cot_doi_ten_da_duyet_ghi_theo_ten_hop_dong(db_path):
    """Viện B gửi cân nặng dưới tên 'weight', đã duyệt = admissionweight: chỉ MỘT cạnh, theo tên hợp đồng."""
    from catalog_access.init_db import get_db_connection

    conn = get_db_connection(db_path)
    conn.execute("INSERT INTO schema_approvals (table_name, source_column, target_column, approved_by, approved_at) "
                 "VALUES ('raw_patient_hospital_B', 'weight', 'admissionweight', 'engineer_alice', '2026-01-01')")
    conn.commit()
    conn.close()
    anh_xa = ol.AnhXaDataset(db_path)
    assert anh_xa("file", "/d/raw/hospital_B/dot_3/patient.csv", "weight") == [("raw_patient_hospital_B",
                                                                                "admissionweight")]
    # Đổi tên chỉ áp cho đúng bảng đã duyệt
    assert anh_xa("file", "/d/raw/hospital_C/dot_3/patient.csv", "weight") == [("raw_patient_hospital_C", "weight")]
    canh = [ol.Canh(*anh_xa("file", f"/d/raw/hospital_B/{dot}/patient.csv", cot)[0], "weight_kg", "direct", "x")
            for dot, cot in (("dot_1", "admissionweight"), ("dot_3", "weight"))]
    ol.thay_the_canh(STD_P, canh, db_path)
    assert {(c["source_table"], c["source_column"]) for c in get_lineage_edges(db_path, STD_P)} == {
        ("raw_patient_hospital_B", "admissionweight")}


# ---------------------------------------------------------------------------
# Thứ tự trong pipeline: cổng chạy trước khi có lineage tự động
# ---------------------------------------------------------------------------

def test_vien_chua_co_canh_tra_theo_vien_cung_loai(db_path):
    record_lineage("raw_patient_hospital_A", STD_P, {"admissionweight": "weight_kg"}, db_path=db_path,
                   origin="openlineage")
    record_lineage(STD_P, ENC, {"weight_kg": "bmi"}, db_path=db_path, origin="openlineage")
    # Viện Z chỉ có cạnh tham số gốc -> raw (sổ nguồn), chưa có cạnh đi ra: tra theo viện A cùng loại bảng
    record_lineage("nguon_c2012", "raw_patient_hospital_Z", {"Weight": "admissionweight"}, db_path=db_path,
                   origin="source_registry")
    assert get_affected_ai_tables("raw_patient_hospital_Z", "admissionweight", db_path) == [ENC]
    assert get_impact_paths("raw_patient_hospital_Z", "admissionweight", db_path) == [
        f"raw_patient_hospital_Z.admissionweight -> {STD_P}.weight_kg -> {ENC}.bmi"]
    assert get_affected_ai_tables("raw_lab_hospital_Z", "labresult", db_path) == []     # không có bảng lab mẫu


def test_tra_lai_bang_ai_cho_vi_pham_sau_khi_co_lineage(db_path):
    from catalog_access import audit_context

    with audit_context(run_id="run_dau_tien", batch="hospital_A/dot1"):
        vp = report_violation("COMPLETENESS", "BREAKING", "raw_patient_hospital_A", "thiếu", column="admissionweight",
                              db_path=db_path, in_ra=False)
    assert vp["affected_ai_tables"] == []                                  # DB mới: chưa có lineage nào
    record_lineage("raw_patient_hospital_A", STD_P, {"admissionweight": "weight_kg"}, db_path=db_path,
                   origin="openlineage")
    record_lineage(STD_P, ENC, {"weight_kg": "bmi"}, db_path=db_path, origin="openlineage")
    assert update_affected_ai_tables(["run_dau_tien"], db_path) == 1
    assert get_violations(db_path, run_id="run_dau_tien")[0]["affected_ai_table"] == ENC


# ---------------------------------------------------------------------------
# Điểm vào thu_lineage (Spark giả: chỉ cấu hình)
# ---------------------------------------------------------------------------

def test_thu_lineage_tu_tep_su_kien(su_kien, db_path, tmp_path):
    duong_dan = f"{su_kien.goc}/std/{STD_P}"
    cot = ["patient_id", "age", "gender", "weight_kg", "unitdischargestatus", "source_hospital", "source_batch",
           "height_cm", "icu_los_min", "hospitaldischargestatus", "person_id", "heartrate_mean", "gcs"]
    kq = ol.thu_lineage(_spark_gia(su_kien.tep), STD_P, duong_dan, cot, 0, db_path)
    assert kq["nguon"] == "openlineage" and kq["so_canh"] > 0
    assert {c["origin"] for c in get_lineage_edges(db_path, STD_P)} == {"openlineage"}
    # Sự kiện đã dùng được lưu trong metadata DB (bảng openlineage_events), đánh dấu dùng cho bảng nào
    from catalog_access.init_db import get_db_connection
    conn = get_db_connection(db_path)
    try:
        dung = conn.execute("SELECT used_for, used_in_run FROM openlineage_events WHERE used_for = ?",
                            (STD_P,)).fetchall()
    finally:
        conn.close()
    assert [tuple(d) for d in dung] == [(STD_P, "ngoai_lan_chay")]
    # gcs không có cạnh đi vào (dữ liệu giả không có bảng APACHE)
    assert [(v["error_type"], v["column"]) for v in kq["vi_pham"]] == [("LINEAGE_INCOMPLETE", "gcs")]


def test_het_gio_cho_su_kien_thi_dung_lineage_viet_tay(tmp_path, db_path, monkeypatch):
    monkeypatch.setenv("OPENLINEAGE_CHO_GIAY", "0.2")
    tep = tmp_path / "rong"
    tep.write_text("")
    kq = ol.thu_lineage(_spark_gia(str(tep)), ENC, str(tmp_path / ENC), ["bmi"], 0, db_path)
    assert kq["nguon"] == "du_phong" and "không thấy sự kiện COMPLETE" in kq["ly_do"]
    assert {c["origin"] for c in get_lineage_edges(db_path, ENC)} == {"manual"}
    assert any(v["error_type"] == "LINEAGE_FALLBACK" for v in get_violations(db_path, severity="WARNING"))


def test_tat_openlineage_thi_dung_lineage_viet_tay(db_path, monkeypatch):
    monkeypatch.setenv("OPENLINEAGE_ENABLED", "0")
    kq = ol.thu_lineage(None, "standardized_labs", "/khong/dung", ["patient_id", "lab_name"], 0, db_path,
                        cac_vien=["146"])
    assert (kq["nguon"], kq["ly_do"]) == ("du_phong", "OPENLINEAGE_ENABLED=0")
    assert {c["source_table"] for c in get_lineage_edges(db_path, "standardized_labs")} == {"raw_lab_hospital_146"}
    fb = [v for v in get_violations(db_path) if v["error_type"] == "LINEAGE_FALLBACK"]
    assert len(fb) == 1 and "OPENLINEAGE_ENABLED=0" in fb[0]["details"]


def test_so_sanh_voi_viet_tay(su_kien, db_path):
    for bang, thu_muc in ((STD_P, "std"), (ENC, "ai")):
        ol.thu_lineage(_spark_gia(su_kien.tep), bang, f"{su_kien.goc}/{thu_muc}/{bang}", [], 0, db_path)
    ss = ol.so_sanh_voi_viet_tay(db_path)
    assert (STD_P, "height_cm", ENC, "bmi") in ss["chung"]
    assert ("raw_patient_hospital_*", "_file", STD_P, "source_hospital") in ss["chung"]
    assert 0 < ss["do_phu"] <= 1

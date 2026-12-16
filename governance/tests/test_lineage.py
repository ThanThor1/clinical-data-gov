"""Kiểm thử lineage: ghi không trùng, dựng đồ thị, tìm bảng AI-ready bị ảnh hưởng."""

from catalog_access import register_dataset
from governance.lineage import (
    build_graph,
    get_affected_ai_tables,
    get_downstream_tables,
    get_impact_paths,
    get_lineage_edges,
    record_lineage,
    record_sample_lineage,
)

ENC, VIT, LAB = "ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs"   # ba bảng gold tổng quát
# Tra theo BẢNG (thận trọng): raw_patient / raw_vital đi qua standardized_patients, bảng mà cả ba bảng AI-ready dùng
# (ai_ready_vitals / ai_ready_labs dùng standardized_patients để lọc dòng mồ côi)
BA_BANG_AI = [ENC, LAB, VIT]


def test_ghi_lineage_khong_trung(db_path):
    for _ in range(3):
        record_lineage("raw_patient_hospital_B", "standardized_patients",
                       {"admissionweight": "weight_kg", "patientunitstayid": "patient_id"},
                       db_path=db_path)
    canh = get_lineage_edges(db_path)
    assert len(canh) == 2
    assert canh[0]["transformation"] == "direct"


def test_goi_dung_3_tham_so_khong_truyen_db(db_path, monkeypatch):
    """Pipeline gọi record_lineage(nguon, dich, anh_xa_cot) không truyền db_path."""
    import catalog_access.init_db as init_db
    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", db_path)
    record_lineage("raw_patient_hospital_A", "standardized_patients", {"age": "age"})
    assert len(get_lineage_edges(db_path)) == 1


def test_do_thi_co_node_cot_va_node_bang(db_path):
    record_sample_lineage(db_path)
    g = build_graph(db_path)
    assert g.nodes["raw_patient_hospital_B.admissionweight"]["kind"] == "column"
    assert g.nodes["raw_patient_hospital_B"]["kind"] == "table"
    assert g.has_edge("raw_patient_hospital_B", "standardized_patients")
    assert g.has_edge("standardized_patients.weight_kg", f"{ENC}.weight_kg")


def test_bang_raw_patient_va_vital_noi_toi_ai_ready(db_path):
    record_sample_lineage(db_path)
    for vien in "ABC":
        for loai in ("patient", "vital"):
            bang = f"raw_{loai}_hospital_{vien}"
            assert get_affected_ai_tables(bang, db_path=db_path) == BA_BANG_AI, bang
        assert get_downstream_tables(f"raw_patient_hospital_{vien}", db_path=db_path) == [
            *BA_BANG_AI, "standardized_patients"]
        assert get_downstream_tables(f"raw_vital_hospital_{vien}", db_path=db_path) == [
            *BA_BANG_AI, "standardized_patients", "standardized_vitals"]


def test_bang_raw_lab_toi_ai_ready_qua_standardized_labs(db_path):
    """ai_ready_labs ghép từ 2 bảng standardized: raw_lab -> standardized_labs (+ standardized_patients lọc mồ côi)."""
    record_sample_lineage(db_path)
    for vien in "ABC":
        bang = f"raw_lab_hospital_{vien}"
        assert get_downstream_tables(bang, db_path=db_path) == [LAB, "standardized_labs"]
        assert get_affected_ai_tables(bang, "labresult", db_path) == [LAB]
        # Bảng gold tổng quát: giữ nguyên giá trị từng lần xét nghiệm, không gom đặc trưng
        assert get_impact_paths(bang, "labresult", db_path) == [
            f"{bang}.labresult -> standardized_labs.lab_value -> {LAB}.lab_value"]
    g = build_graph(db_path)
    assert g.has_edge("standardized_labs", LAB) and g.has_edge("standardized_patients", LAB)


def test_ghi_lai_lineage_cap_nhat_mo_ta_bien_doi(db_path):
    record_lineage("standardized_patients", ENC, {"patient_id": "patient_hash"}, "giả danh hóa SHA-256",
                   db_path=db_path)
    record_lineage("standardized_patients", ENC, {"patient_id": "patient_hash"}, "giả danh hóa HMAC-SHA256",
                   db_path=db_path)
    canh = get_lineage_edges(db_path)
    assert len(canh) == 1 and canh[0]["transformation"] == "giả danh hóa HMAC-SHA256"


def test_du_duong_di_muc_cot_cho_ca_3_vien(db_path):
    """Các cột mà inject_errors làm hỏng phải nối được tới AI-ready ở cả 3 viện."""
    record_sample_lineage(db_path)
    for vien in "ABC":
        for bang, cot, cot_ai, bang_ai in [
            (f"raw_patient_hospital_{vien}", "admissionweight", "weight_kg", [ENC]),
            (f"raw_patient_hospital_{vien}", "gender", "gender", [ENC]),
            (f"raw_patient_hospital_{vien}", "age", "age", [ENC]),
            # mã bệnh nhân -> patient_hash của cả ba bảng (vitals / labs: cột khóa ghép + lọc mồ côi)
            (f"raw_patient_hospital_{vien}", "patientunitstayid", "patient_hash", BA_BANG_AI),
            (f"raw_vital_hospital_{vien}", "heartrate", "heartrate", [VIT]),
            (f"raw_lab_hospital_{vien}", "labresult", "lab_value", [LAB]),
        ]:
            assert get_affected_ai_tables(bang, cot, db_path) == bang_ai, (bang, cot)
            assert any(p.endswith(f"{bang_ai[-1]}.{cot_ai}") for p in get_impact_paths(bang, cot, db_path)), (bang, cot)


def test_tra_theo_cot(db_path):
    record_sample_lineage(db_path)
    assert get_affected_ai_tables("raw_patient_hospital_B", "admissionweight", db_path) == [ENC]
    assert get_affected_ai_tables("raw_vital_hospital_A", "heartrate", db_path) == [VIT]
    assert get_affected_ai_tables("raw_vital_hospital_A", "temperature", db_path) == [VIT]
    assert get_affected_ai_tables("raw_apache_hospital_A", "eyes", db_path) == [ENC]
    assert get_affected_ai_tables("raw_patient_hospital_A", "admissionheight", db_path) == [ENC]
    duong = get_impact_paths("raw_patient_hospital_B", "admissionweight", db_path)
    assert duong == ["raw_patient_hospital_B.admissionweight -> standardized_patients.weight_kg"
                     f" -> {ENC}.bmi",
                     "raw_patient_hospital_B.admissionweight -> standardized_patients.weight_kg"
                     f" -> {ENC}.weight_kg"]


def test_cot_chua_co_lineage_thi_tra_theo_bang(db_path):
    record_sample_lineage(db_path)
    # ethnicity không có trong lineage -> tra theo bảng (thận trọng)
    assert get_affected_ai_tables("raw_patient_hospital_A", "ethnicity", db_path) == BA_BANG_AI


def test_cot_khong_chay_toi_ai_thi_khong_anh_huong(db_path):
    record_lineage("raw_x", "standardized_x", {"a": "a"}, db_path=db_path)
    record_lineage("standardized_x", "ai_ready_y", {"b": "b"}, db_path=db_path)
    # Cột a chỉ đi tới standardized_x.a, không tới ai_ready_y
    assert get_affected_ai_tables("raw_x", "a", db_path) == []
    # Tra theo bảng thì có ảnh hưởng
    assert get_affected_ai_tables("raw_x", db_path=db_path) == ["ai_ready_y"]


def test_nhan_dien_tang_qua_bang_datasets(db_path):
    """Bảng không có tiền tố ai_ready_ nhưng đăng ký tier ai_ready vẫn được nhận ra."""
    register_dataset("mo_hinh_sepsis", "Toàn hệ thống", "ai_ready", "AI Lab", db_path=db_path)
    record_lineage("standardized_patients", "mo_hinh_sepsis", {"age": "age"}, db_path=db_path)
    record_lineage("raw_patient_hospital_A", "standardized_patients", {"age": "age"}, db_path=db_path)
    assert get_affected_ai_tables("raw_patient_hospital_A", "age", db_path) == ["mo_hinh_sepsis"]


def test_bang_ai_ready_tu_anh_huong_chinh_no(db_path):
    assert get_affected_ai_tables(ENC, db_path=db_path) == [ENC]


def test_bang_khong_co_lineage(db_path):
    assert get_downstream_tables("bang_la", db_path=db_path) == []
    assert get_affected_ai_tables("bang_la", db_path=db_path) == []

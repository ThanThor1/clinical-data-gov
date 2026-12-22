"""
Kiểm thử hợp đồng dữ liệu được theo dõi phiên bản như code (phiên bản cấu hình), ngưỡng đọc từ hợp đồng,
bộ phát hiện lệch đầu ra coi (code, cấu hình) là một cặp, và đối chiếu catalog với kho. Không cần Spark.
"""

import shutil

import pytest

from catalog_access import register_dataset
from governance import contracts as hd
from governance import pipeline_drift as pd_
from governance import provenance as pv
from governance.catalog_reconcile import find_unregistered, reconcile_catalog
from governance.violation_engine import get_violations

ENC = "ai_ready_encounters"
TEP_ENC = "ai_ready_encounters.yaml"


@pytest.fixture
def hop_dong_tam(tmp_path, monkeypatch):
    """Bản sao contracts/ trong thư mục tạm, pipeline đọc bản này (CONTRACTS_DIR). Trả về hàm sửa một tệp."""
    thu_muc = tmp_path / "contracts"
    shutil.copytree(hd.CONTRACTS_DIR, thu_muc)
    monkeypatch.setenv("CONTRACTS_DIR", str(thu_muc))

    def sua(ten_tep, cu, moi):
        tep = thu_muc / ten_tep
        noi_dung = tep.read_text(encoding="utf-8")
        assert cu in noi_dung
        tep.write_text(noi_dung.replace(cu, moi, 1), encoding="utf-8")

    return sua


def test_phien_ban_cau_hinh_theo_noi_dung_khong_theo_truong_version(hop_dong_tam):
    goc, manifest_goc = hd.config_version(), hd.config_manifest()
    assert len(goc) == 12 and set(manifest_goc) >= {TEP_ENC, "standardized_vitals.yaml"}
    assert "ai_ready_mortality_24h.yaml" not in manifest_goc            # bảng 24h đã bỏ, hợp đồng đã xóa
    # Sửa ngưỡng nhưng KHÔNG tăng trường version gõ tay -> phiên bản cấu hình vẫn đổi
    hop_dong_tam(TEP_ENC, "bmi_weight_kg_min: 20", "bmi_weight_kg_min: 30")
    assert hd.find_contract(ENC)["version"] == "2.0"
    assert hd.config_version() != goc
    assert hd.changed_files(manifest_goc, hd.config_manifest()) == [TEP_ENC]
    assert hd.contract_rule(ENC, "feature_rules.bmi_weight_kg_min") == 30


def test_luat_thieu_dung_mac_dinh_va_canh_bao(hop_dong_tam, capsys):
    hop_dong_tam("standardized_vitals.yaml", "  temperature_fahrenheit_above: 45", "")
    assert hd.contract_rule("standardized_vitals", "transform_rules.temperature_fahrenheit_above", 45) == 45
    assert "thiếu 'transform_rules.temperature_fahrenheit_above'" in capsys.readouterr().out
    # Khoảng BMI chỉ khai báo một lần, ở cột bmi: tra cả bằng đường dẫn đầy đủ lẫn rút gọn
    assert hd.contract_rule(ENC, "columns.bmi.min") == hd.contract_rule(ENC, "bmi.min") == 10


def test_luat_khong_phai_so_bi_tu_choi(hop_dong_tam):
    hop_dong_tam(TEP_ENC, "bmi_weight_kg_min: 20", "bmi_weight_kg_min: hai muoi")
    with pytest.raises(ValueError, match="feature_rules.bmi_weight_kg_min phải là số"):
        hd.find_contract(ENC)


def test_mo_ta_lineage_sinh_so_tu_hop_dong(hop_dong_tam, db_path):
    from governance.lineage import get_lineage_edges, record_lineage

    mau = "cân nặng >= {hd:ai_ready_encounters:feature_rules.bmi_weight_kg_min}; BMI [{hd:ai_ready_encounters:bmi.min}, " \
          "{hd:ai_ready_encounters:columns.bmi.max}]; {hd:ai_ready_encounters:khong_co}"
    assert hd.fill_contract_values(mau) == "cân nặng >= 20; BMI [10, 80]; ?"
    hop_dong_tam(TEP_ENC, "bmi_weight_kg_min: 20", "bmi_weight_kg_min: 21")
    record_lineage("standardized_patients", ENC, {"weight_kg": "bmi"}, mau, db_path)
    assert get_lineage_edges(db_path, ENC)[0]["transformation"].startswith("cân nặng >= 21;")
    # Tệp mô tả lineage không còn số ngưỡng gõ tay
    import governance.openlineage_ingest as ol
    van_ban = open(ol.TEP_MO_TA, encoding="utf-8").read()
    assert "1440" not in van_ban and "[20, 300]" not in van_ban and "> 45" not in van_ban


# ----- phiên bản cấu hình trong provenance + lý do chạy lại -----

def test_lan_chay_luu_phien_ban_cau_hinh_va_ly_do_chay_lai(hop_dong_tam, db_path, tmp_path):
    from pipeline.run_pipeline import ly_do_can_chay

    raw = tmp_path / "raw"
    raw.mkdir()
    with pv.pipeline_run("pipeline_service", "lần đầu", db_path):
        pass
    cu = pv.get_config_version()
    assert pv.get_runs(limit=1, db_path=db_path)[0]["config_version"] == cu
    assert ly_do_can_chay(db_path, str(raw)) == []

    hop_dong_tam(TEP_ENC, "bmi_weight_kg_max: 300", "bmi_weight_kg_max: 250")
    ly_do = ly_do_can_chay(db_path, str(raw))
    assert ly_do == [f"hợp đồng dữ liệu đổi: {TEP_ENC} ({cu} -> {pv.get_config_version()})"]


def test_lo_va_phien_ban_bang_luu_phien_ban_cau_hinh(tmp_path, db_path):
    tep = tmp_path / "a.csv"
    tep.write_text("a\n1\n", encoding="utf-8")
    ma_lo = pv.record_batch("raw_patient_hospital_A", "Bệnh viện A", "hospital_A/d1", str(tep), 1, "ACCEPTED",
                            db_path=db_path)
    pv.record_dataset_version("standardized_patients", "standardized", str(tep), 1, [("batch", ma_lo)],
                              db_path=db_path)
    from catalog_access.init_db import get_db_connection
    conn = get_db_connection(db_path)
    for bang in ("batch_ingestions", "dataset_versions"):
        assert conn.execute(f"SELECT config_version FROM {bang}").fetchone()[0] == hd.config_version()
    conn.close()


# ----- bộ phát hiện lệch: cặp (code, cấu hình) -----

def _ho_so(tuoi):
    return {"so_dong": 100, "cot": {"age": {"type": "int", "null_pct": 0.0, "mean": tuoi}}}


@pytest.fixture
def phien_ban_truoc(tmp_path, db_path, hop_dong_tam):
    tep = tmp_path / "lo.csv"
    tep.write_text("a\n1\n", encoding="utf-8")
    dau_vao = [("batch", pv.record_batch("raw_patient_hospital_A", "Bệnh viện A", "hospital_A/d1", str(tep), 1,
                                         "ACCEPTED", db_path=db_path))]
    pv.record_config_version(db_path)
    pv.record_dataset_version(ENC, "ai_ready", str(tep), 100, dau_vao, db_path=db_path, ho_so=_ho_so(40.0))
    return dau_vao


def test_doi_hop_dong_cung_dau_vao_thi_canh_bao_kem_ten_hop_dong(db_path, phien_ban_truoc, hop_dong_tam):
    hop_dong_tam(TEP_ENC, "bmi_weight_kg_min: 20", "bmi_weight_kg_min: 65")
    dat, lech = pd_.check_pipeline_drift(ENC, _ho_so(75.0), phien_ban_truoc, db_path)
    assert dat and lech                                       # không chặn: đổi hợp đồng là cố ý
    v = get_violations(db_path)[0]
    assert (v["error_type"], v["severity"]) == ("PIPELINE_OUTPUT_DRIFT", "WARNING")
    assert "hợp đồng dữ liệu đổi" in v["details"] and ENC in v["details"]
    assert v["action"] == "cảnh báo"


def test_duyet_phien_ban_cau_hinh_thi_khong_canh_bao(db_path, phien_ban_truoc, hop_dong_tam):
    hop_dong_tam(TEP_ENC, "bmi_weight_kg_min: 20", "bmi_weight_kg_min: 65")
    pd_.approve_config_version("engineer_alice", hd.config_version(), "nâng ngưỡng cân nặng tính BMI", db_path)
    assert pd_.check_pipeline_drift(ENC, _ho_so(75.0), phien_ban_truoc, db_path) == (True, [])
    assert get_violations(db_path) == []
    with pytest.raises(PermissionError):
        pd_.approve_config_version("researcher_bob", hd.config_version(), "", db_path)


def test_cung_code_cung_cau_hinh_thi_khong_so(db_path, phien_ban_truoc):
    assert pd_.check_pipeline_drift(ENC, _ho_so(75.0), phien_ban_truoc, db_path) == (True, [])


def test_doi_code_va_hop_dong_cung_dau_vao_van_chan(db_path, phien_ban_truoc, hop_dong_tam, monkeypatch):
    hop_dong_tam(TEP_ENC, "bmi_weight_kg_min: 20", "bmi_weight_kg_min: 65")
    monkeypatch.setenv("PIPELINE_LOI_GIA_LAP", "can_nang_pound")
    dat, _ = pd_.check_pipeline_drift(ENC, _ho_so(75.0), phien_ban_truoc, db_path)
    v = get_violations(db_path)[0]
    assert not dat and v["severity"] == "BREAKING" and "hợp đồng dữ liệu đổi" in v["details"]


# ----- đối chiếu catalog với kho -----

def test_bang_trong_kho_chua_dang_ky_thi_canh_bao(tmp_path, db_path):
    raw, std, ai = tmp_path / "raw", tmp_path / "std", tmp_path / "ai"
    for vien in ("A", "Z"):
        (raw / f"hospital_{vien}" / "d1").mkdir(parents=True)
        (raw / f"hospital_{vien}" / "d1" / "patient.csv").write_text("patientunitstayid\n1\n", encoding="utf-8")
    (raw / "hospital_A" / "d1" / "ghi_chu.txt").write_text("không phải bảng", encoding="utf-8")
    (std / "standardized_patients" / "_delta_log").mkdir(parents=True)
    (ai / "bang_ghi_tay" / "_delta_log").mkdir(parents=True)
    (ai / "bang_ghi_tay" / "_delta_log" / "0.json").write_text("{}", encoding="utf-8")
    (ai / "thu_muc_rong").mkdir()
    register_dataset("raw_patient_hospital_A", "Bệnh viện A", "raw", "IT", db_path=db_path,
                     file_path=str(raw / "hospital_A" / "*" / "patient.csv"))
    register_dataset("standardized_patients", "Toàn hệ thống", "standardized", "DE", db_path=db_path,
                     file_path=str(std / "standardized_patients"))

    thieu = find_unregistered(db_path, str(raw), str(std), str(ai))
    # hospital_A: viện đã đăng ký nhưng có ghi_chu.txt không theo mẫu tệp raw
    assert sorted((m["tier"], m["table"]) for m in thieu) == [("ai_ready", "bang_ghi_tay"), ("raw", "hospital_A"),
                                                               ("raw", "raw_patient_hospital_Z")]
    reconcile_catalog(db_path, str(raw), str(std), str(ai))
    v = {x["affected_table"]: x for x in get_violations(db_path) if x["error_type"] == "UNREGISTERED_DATASET"}
    assert set(v) == {"bang_ghi_tay", "hospital_A", "raw_patient_hospital_Z"}
    assert all(x["severity"] == "WARNING" for x in v.values())


@pytest.fixture
def kho_sach(tmp_path, db_path):
    """Kho mà mọi mục đều đã đăng ký, kèm tệp hệ thống và thư mục rỗng. Trả về (thư mục gốc, hàm quét)."""
    def ghi(duong):
        (tmp_path / duong).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / duong).write_text("x", encoding="utf-8")

    for tep in ("raw/hospital_A/d1/patient.csv", "raw/hospital_A/d2/patient.csv", "std/standardized_labs/_delta_log/0.json",
                "std/standardized_labs/source_hospital=A/p.parquet", "ai/ai_ready_labs/_delta_log/0.json",
                "raw/.gitkeep", "std/.gitkeep", "ai/.DS_Store", "ai/chi_co_tep_he_thong/.DS_Store"):
        ghi(tep)
    for rong in ("raw/hospital_rong/d1", "std/rong", "ai/_rong"):
        (tmp_path / rong).mkdir(parents=True)
    for ten, tang, duong in (("raw_patient_hospital_A", "raw", "raw/hospital_A/*/patient.csv"),
                             ("standardized_labs", "standardized", "std/standardized_labs"),
                             ("ai_ready_labs", "ai_ready", "ai/ai_ready_labs")):
        register_dataset(ten, "x", tang, "IT", db_path=db_path, file_path=str(tmp_path / duong))
    return ghi, lambda: {(m["tier"], m["table"]): (m["path"], m["so_file"]) for m in find_unregistered(
        db_path, *(str(tmp_path / t) for t in ("raw", "std", "ai")))}


def test_kho_sach_thi_khong_bao(kho_sach):
    assert kho_sach[1]() == {}


@pytest.mark.parametrize("cac_tep, tang, ten, thu_muc", [
    (["ai/xuat/part-0.parquet"], "ai_ready", "xuat", "ai/xuat"),                             # Parquet, không phải Delta
    (["ai/_an/_delta_log/0.json", "ai/_an/p.parquet"], "ai_ready", "_an", "ai/_an"),         # Delta, tên bắt đầu bằng "_"
    (["raw/hospital_Z/d1/xuat.csv", "raw/hospital_Z/d2/xuat.csv"], "raw", "hospital_Z", "raw/hospital_Z"),   # sai tên mẫu
    (["std/.an/x.csv"], "standardized", ".an", "std/.an"),
    (["std/le.csv"], "standardized", "le.csv", "std/le.csv"),                                # tệp nằm thẳng ở tầng
    (["raw/hospital_A/d1/la.csv"], "raw", "hospital_A", "raw/hospital_A"),                   # viện đã đăng ký
    (["raw/hospital_A/patient.csv", "raw/hospital_A/d1/sau/patient.csv"], "raw", "hospital_A", "raw/hospital_A"),  # sai cấp
    (["raw/khac/d1/patient.csv"], "raw", "khac", "raw/khac"),                                # không theo mẫu hospital_*
    (["raw/a.csv", "raw/b.csv"], "raw", "raw", "raw"),
])
def test_moi_muc_khong_khop_catalog_deu_bi_bao(kho_sach, tmp_path, cac_tep, tang, ten, thu_muc):
    ghi, quet = kho_sach
    for t in cac_tep:
        ghi(t)
    assert quet() == {(tang, ten): (str(tmp_path / thu_muc), len(cac_tep))}

import itertools
import os

import pytest
import yaml

from experiments.e34 import oracle

HOP_DONG = oracle.doc_hop_dong()
CAC_BANG = [f"raw_{x}_hospital_{v}" for v in ("146", "46", "c2012") for x in ("patient", "vital", "lab", "apache")] + [
    "standardized_patients", "standardized_vitals", "standardized_labs", "ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs"]
GIA = {
    "roles": {
        "toan_quyen": {"allowed_tiers": ["raw", "standardized", "ai_ready"], "can_read": True, "can_write": True,
                       "can_view_sensitive": True},
        "doc_raw_an": {"allowed_tiers": ["raw"], "can_read": True, "can_write": False, "can_view_sensitive": False},
        "chi_ghi": {"allowed_tiers": ["standardized"], "can_read": False, "can_write": True, "can_view_sensitive": False},
        "vien_doc_ghi": {"allowed_tiers": ["raw"], "can_read": True, "can_write": True, "can_view_sensitive": False,
                         "own_hospital_only": True},
        "khong_gi": {"allowed_tiers": [], "can_read": True, "can_write": True, "can_view_sensitive": True}},
    "users": {"an": "toan_quyen", "binh": "doc_raw_an", "chi": "chi_ghi", "benh_vien_46": "khong_gi"},
    "user_patterns": {"benh_vien_*": "vien_doc_ghi", "tam_*": "doc_raw_an"}, "default_role": "chi_ghi"}


def test_khong_import_code_dang_duoc_cham():
    with open(oracle.__file__, encoding="utf-8") as f:
        dong = [d for d in f if d.startswith(("import ", "from "))]
    assert not any(t in d for d in dong for t in ("catalog_access", "governance", "pipeline"))


@pytest.mark.parametrize("tk, bang, hd, cho_phep, an", [
    ("engineer_alice", "raw_patient_hospital_146", "read", True, []),
    ("analyst_dave", "standardized_patients", "read", True, ["patient_id", "person_id"]),
    ("analyst_dave", "ai_ready_encounters", "read", True, []),
    ("analyst_dave", "raw_lab_hospital_146", "read", False, []),
    ("analyst_dave", "standardized_patients", "write", False, []),
    ("researcher_bob", "standardized_labs", "read", False, []),
    ("guest_charlie", "ai_ready_labs", "read", False, []),
    ("nguoi_la", "ai_ready_labs", "read", False, []),
    ("data_engineer", "raw_lab_hospital_146", "read", False, []),
    ("benh_vien_146", "raw_lab_hospital_146", "write", True, []),
    ("benh_vien_146", "raw_lab_hospital_146", "read", False, []),
    ("benh_vien_146", "raw_lab_hospital_46", "write", False, []),
    ("benh_vien_46", "raw_lab_hospital_146", "write", False, []),
    ("benh_vien_146", "standardized_labs", "write", False, [])])
def test_chinh_sach_that(tk, bang, hd, cho_phep, an):
    q = oracle.quyet_dinh(oracle.doc_chinh_sach(), HOP_DONG, tk, bang, hd)
    assert (q["cho_phep"], q["an"]) == (cho_phep, an)


def test_chinh_sach_gia():
    def q(*a):
        return oracle.quyet_dinh(GIA, HOP_DONG, *a)

    assert q("binh", "raw_patient_hospital_1", "read")["an"] == ["patientunitstayid", "uniquepid"]
    assert not q("binh", "raw_patient_hospital_1", "write")["cho_phep"]
    assert q("ai_do_la", "standardized_labs", "write")["cho_phep"] and not q("ai_do_la", "standardized_labs", "read")["cho_phep"]
    assert q("benh_vien_46", "raw_lab_hospital_46", "write")["vai_tro"] == "khong_gi"       # users khớp trước user_patterns
    assert q("benh_vien_1", "raw_lab_hospital_1", "read")["an"] == ["patientunitstayid"]
    assert not q("benh_vien_1", "raw_lab_hospital_11", "read")["cho_phep"]
    assert q("tam_1", "raw_lab_hospital_1", "read")["vai_tro"] == "doc_raw_an"


@pytest.mark.parametrize("gia", [False, True])
def test_khop_voi_evaluate_access(gia, tmp_path, db_path):
    """Oracle và hệ thống viết độc lập phải ra cùng quyết định trên toàn ma trận (chính sách thật và chính sách giả)."""
    from catalog_access.access import evaluate_access, get_hidden_columns

    tep = oracle.TEP_CHINH_SACH
    if gia:
        tep = str(tmp_path / "policies.yaml")
        with open(tep, "w", encoding="utf-8") as f:
            yaml.safe_dump(GIA, f)
    cs = oracle.doc_chinh_sach(tep)
    ds = [*cs["users"], "benh_vien_146", "benh_vien_46", "benh_vien_c2012", "nguoi_la", "data_engineer"]
    for tk, bang, hd in itertools.product(ds, CAC_BANG, ("read", "write")):
        q = oracle.quyet_dinh(cs, HOP_DONG, tk, bang, hd)
        t = evaluate_access(tk, bang, hd, tep, db_path)
        assert (t["allowed"], t["role"], t["tier"]) == (q["cho_phep"], q["vai_tro"], q["tang"]), (tk, bang, hd)
        if q["cho_phep"] and hd == "read":
            nhay_cam = next(h["nhay_cam"] for h in HOP_DONG if any(m.match(bang) for m in h["mau"]))
            assert get_hidden_columns(tk, nhay_cam, tep) == q["an"]


def test_dong_kiem_toan():
    cs = oracle.doc_chinh_sach()
    q = oracle.quyet_dinh(cs, HOP_DONG, "analyst_dave", "standardized_patients", "read")
    cot = ["age", "person_id", "patient_id"]
    assert oracle.dong_kiem_toan("analyst_dave", "standardized_patients", "read", q, True, cot) == [
        ("analyst_dave", "read:standardized", "standardized_patients", "ALLOWED"),
        ("analyst_dave", "mask:patient_id,person_id", "standardized_patients", "SUCCESS")]
    assert len(oracle.dong_kiem_toan("analyst_dave", "standardized_patients", "read", q, False, cot)) == 1
    assert oracle.chuan_dong(("a", "mask:b,a", "t", "SUCCESS")) == ("a", "mask:a,b", "t", "SUCCESS")
    assert os.path.exists(oracle.TEP_CHINH_SACH)

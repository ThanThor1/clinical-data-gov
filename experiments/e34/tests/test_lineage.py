import os
import re

import pytest
import yaml

from experiments.e34 import so_canh
from experiments.e34.phan_tich_e3 import cot_ai_ready

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
CHUAN = so_canh.doc_csv(so_canh.TEP_CHUAN)
BANG_STD = ("standardized_patients", "standardized_vitals", "standardized_labs")


def _cot(bang):
    ten = re.sub(r"_hospital_\*$", "", bang)
    with open(os.path.join(ROOT, "contracts", f"{ten}.yaml"), encoding="utf-8") as f:
        return set(yaml.safe_load(f)["columns"])


def test_khong_trung_canh_va_loai_hop_le():
    assert len(so_canh.doc_chuan()) == len(CHUAN) > 0
    assert {d["loai"] for d in CHUAN} == {"truc_tiep", "gian_tiep"}
    assert all(d["giai_thich"] for d in CHUAN)


def test_bang_cot_co_trong_hop_dong():
    with open(os.path.join(ROOT, "sources", "challenge2012.yaml"), encoding="utf-8") as f:
        n = yaml.safe_load(f)
    goc = ({x["from"] for nhom in ("patient", "vital", "apache") for x in n[nhom].values()} | set(n["lab"])
           | {n["time_column"], n["id_parameter"]})
    for d in CHUAN:
        assert d["cot_dich"] in _cot(d["bang_dich"]), d
        cot = goc if d["bang_nguon"] == "challenge2012" else _cot(d["bang_nguon"]) | {"_file"}
        assert d["cot_nguon"] in cot, d


def test_moi_cot_dau_ra_co_canh_vao():
    vao = {(d["bang_dich"], d["cot_dich"]) for d in CHUAN}
    assert set(cot_ai_ready()) <= vao
    for bang in BANG_STD:
        assert {(bang, c) for c in _cot(bang)} <= vao


def test_can_cu_tro_toi_dong_that_co_nhac_ten_cot():
    for d in CHUAN:
        doan = ""
        for cho in d["can_cu"].split("; "):
            khop = re.fullmatch(r"([\w/.]+):(\d+)(?:-(\d+))?", cho)
            assert khop, d
            with open(os.path.join(ROOT, khop.group(1)), encoding="utf-8") as f:
                dong = f.read().splitlines()
            a, b = int(khop.group(2)), int(khop.group(3) or khop.group(2))
            assert 1 <= a <= b <= len(dong), d
            assert all(x.strip() for x in dong[a - 1:b]), d
            doan += "\n".join(dong[a - 1:b]) + "\n"
        # ít nhất một dòng căn cứ nhắc tới cột nguồn hoặc cột đích (bộ chuyển nguồn dùng khóa nội bộ _id, _phut)
        assert any(t in doan for t in (d["cot_nguon"], d["cot_dich"], "_id", "_phut", "_file", "lab", 'apache"')), d


def test_moi_cot_ai_ready_truy_ve_raw_theo_chuan():
    chuan = so_canh.doc_chuan()
    kq = so_canh.truy_ve_raw(chuan, chuan, cot_ai_ready())
    assert len(kq) == 23 and all(d["truy_duoc"] and d["dung_goc"] for d in kq)


def _he(bn, cn, bd, cd, kind="direct", origin="openlineage"):
    return {"source_table": bn, "source_column": cn, "target_table": bd, "target_column": cd, "kind": kind, "origin": origin}


def test_gop_vien_va_nguon_goc():
    kq = so_canh.gop_canh_he_thong([
        _he("raw_patient_hospital_146", "age", "standardized_patients", "age"),
        _he("raw_patient_hospital_c2012", "age", "standardized_patients", "age", "indirect"),
        _he("nguon_challenge2012_outcomes", "In-hospital_death", "raw_patient_hospital_c2012", "unitdischargestatus",
            origin="source_registry")])
    canh = so_canh.canh_cua(kq)
    assert canh == {("raw_patient_hospital_*", "age", "standardized_patients", "age"): "truc_tiep",
                    ("challenge2012", "In-hospital_death", "raw_patient_hospital_*", "unitdischargestatus"): "truc_tiep"}
    assert {d["so_canh_goc"] for d in kq} == {1, 2}


def test_so_sanh_va_lech():
    a, b, c, d = (("s", x, "t", x) for x in "abcd")
    chuan = {a: "truc_tiep", b: "gian_tiep", c: "truc_tiep"}
    thu = {a: "truc_tiep", b: "truc_tiep", d: "gian_tiep"}
    k = so_canh.so_sanh(chuan, thu)
    assert (k["tat_ca"]["dung"], k["tat_ca"]["thua"], k["tat_ca"]["thieu"]) == (2, 1, 1)
    assert k["chi_truc_tiep"]["precision"] == 0.5 and k["chi_truc_tiep"]["recall"] == 0.5
    assert k["ca_loai"]["dung"] == 1 and k["ca_loai"]["recall"] == pytest.approx(1 / 3)
    assert sorted(x["lech"] for x in so_canh.canh_lech(chuan, thu)) == ["sai_loai", "thieu", "thua"]
    assert so_canh.so_sanh({}, {})["tat_ca"]["precision"] is None


def test_truy_ve_raw_va_duong_toi_ai():
    chuan = {("raw_x_hospital_*", "p", "std", "p"): "truc_tiep", ("raw_x_hospital_*", "q", "std", "p"): "gian_tiep",
             ("std", "p", "ai", "p"): "truc_tiep", ("raw_x_hospital_*", "z", "std", "khong_dung"): "truc_tiep"}
    thu = {k: v for k, v in chuan.items() if k[1] != "q"}
    kq = so_canh.truy_ve_raw(chuan, thu, [("ai", "p"), ("ai", "khong_co")])
    assert (kq[0]["truy_duoc"], kq[0]["du_goc"], kq[0]["goc_thieu"]) == (True, False, "raw_x_hospital_*.q")
    assert not kq[1]["truy_duoc"]
    assert len(so_canh.tren_duong_toi_ai(chuan, [("ai", "p")])) == 3

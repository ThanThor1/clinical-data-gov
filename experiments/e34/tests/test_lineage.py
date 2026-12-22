import os
import re
from collections import Counter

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


def test_pham_vi_dung_quy_uoc_va_so_canh_da_chot():
    pv = so_canh.doc_pham_vi()
    for k, loai in so_canh.doc_chuan().items():
        he = so_canh.pham_vi_he_thong(k, loai)
        assert pv[k] == (so_canh.LIET_KE if he == "L4" and loai == "gian_tiep" else he), k
    assert Counter(pv.values()) == {"L1": 47, "L2": 26, "L3": 6, "L4": 36, "L4_liet_ke": 48}


def test_l5_cua_chinh_do_thi_chuan():
    kq = so_canh.l5(so_canh.doc_chuan(), cot_ai_ready())
    assert len(kq) == 23
    assert {(d["bang"], d["cot"]) for d in kq if not d["cot_nguon"]} == {("ai_ready_encounters", "gender"), ("ai_ready_encounters", "source_system")}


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


def test_cham_tach_tung_phep_do():
    a, b, c, d = (("s", x, "t", x) for x in "abcd")
    tep, goc, ma = ("raw_x", "_file", "t", "source_batch"), (so_canh.NGUON_GOC, "HR", "raw_x", "h"), (so_canh.NGUON_GOC, "Gender", "raw_x", "g")
    pv = {a: "L1", b: "L2", c: "L1", tep: "L3", goc: "L4", ma: "L4_liet_ke"}
    thu = {a: "truc_tiep", b: "truc_tiep", d: "gian_tiep", tep: "truc_tiep", goc: "truc_tiep", ma: "truc_tiep"}
    k = so_canh.cham(pv, thu)
    assert (k["L1"]["dung"], k["L1"]["thua"], k["L1"]["thieu"]) == (1, [b], [c]) and k["L1"]["precision"] == k["L1"]["recall"] == 0.5
    assert (k["L2"]["dung"], k["L2"]["thua"], k["L2"]["thieu"]) == (0, [d], [b])
    assert k["L3"]["dung"] == 1 and (k["L4"]["precision"], k["L4"]["recall"], k["L4"]["bo_qua"]) == (1, 1, [ma])
    assert [x["ghi_chu"] != "" for x in so_canh.canh_lech(pv, thu)] == [False, True, True, False]
    assert so_canh.cham({}, {})["L1"]["precision"] is None


def test_l5_chi_di_qua_canh_truc_tiep():
    canh = {("raw_x_hospital_*", "p", "std", "p"): "truc_tiep", ("std", "p", "ai", "p"): "truc_tiep",
            ("raw_x_hospital_*", "q", "std", "q"): "gian_tiep", ("std", "q", "ai", "q"): "truc_tiep",
            ("raw_x_hospital_*", "_file", "std", "f"): "truc_tiep", ("std", "f", "ai", "f"): "truc_tiep"}
    assert [d["cot_nguon"] for d in so_canh.l5(canh, [("ai", "p"), ("ai", "q"), ("ai", "f")])] == [["raw_x_hospital_*.p"], [], []]

"""E2: suite GX sinh từ hợp đồng thật, ablation, phân tích (không cần Spark)."""

import contextlib
import os

import pandas as pd
import pytest

from experiments.chung.khung import XONG, ghi_csv, ghi_json
from experiments.e2 import chay, phan_tich

pytest.importorskip("great_expectations")
from experiments.e2 import gx_suite  # noqa: E402


@pytest.fixture(scope="module")
def gx():
    return gx_suite.KiemDinh()


@pytest.fixture(scope="module")
def hd():
    from governance.contracts import find_contract

    return {loai: find_contract(f"raw_{loai}_hospital_x") for loai in ("patient", "vital", "lab")} | {
        b: find_contract(b) for b in ("standardized_patients", "ai_ready_encounters")}


def _bn(n=20):
    return gx_suite.doc_lai_csv(pd.DataFrame({
        "patientunitstayid": range(1, n + 1), "age": ["> 89"] + ["60"] * (n - 1), "gender": ["Male", "Female"] * (n // 2),
        "admissionweight": [None] + [70.5 + i for i in range(n - 1)], "unitdischargestatus": ["Alive"] * n,
        "unitdischargeoffset": [100.0 + i for i in range(n - 1)] + [None], "cot_la": ["x"] * n}))


def test_lo_sach_dat_ke_ca_lo_rong_va_cot_khong_bat_buoc_bi_thieu(gx, hd):
    r = gx.kiem("patient", hd["patient"], _bn(), {"admissionweight": (60, 100)})
    assert (r["ket_qua"], r["truot"]) == ("DAT", "") and r["so_ky_vong"] > 10 and r["giay"] > 0
    rong = gx_suite.doc_lai_csv(pd.DataFrame(columns=["patientunitstayid", "observationoffset", "heartrate"]))
    assert gx.kiem("vital", hd["vital"], rong, {"heartrate": (60, 100)})["ket_qua"] == "DAT"


@pytest.mark.parametrize("sua, trong_truot", [
    (lambda d: d.rename(columns={"admissionweight": "weight"}), "expect_table_columns_to_match_set"),
    (lambda d: d.drop(columns=["gender"]), "expect_table_columns_to_match_set"),
    (lambda d: d.assign(admissionweight=d["admissionweight"].map(lambda x: f"{x} kg" if pd.notna(x) else "")),
     "expect_column_values_to_be_in_type_list(admissionweight)"),
    (lambda d: d.assign(admissionweight=d["admissionweight"].where(d.index != 5, 900)), "expect_column_values_to_be_between(admissionweight)"),
    (lambda d: d.assign(admissionweight=d["admissionweight"].where(d.index >= 9)), "expect_column_values_to_not_be_null(admissionweight)"),
    (lambda d: d.assign(gender="Nam"), "expect_column_values_to_be_in_set(gender)"),
    (lambda d: d.assign(patientunitstayid=d["patientunitstayid"] + 0.5), "expect_column_values_to_match_regex(patientunitstayid)")])
def test_bat_loi_hop_dong(gx, hd, sua, trong_truot):
    r = gx.kiem("patient", hd["patient"], gx_suite.doc_lai_csv(sua(_bn())))
    assert r["ket_qua"] == r["ket_qua_hop_dong"] == "CHAN" and trong_truot in r["truot"]


def test_luat_1_phan_tram_va_khong_co_toi_thieu_5_dong(gx, hd):
    def nhip(n, so):
        df = pd.DataFrame({"patientunitstayid": 1, "observationoffset": range(n), "heartrate": 80.0})
        df.loc[:so - 1, "heartrate"] = 500
        return gx.kiem("vital", hd["vital"], df)["ket_qua"]

    assert nhip(1000, 9) == "DAT" and nhip(1000, 11) == "CHAN"
    assert nhip(50, 1) == "CHAN"                       # gate2 chỉ cảnh báo (chưa đủ 5 dòng); GX không có luật đó


def test_phan_phoi_bat_sai_don_vi_ma_hop_dong_khong_thay(gx, hd):
    pound = _bn().assign(admissionweight=lambda d: d["admissionweight"] * 2.20462)
    r = gx.kiem("patient", hd["patient"], pound, {"admissionweight": (60, 110)})
    assert (r["ket_qua"], r["ket_qua_hop_dong"]) == ("CHAN", "DAT")


def test_khoang_phan_phoi_bo_cot_dinh_danh_va_cot_it_lo(hd):
    assert gx_suite.cot_so_can_so(hd["patient"]) == ["admissionweight", "admissionheight", "unitdischargeoffset"]
    assert "vitalperiodicid" not in gx_suite.cot_so_can_so(hd["vital"])
    k = gx_suite.khoang_phan_phoi([{"a": float(i), **({"b": 1.0} if i < 2 else {})} for i in range(101)])
    assert k == {"a": (1.0, 99.0, 101)}


def test_suite_tang_ai_ready_co_pattern_va_kieu_int_co_o_trong(gx, hd):
    n = 200
    df = pd.DataFrame({"patient_hash": ["a" * 64] * n, "person_hash": [None] * n, "source_system": "eicu_demo", "age": [60.0] * (n - 1) + [None],
                       "gender": "M", "weight_kg": 70.0, "height_cm": 170.0, "bmi": 24.2, "gcs": 15, "icu_los_min": 100,
                       "unitdischargestatus": "Alive", "hospitaldischargestatus": "Expired"})
    assert gx.kiem("enc", hd["ai_ready_encounters"], df)["ket_qua"] == "DAT"               # nhãn đảo vẫn đúng hợp đồng
    assert "match_regex(patient_hash)" in gx.kiem("enc", hd["ai_ready_encounters"], df.assign(patient_hash="123"))["truot"]


# ----- ablation -----

def _d(ket_qua, cac_cong="", nhom="gia_tri", ma="T1", lo="hospital_1/d3", n=10):
    return {"lan_chay": ma, "lo": lo, "ket_qua": ket_qua, "cac_cong": cac_cong, "nhom_loi": nhom, "loai_loi": "x", "so_dong_lo": n,
            "dung_lo": "True"}


def _v(loai, muc="BREAKING"):
    return {"error_type": loai, "severity": muc}


def test_ablation_cong_khac_cung_bat_thi_van_la_bat():
    f = phan_tich.ket_qua_bo_cong
    g3, g2 = _v("DISTRIBUTION_INCONSISTENCY"), _v("PLAUSIBILITY")
    assert f(_d("CHAN", "gate3"), [g3], "gate3") == "LOT"
    assert f(_d("CHAN", "gate2|gate3"), [g3, g2], "gate3") == "CHAN"
    assert f(_d("CHAN", "gate3"), [g3, _v("PLAUSIBILITY", "WARNING")], "gate3") == "CANH_BAO"
    assert f(_d("CHAN", "gate3"), [g3], "drift") == "CHAN" and f(_d("CHAN", "drift"), [_v("PIPELINE_OUTPUT_DRIFT")], "drift") == "LOT"
    assert f(_d("LOT"), [], "gate3") == "LOT"
    assert f(_d("CHAN", "gate2|gate3"), [], "gate3") == "CHAN" and f(_d("CHAN", "gate3"), [], "gate3") == "LOT"


def test_gx_code_chi_tinh_ky_vong_truot_moi_so_voi_bang_sach():
    b = lambda loai, truot: {"loai_loi": loai, "bang": "ai_ready_encounters", "truot": truot}                                   # noqa: E731
    pp = f"{gx_suite.PHAN_PHOI}(weight_kg)"
    kq = phan_tich.gx_code(pd.DataFrame([b("", "a(height_cm)"), b("can_nang_pound", f"a(height_cm)|{pp}"), b("dao_nhan_ra_vien", "a(height_cm)")]))
    assert (kq["can_nang_pound"]["ket_qua"], kq["can_nang_pound"]["ket_qua_hop_dong"]) == ("CHAN", "DAT")
    assert kq["dao_nhan_ra_vien"]["ket_qua"] == "DAT"


# ----- chay.py -----

def _e1_gia(tmp_path):
    from experiments.e1.tests.test_e1_chay_phan_tich import ket_qua_gia

    thu_muc = tmp_path / "E1"
    thu_muc.mkdir()
    ket_qua_gia(thu_muc)
    return thu_muc


def test_thieu_e1_thi_noi_ro(tmp_path):
    with pytest.raises(SystemExit, match="thiet_ke.csv.*--tn E1"):
        chay.doc_e1(str(tmp_path))


def test_doc_e1_chi_lay_luot_xong_va_chia_khoi(tmp_path):
    e = chay.doc_e1(str(_e1_gia(tmp_path)))
    assert list(e["tu_nhien"].values()) == ["CANH_BAO"] and len(e["luot"]) == 6 and e["con_thieu"] == ["T003", "T004", "T005"]
    khoi = chay.lo_sach_theo_khoi(e, moi_khoi=1)
    assert {k: len(v) for k, v in khoi.items()} == {"GX_sach_01": 2, "GX_sach_02": 1}


def test_doi_chieu_va_gx_tren_raw_cuc_bo(tmp_path, gx):
    from governance.provenance import file_checksum
    from types import SimpleNamespace

    from experiments.e1 import loi

    lo = "hospital_146/2026-01-05_20-00-00"
    (tmp_path / lo).mkdir(parents=True)
    _bn().to_csv(tmp_path / lo / "patient.csv", index=False)
    mt = SimpleNamespace(raw=str(tmp_path))
    d = {"loai_bang": "patient", "lo": lo, "checksum": file_checksum(str(tmp_path / lo / "patient.csv"))}
    kq = chay.doi_chieu_lo(mt, [d, {**d, "checksum": "khác"}, {**d, "loai_bang": "lab"}])
    assert (kq["so_khop"], kq["so_lech"], kq["so_thieu"]) == (1, 1, 1)
    assert chay.gx_lo_sach(mt, gx, {}, [("patient", lo)])["E2_gx_lo_sach.csv"][0]["ket_qua"] == "DAT"
    tn = chay.gx_lo_tu_nhien(mt, gx, {}, {("patient", lo): "CHAN"})["E2_gx_lo_tu_nhien.csv"]
    assert [(d["ket_qua"], d["muc_e1"]) for d in tn] == [("DAT", "CHAN")]
    t = loi.tiem({"patient.csv": _bn()}, "thieu_can_nang", "xa", 42)
    luot = {"lan_chay": "T001", "loai_loi": "thieu_can_nang", "nhom_loi": "gia_tri", "cuong_do": "xa", "seed": "42", "vien": "146",
            "nhom_vien": "lon", "lo": lo, "so_dong_lo": str(t["so_dong_lo"]), "so_o_sua": str(t["so_o_sua"])}
    r = chay.gx_luot_tiem(mt, gx, {}, {}, [luot])["E2_gx_luot.csv"][0]
    assert r["khop_e1"] and r["ket_qua"] == "CHAN" and r["so_o_sua"] == t["so_o_sua"]
    assert _bn().equals(pd.read_csv(tmp_path / lo / "patient.csv"))              # tiêm trên bộ nhớ, raw không đổi


def test_so_dong_sai_khong_tinh_o_trong_hai_ben():
    a = pd.DataFrame({"patient_hash": list("abcd"), "w": [1.0, None, 3.0, None]})
    b = pd.DataFrame({"patient_hash": list("dcba"), "w": [5.0, 3.0, None, 2.0]})
    assert chay.so_dong_sai(a, b, "w") == 2


def test_bo_so_lech_luon_duoc_bat_lai(monkeypatch):
    from governance import pipeline_drift
    from governance_client import vi_pham

    thay = []

    class Mt:
        def chay(self, ghi_chu):
            thay.append(pipeline_drift.BAT_KIEM_TRA)
            if "TẮT" in ghi_chu:
                raise RuntimeError("Spark chết")
            return {"run_id": "r"}

    monkeypatch.setattr(vi_pham, "get_violations", lambda **k: [])
    monkeypatch.setattr(chay, "_doc_delta", lambda mt, bang: pd.DataFrame())
    with contextlib.suppress(RuntimeError):
        chay.loi_code_khong_so_lech(Mt(), None, {}, "can_nang_pound")
    assert thay == [True, False] and pipeline_drift.BAT_KIEM_TRA is True and "PIPELINE_LOI_GIA_LAP" not in os.environ


# ----- phân tích -----

def test_phan_tich_bang_so_sanh(tmp_path):
    e1 = _e1_gia(tmp_path)
    e2 = tmp_path / "E2"
    e2.mkdir()
    p = lambda t: str(e2 / t)                                                                                          # noqa: E731
    kq0 = {"ket_qua": "DAT", "ket_qua_hop_dong": "DAT", "so_ky_vong": 9, "truot": "", "giay": 0.05}
    pp = f"{gx_suite.PHAN_PHOI}(labresult)"
    e = chay.doc_e1(str(e1))
    ghi_csv(p("E2_gx_luot.csv"), [{"don_vi": "GX", **{k: d[k] for k in ("lan_chay", "lo")}, "khop_e1": True, **kq0,
                                   **({"ket_qua": "CHAN", "truot": pp} if d["loai_loi"] == "glucose_mmol" else {})}
                                  for d in e["luot"] if d["nhom_loi"] != "code"])
    ghi_csv(p("E2_gx_lo_sach.csv"), [{"don_vi": "GX", "loai_bang": "lab", "lo": f"hospital_1/{x}", **kq0} for x in ("14-00-00", "20-00-00")])
    ghi_csv(p("E2_gx_lo_tu_nhien.csv"), [{"don_vi": "GX", "loai_bang": "lab", "lo": "x", **kq0, "ket_qua_hop_dong": "CHAN", "muc_e1": "CANH_BAO"}])
    ghi_csv(p("E2_gx_bang.csv"), [{"don_vi": "GX", "loai_loi": x, "bang": "ai_ready_encounters", **kq0} for x in ("", "dao_nhan_ra_vien")])
    ghi_csv(p("E2_loi_code.csv"), [{"don_vi": "GX", "loai_loi": "dao_nhan_ra_vien", "ket_qua": "CHAN", "cong_bat": "gate3", "ai_duoc_ghi": False,
                                    "so_dong_ai_sai": 0, "so_dong_ai_sach": 95, "khoi_phuc_dung": True}])
    ghi_json(p("tien_do.json"), {"tn": "E2", "ke_hoach": ["GX"], "don_vi": {"GX": {"trang_thai": XONG, "giay": 1}}})
    kq = phan_tich.phan_tich(str(e2), True)
    he = {h["he_thong"]: h for h in kq["so_sanh"]}
    tong = 1000 + 1000 + 4 + 1000 + 1000 + 95
    assert he[phan_tich.B0]["contam_theo_luot"] == tong and he[phan_tich.B0]["chan"] == 0
    assert he[phan_tich.GX_HD]["chan"] == 0 and he[phan_tich.GX_PP]["contam_theo_luot"] == tong - 1000
    assert he[phan_tich.DAY_DU]["contam_do_that"] == 1099 and he[phan_tich.DAY_DU]["fpr"]["so"] == 1
    assert he[phan_tich.BO_G3]["fpr"]["so"] == 0                                  # lô bị gate3 chặn oan thì hết bị chặn
    assert he[phan_tich.BO_SL]["chan"] == he[phan_tich.DAY_DU]["chan"] == 2
    bao_cao = (e2 / "BAO_CAO_E2.md").read_text()
    assert kq["gx_lo_tu_nhien"][0]["GX (chỉ hợp đồng) chặn"] == 1
    assert "cận dưới" in bao_cao and "gate3 VẪN chặn" in bao_cao and "suy ra theo định nghĩa" in bao_cao


def test_phan_tich_khi_e2_moi_chay_mot_phan(tmp_path):
    _e1_gia(tmp_path)
    (tmp_path / "E2").mkdir()
    ghi_json(str(tmp_path / "E2" / "tien_do.json"), {"tn": "E2", "ke_hoach": ["NEN"], "don_vi": {}})
    assert len(phan_tich.phan_tich(str(tmp_path / "E2"), False)["so_sanh"]) == 6

"""E1: hàm tiêm lỗi và thiết kế (không cần Spark)."""

import random

import pandas as pd
import pytest

from experiments.e1 import loi, thiet_ke
from governance.gates import check_gate_detailed

VIEN = [str(100 + i) for i in range(30)]
NHOM = thiet_ke.phan_nhom({v: 10 + i for i, v in enumerate(VIEN)})


def _benh_nhan(n, trong=0):
    can = [70.0 + i for i in range(n)]
    for i in range(trong):
        can[i] = None
    return pd.DataFrame({"patientunitstayid": range(1, n + 1), "age": ["60"] * n, "gender": ["Male"] * n,
                         "admissionweight": can, "unitdischargestatus": ["Alive"] * n})


def _sinh_hieu(n):
    return pd.DataFrame({"patientunitstayid": [1] * n, "observationoffset": range(n), "heartrate": [80.0] * n})


def _muc(loai, df, cong="gate2"):
    """Mức nặng nhất gate thật kết luận về lô (không ghi DB)."""
    vd = [v["severity"] for v in check_gate_detailed(f"raw_{loai}_hospital_9", df, cong, ghi_nhan=False)]
    return "CHAN" if "BREAKING" in vd else "CANH_BAO" if "WARNING" in vd else "LOT"


@pytest.mark.parametrize("n", [100, 499, 500, 501, 1000, 4419])
def test_nhip_tim_dung_so_o_va_dung_phia_nguong(n):
    kq = {}
    for cd in loi.CUONG_DO:
        tep = {"vitalPeriodic.csv": _sinh_hieu(n)}
        t = loi.tiem(tep, "nhip_tim_500", cd, 42)
        assert int((tep["vitalPeriodic.csv"]["heartrate"] == 500).sum()) == t["so_o_sua"]
        kq[cd] = (t["so_o_sua"], _muc("vital", tep["vitalPeriodic.csv"]))
    assert [kq[c][1] for c in loi.CUONG_DO] == ["CANH_BAO", "CHAN", "CHAN"]
    assert kq["duoi"][0] <= n * 0.01 and kq["vua"][0] == max(n // 100 + 1, 5) and kq["xa"][0] >= 2 * kq["vua"][0]


@pytest.mark.parametrize("n, trong", [(13, 4), (20, 0), (20, 6), (40, 9)])
def test_thieu_can_nang_tinh_ca_o_trong_san_co(n, trong):
    for cd, mong in (("duoi", "LOT"), ("vua", "CHAN"), ("xa", "CHAN")):
        tep = {"patient.csv": _benh_nhan(n, trong)}
        t = loi.tiem(tep, "thieu_can_nang", cd, 43)
        con_trong = int(tep["patient.csv"]["admissionweight"].isna().sum())
        assert con_trong == trong + t["so_o_sua"] and f"tổng trống {con_trong}/{n}" in t["mo_ta"]
        assert _muc("patient", tep["patient.csv"]) == mong, (cd, con_trong, n)


def test_lo_qua_nho_khong_bao_gio_du_5_o_trong():
    assert loi.so_o_xoa_can_nang(4, 0, "vua") == loi.so_o_xoa_can_nang(4, 0, "xa") == 4
    tep = {"patient.csv": _benh_nhan(4)}
    loi.tiem(tep, "thieu_can_nang", "xa", 42)
    assert _muc("patient", tep["patient.csv"]) == "CANH_BAO"


def test_tiem_tat_dinh_theo_seed():
    def dong(seed):
        tep = {"vitalPeriodic.csv": _sinh_hieu(2000)}
        loi.tiem(tep, "nhip_tim_500", "vua", seed)
        return set(tep["vitalPeriodic.csv"].index[tep["vitalPeriodic.csv"]["heartrate"] == 500])

    assert dong(42) == dong(42) != dong(43)


def test_loi_cau_truc_va_don_vi():
    for loai in loi.LOI_CAU_TRUC:
        tep = {"patient.csv": _benh_nhan(8, 2)}
        t = loi.tiem(tep, loai)
        assert t["so_o_sua"] == (6 if loai == "doi_kieu" else 8)
    assert "gender" not in tep["patient.csv"].columns                         # xoa_cot là loại cuối
    tep = {"patient.csv": _benh_nhan(8, 2)}
    t = loi.tiem(tep, "can_nang_pound_nguon")
    assert t["so_o_sua"] == 6 and "(6 bệnh nhân)" in t["mo_ta"]
    assert tep["patient.csv"]["admissionweight"].iloc[2] == pytest.approx(72 * 2.20462, abs=0.05)
    lab = pd.DataFrame({"patientunitstayid": [1, 1, 2, 3], "labname": ["glucose", "bedside glucose", "glucose", "Hgb"],
                        "labresult": [180.16, 90.0, 126.0, 10.0]})
    t = loi.tiem({"lab.csv": lab}, "glucose_mmol")
    assert t["so_o_sua"] == 3 and "(2 bệnh nhân)" in t["mo_ta"] and list(lab["labresult"]) == [10.0, 5.0, 7.0, 10.0]
    with pytest.raises(ValueError):
        loi.tiem({"lab.csv": lab[lab["labname"] == "Hgb"].copy()}, "glucose_mmol")


# ----- thiết kế -----

def _t(tk):
    return {ma: ds for ma, ds in thiet_ke.theo_lan_chay(tk).items() if ma.startswith("T")}


def _kiem_rang_buoc(tk):
    truoc = set()
    for ma, ds in _t(tk).items():
        vien = [d["vien"] for d in ds if d["vien"]]
        assert len(vien) == len(set(vien)) and not set(vien) & truoc, ma
        for loai in loi.LOI_DON_VI:
            assert sum(d["loai_loi"] == loai for d in ds) <= 1
        truoc = set(vien)


def test_thiet_ke_du_170_luot_du_lieu_va_4_luot_code():
    cac_vien = thiet_ke.thu_tu_vien(VIEN, NHOM)[:10]
    tk = thiet_ke.sinh(cac_vien, [42, 43], NHOM)
    du_lieu = [d for d in tk if d["nhom_loi"] != "code"]
    assert len(du_lieu) == 170 and len(tk) == 174
    assert len({(d["loai_loi"], d["cuong_do"], d["seed"], d["vien"]) for d in du_lieu}) == 170
    assert all(len(ds) == 5 for ds in _t(tk).values()) and len(_t(tk)) == 34
    _kiem_rang_buoc(tk)
    code = [d for d in tk if d["nhom_loi"] == "code"]
    assert [(d["loai_loi"], d["cuong_do"], d["lan_lap"]) for d in code] == [
        (x, y, 1) for x in loi.LOI_CODE for y in ("chi_code", "code_va_du_lieu")]      # mỗi tổ hợp 1 lần, cùng loại liền nhau
    assert len([d for d in thiet_ke.sinh(cac_vien, [42, 43], NHOM, so_lap_code=3) if d["nhom_loi"] == "code"]) == 12
    assert all(bool(d["vien"]) == (d["cuong_do"] == "code_va_du_lieu") for d in code)


def test_tat_dinh_khong_phu_thuoc_thu_tu_dau_vao():
    xao = list(VIEN)
    random.Random(1).shuffle(xao)
    assert thiet_ke.thu_tu_vien(xao, NHOM) == thiet_ke.thu_tu_vien(VIEN, NHOM)
    v = thiet_ke.thu_tu_vien(VIEN, NHOM)[:10]
    assert thiet_ke.sinh(v, [42, 43], NHOM) == thiet_ke.sinh(v, [42, 43], NHOM)


@pytest.mark.parametrize("so_vien, seeds, so_moi", [(15, [42, 43], 85), (10, [42, 43, 44], 60), (13, [42, 43, 44], 3 * 23 + 60)])
def test_mo_rong_giu_nguyen_luot_cu(so_vien, seeds, so_moi):
    thu_tu = thiet_ke.thu_tu_vien(VIEN, NHOM)
    cu = thiet_ke.sinh(thu_tu[:10], [42, 43], NHOM)
    qua_csv = [{k: str(x) for k, x in d.items()} for d in cu]                   # đọc lại từ CSV: mọi ô là chuỗi
    moi = thiet_ke.sinh(thu_tu[:so_vien], seeds, NHOM, qua_csv)
    assert moi[:len(cu)] == qua_csv
    them = [d for d in moi[len(cu):] if d["nhom_loi"] != "sach"]
    assert len(them) == so_moi and not any(d["nhom_loi"] == "code" for d in them)
    assert min(int(d["lan_chay"][1:]) for d in them) == 35
    _kiem_rang_buoc(moi)


def test_phan_nhom_tam_phan_vi_va_luan_phien():
    assert [sum(g == x for g in NHOM.values()) for x in ("nho", "vua", "lon")] == [10, 10, 10]
    assert {NHOM[v] for v in VIEN[:10]} == {"nho"} and {NHOM[v] for v in VIEN[20:]} == {"lon"}
    muoi = [NHOM[v] for v in thiet_ke.thu_tu_vien(VIEN, NHOM)[:10]]
    assert [muoi.count(x) for x in ("vua", "nho", "lon")] == [4, 3, 3]

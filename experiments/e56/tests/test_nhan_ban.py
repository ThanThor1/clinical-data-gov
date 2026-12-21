import os

import numpy as np
import pandas as pd
import pytest

from experiments.e56 import nhan_ban as nb


@pytest.fixture
def nguon(tmp_path):
    """3 viện eICU nhỏ + một viện nguồn khác không có labid / uniquepid (như c2012)."""
    goc = tmp_path / "goc"
    ma, khoa = 1000, 1
    for vien, n in (("73", 7), ("146", 4), ("459", 2)):
        d = goc / f"hospital_{vien}"
        d.mkdir(parents=True)
        luot = list(range(ma, ma + n))
        ma += n
        pd.DataFrame({"patientunitstayid": luot, "patienthealthsystemstayid": [x // 2 for x in luot],
                      "gender": ["Male", "Female"] * (n // 2) + ["Male"] * (n % 2), "hospitalid": vien,
                      "admissionweight": [70.0 + i if i % 3 else None for i in range(n)],
                      "apacheadmissiondx": 'Sepsis, "lung"', "uniquepid": [f"002-{x // 2}" for x in luot]}
                     ).to_csv(d / "patient.csv", index=False)
        for ten, cot in nb.KHOA_DONG.items():
            pd.DataFrame({cot: range(khoa, khoa + 3 * n), "patientunitstayid": luot * 3, "so": [1.50] * (3 * n),
                          "nguyen": 7}).to_csv(d / ten, index=False)
            khoa += 3 * n
    d = goc / "hospital_c2012"
    d.mkdir()
    pd.DataFrame({"patientunitstayid": [132539, 132540], "age": [54, 90]}).to_csv(d / "patient.csv", index=False)
    pd.DataFrame({"patientunitstayid": [132539] * 3, "labname": "Hct", "labresult": 33.7}).to_csv(d / "lab.csv", index=False)
    pd.DataFrame({"patientunitstayid": [132540], "heartrate": 73.0}).to_csv(d / "vitalPeriodic.csv", index=False)
    return str(goc)


def _doc_het(thu_muc):
    return {os.path.relpath(os.path.join(g, t), thu_muc): open(os.path.join(g, t), "rb").read()
            for g, _, ds in os.walk(thu_muc) for t in ds}


def test_nhan_trong_vien_dung_va_tat_dinh(nguon, tmp_path):
    a, b = str(tmp_path / "staging_x4"), str(tmp_path / "2" / "staging_x4")
    assert nb.nhan_ban(nguon, a, 4)
    kq = nb.kiem_tra(nguon, a, 4)
    assert kq["so_vien"] == 4 and kq["so_dong"]["patient.csv"] == 4 * 15 and kq["so_luot"] == 60
    assert nb.nhan_ban(nguon, a, 4) is False                                    # đã xong, cùng tham số
    os.makedirs(b)
    nb.nhan_ban(nguon, b, 4)
    assert _doc_het(a) == _doc_het(b)


def test_dinh_dang_cot_giu_nguyen_va_khoang_long(nguon, tmp_path):
    dich = str(tmp_path / "staging_x3")
    nb.nhan_ban(nguon, dich, 3)
    p = pd.read_csv(os.path.join(dich, "hospital_146", "patient.csv"))
    assert p["patientunitstayid"].dtype == p["patienthealthsystemstayid"].dtype == np.int64
    lab = pd.read_csv(os.path.join(dich, "hospital_146", "lab.csv"), dtype=str)
    assert not lab["labid"].str.contains(r"\.").any() and set(lab["nguyen"]) == {"7"} and set(lab["so"]) == {"1.5"}
    goc = pd.read_csv(os.path.join(nguon, "hospital_146", "patient.csv"), dtype=str, keep_default_na=False)
    moi = pd.read_csv(os.path.join(dich, "hospital_146", "patient.csv"), dtype=str, keep_default_na=False)
    pd.testing.assert_frame_equal(moi.iloc[::3].reset_index(drop=True), goc)     # bản gốc đứng đầu mỗi nhóm bản sao


def test_ba_dot_cung_thanh_phan(nguon, tmp_path):
    """split_snapshots chia theo thứ tự dòng: mỗi đợt của bản nhân gần đúng các bệnh nhân của đợt đó trong bản gốc."""
    dich = str(tmp_path / "staging_x5")
    nb.nhan_ban(nguon, dich, 5)
    can = [f"hospital_73/{t}" for t in ("patient.csv",)][0]
    goc = pd.read_csv(os.path.join(nguon, can), dtype=str)
    moi = pd.read_csv(os.path.join(dich, can), dtype=str)
    moi["goc"] = [goc["patientunitstayid"][i // 5] for i in range(len(moi))]
    for g, m in zip(np.array_split(goc.patientunitstayid.values, 3), np.array_split(moi["goc"].values, 3)):
        assert set(m) <= set(goc["patientunitstayid"]) and len(set(m) ^ set(g)) <= 1


def test_nhan_so_vien(nguon, tmp_path):
    dich = str(tmp_path / "staging_v558")
    nb.nhan_ban(nguon, dich, 3, "v")
    nb.kiem_tra(nguon, dich, 3, "v")
    assert nb.cac_vien_trong(dich) == ["73", "146", "459", "1073", "1146", "1459", "2073", "2146", "2459", "c2012"]
    assert _doc_het(nguon).items() <= _doc_het(dich).items()                     # viện gốc chép nguyên từng byte


def test_kiem_tra_bat_duoc_loi(nguon, tmp_path):
    dich = str(tmp_path / "staging_x2")
    nb.nhan_ban(nguon, dich, 2)
    tep = os.path.join(dich, "hospital_73", "lab.csv")
    df = pd.read_csv(tep, dtype=str)
    df.loc[len(df) - 1, "labid"] = df["labid"][0]
    df.to_csv(tep, index=False)
    with pytest.raises(AssertionError):
        nb.kiem_tra(nguon, dich, 2)


def test_ngat_giua_chung_lam_tiep_va_doi_tham_so_lam_lai(nguon, tmp_path, monkeypatch):
    dich, dem, that = str(tmp_path / "staging_x2"), [], nb._nhan_trong_vien

    def chet(nguon_vien, tam, ma, k):
        that(nguon_vien, tam, ma, k)
        dem.append(nguon_vien)
        if len(dem) == 2:
            raise KeyboardInterrupt

    monkeypatch.setattr(nb, "_nhan_trong_vien", chet)
    with pytest.raises(KeyboardInterrupt):
        nb.nhan_ban(nguon, dich, 2)
    assert nb.cac_vien_trong(dich) == ["73"] and not os.path.exists(os.path.join(dich, "_xong"))
    nb.nhan_ban(nguon, dich, 2)
    assert len(dem) == 5 and nb.kiem_tra(nguon, dich, 2)                          # viện 73 không làm lại
    assert nb.nhan_ban(nguon, dich, 2, cac_vien=["459"]) and nb.cac_vien_trong(dich) == ["459"]


def test_tu_choi_ghi_ngoai_staging_cua_e6(nguon, tmp_path):
    for ten in ("staging_goc", "staging", "x5"):
        with pytest.raises(ValueError):
            nb.nhan_ban(nguon, str(tmp_path / ten), 2)

"""E1b: đếm bệnh nhân như gate3, chọn viện tất định, chạy tách tệp, báo cáo không lẫn vào nhóm chính."""

import pandas as pd
import pytest

from experiments.chung.khung import XONG, Khung, doc_csv, doc_json, ghi_csv, ghi_json
from experiments.e1 import e1b, phan_tich
from experiments.e1.tests.test_e1_chay_phan_tich import _luot, ket_qua_gia

LUAT = {"min": 20, "max": 400}


def _pb(vien, w, g, patient="ACCEPTED", lab="ACCEPTED", so=None):
    return {"vien": vien, "nguon": "eicu_demo" if vien.isdigit() else "challenge2012", "so_bn": so or max(w, g), "so_bn_co_can_nang": w,
            "so_bn_co_glucose": g, "lo_patient": patient, "lo_lab": lab}


def test_nguong_lay_tu_readiness():
    from governance.readiness import MIN_BN_LO

    assert e1b.nguong_bn() == MIN_BN_LO == phan_tich.MIN_BN_LO


def test_dem_benh_nhan_nhu_gate3():
    bn = pd.DataFrame({"patientunitstayid": [1, 2, 3, 4], "admissionweight": [70, None, 900, 50]})          # 900 kg -> trống
    xn = pd.DataFrame({"patientunitstayid": [1, 1, 2, 3, 9], "labname": [" Glucose", "bedside glucose", "glucose", "sodium", "glucose"],
                       "labresult": [100, 110, None, 140, 90]})                                             # 9 không có trong đợt
    assert e1b.dem_benh_nhan(bn, xn, LUAT) == {"so_bn": 4, "so_bn_co_can_nang": 2, "so_bn_co_glucose": 1}


def test_chon_vien_du_dieu_kien():
    pb = [_pb("146", 9, 10), _pb("c2012", 1226, 1287), _pb("5", 30, 30, patient="BLOCKED", lab="SKIPPED"), _pb("6", 10, 9)]
    tk, tt = e1b.chon_luot(pb, 10)
    assert tt["glucose_mmol"]["chon"] == ["146", "c2012"] and tt["can_nang_pound_nguon"]["chon"] == ["6", "c2012"]
    assert [d["lan_chay"] for d in tk] == ["G001", "G002", "G003", "G004"] and {d["seed"] for d in tk} == {42}


def test_nhieu_hon_10_vien_thi_chon_tat_dinh_10():
    pb = [_pb(str(i), 20, 20) for i in range(100, 130)]
    a, b = e1b.chon_luot(pb, 10), e1b.chon_luot(pb[::-1], 10)
    assert a == b and [x["n"] for x in a[1].values()] == [10, 10]
    assert e1b.chon_luot([_pb("1", 3, 3)], 10)[0] == []


@pytest.fixture
def khung(tmp_path):
    ket_qua_gia(tmp_path)
    return Khung("E1", str(tmp_path))


class Mt:
    def khoi_phuc(self):
        return []


def _chay(khung, monkeypatch, goi):
    monkeypatch.setattr(e1b, "phan_bo_dot3", lambda k: {"phan_bo_dot3.csv": [_pb("146", 9, 10, so=13), _pb("c2012", 1226, 1287), _pb("73", 3, 3)]})

    def tiem(mt, k, ma, luot):
        goi.append((ma, luot[0]["vien"]))
        d = luot[0]
        r = _luot(ma, d["loai_loi"], "don_vi", "CHAN" if d["loai_loi"] == "glucose_mmol" else "CANH_BAO", vien=d["vien"], cong="gate3",
                  ct="Lô x: trung vị 'weight_kg' theo bệnh nhân = 170, toàn hệ thống = 81 (lệch 2.1 lần, 1226 bệnh nhân)")
        r.pop("don_vi")
        return {"E1_luot_thu.csv": [r], "E1_lan_chay.csv": [{"lan_chay": ma}], "E1_vi_pham.csv": [], "E1_lo_sach_bi_bao.csv": []}
    e1b.chay(Mt(), khung, tiem)


def test_chay_ghi_tep_rieng_va_chay_tiep(khung, monkeypatch):
    truoc = open(khung.duong("E1_luot_thu.csv")).read()
    goi = []
    _chay(khung, monkeypatch, goi)
    assert goi == [("G001", "146"), ("G002", "c2012"), ("G003", "c2012")]
    assert open(khung.duong("E1_luot_thu.csv")).read() == truoc and len(doc_csv(khung.duong("E1b_luot_thu.csv"))) == 3
    assert doc_json(khung.duong("tham_so_e1b.json"))["theo_loai"]["can_nang_pound_nguon"]["n"] == 1
    _chay(Khung("E1", khung.thu_muc), monkeypatch, goi)
    assert len(goi) == 3                                                      # đã xong thì không chạy lại


def test_khong_vien_nao_du_dieu_kien(khung, monkeypatch):
    monkeypatch.setattr(e1b, "phan_bo_dot3", lambda k: {"phan_bo_dot3.csv": [_pb("73", 3, 3)]})
    e1b.chay(Mt(), khung, lambda *a: pytest.fail("không có lượt nào"))
    kq = phan_tich.phan_tich(khung.thu_muc, False)
    assert [d["n"] for d in kq["e1b"]["theo_loai"].values()] == [0, 0]


def test_e1b_khong_lam_doi_so_cua_nhom_chinh(khung, monkeypatch):
    truoc = phan_tich.phan_tich(khung.thu_muc, False)
    assert truoc["e1b"] is None and truoc["phan_bo_dot3"] is None
    _chay(khung, monkeypatch, [])
    khung._danh_dau("G002", "THAT_BAI", 1)
    sau = phan_tich.phan_tich(khung.thu_muc, False)
    for k in ("so_luot", "theo_loai", "theo_nhom", "toan_cuc", "fpr", "contam", "khong_ke_duoi", "so_ca_khong_chan"):
        assert sau[k] == truoc[k], k
    e = sau["e1b"]["theo_loai"]
    assert (e["glucose_mmol"]["n"], e["glucose_mmol"]["chan"], e["can_nang_pound_nguon"]["canh_bao"]) == (1, 1, 1)
    assert sau["e1b"]["that_bai"] == ["G002"]
    b = {(d["nhom"], d["dem"]): d for d in sau["phan_bo_dot3"]["bang"]}
    assert b[("mọi viện", "bệnh nhân")]["duoi_nguong"] == 1 and b[("nguồn eicu_demo", "có cân nặng")]["duoi_nguong"] == 2
    bao_cao = open(khung.duong("BAO_CAO_E1.md")).read()
    assert "tách riêng" in bao_cao and "Cỡ mẫu nhỏ" in bao_cao and "lệch < 3 lần" in bao_cao


def test_e2_so_gx_tren_e1b_rieng(khung, monkeypatch, tmp_path):
    from experiments.e2 import chay as e2_chay
    from experiments.e2 import phan_tich as e2_pt

    _chay(khung, monkeypatch, [])
    e = e2_chay.doc_e1(khung.thu_muc)
    assert len(e["luot"]) == 6 and [d["lan_chay"] for d in e["luot_e1b"]] == ["G001", "G002", "G003"]
    gx = [{"don_vi": "GX", "lan_chay": d["lan_chay"], "lo": d["lo"], "khop_e1": True, "ket_qua": "CHAN", "ket_qua_hop_dong": "DAT"}
          for d in e["luot_e1b"]]
    e2 = tmp_path / "goc" / "E2"
    e2.mkdir(parents=True)
    ghi_csv(str(e2 / "E2_gx_luot_e1b.csv"), gx)
    ghi_json(str(e2 / "tien_do.json"), {"tn": "E2", "ke_hoach": ["GX"], "don_vi": {"GX": {"trang_thai": XONG, "giay": 1}}})
    (tmp_path / "goc" / "E1").symlink_to(khung.thu_muc)
    kq = e2_pt.phan_tich(str(e2), True)
    he = {h["he_thong"]: h for h in kq["so_sanh_e1b"]}
    assert he[e2_pt.GX_PP]["glucose_mmol"]["chan"] == 2 and he[e2_pt.GX_HD]["glucose_mmol"]["chan"] == 0
    assert he[e2_pt.DAY_DU]["glucose_mmol"]["chan"] == 2 and he[e2_pt.DAY_DU]["can_nang_pound_nguon"]["canh_bao"] == 1
    assert all(h["n"] <= 6 for h in kq["so_sanh"])                            # bảng chính không có lượt E1b

import json
import os

import pytest

from experiments.chung import danh_gia as dg
from experiments.chung.khung import (THAT_BAI, XONG, Khung, doc_csv, doc_json, them_dong, tinh_tien_do, xoa_dong_don_vi)
from experiments.chung.thong_ke import chi_so, phan_vi, wilson


def test_wilson_khop_gia_tri_da_biet():
    p, a, b = wilson(8, 10)
    assert p == 0.8 and a == pytest.approx(0.4902, abs=1e-4) and b == pytest.approx(0.9433, abs=1e-4)
    assert wilson(0, 10)[1] == 0 and wilson(0, 10)[2] == pytest.approx(0.2775, abs=1e-4)
    assert wilson(10, 10)[2] == pytest.approx(1) and wilson(0, 0) == (None, None, None)
    with pytest.raises(ValueError):
        wilson(3, 2)


def test_chi_so_va_phan_vi():
    c = chi_so(tp=8, fp=2, fn=2, tn=88)
    assert [c["precision"], c["recall"], c["f1"], c["fpr"]] == pytest.approx([0.8, 0.8, 0.8, 2 / 90])
    assert chi_so(0, 0, 0, 5)["precision"] is None
    assert phan_vi([1, 2, 3, 4], 0.5) == 2.5 and phan_vi([], 0.5) is None


def test_don_vi_xong_thi_bo_qua_va_csv_ghi_truoc_tien_do(tmp_path):
    k = Khung("X", str(tmp_path))
    k.dat_ke_hoach(["a", "b"])
    goi = []

    def ham():
        goi.append(1)
        assert k.trang_thai("a") is None
        return {"r.csv": [{"x": 1}, {"x": 2}]}

    assert k.chay_don_vi("a", ham)
    k2 = Khung("X", str(tmp_path))
    assert k2.chay_don_vi("a", ham) and len(goi) == 1
    assert [d["x"] for d in doc_csv(str(tmp_path / "r.csv"))] == ["1", "2"]
    assert k2.tom_tat_tien_do()["xong"] == 1 and k2.tom_tat_tien_do()["tong"] == 2


def test_don_vi_do_dang_bi_xoa_dong_roi_chay_lai(tmp_path):
    k = Khung("X", str(tmp_path))
    k.chay_don_vi("a", lambda: {"r.csv": [{"x": 1}]})
    them_dong(str(tmp_path / "r.csv"), [{"don_vi": "b", "x": 99}])            # kill sau khi ghi CSV, trước khi đánh dấu
    with open(tmp_path / "r.csv", "a") as f:
        f.write("b")                                                          # dòng cắt dở
    k = Khung("X", str(tmp_path))
    assert k.chay_don_vi("b", lambda: {"r.csv": [{"x": 2}]})
    assert [(d["don_vi"], d["x"]) for d in doc_csv(str(tmp_path / "r.csv"))] == [("a", "1"), ("b", "2")]


def test_loi_thi_khoi_phuc_thu_lai_mot_lan_roi_that_bai(tmp_path):
    kp, lan = [], []
    k = Khung("X", str(tmp_path), khoi_phuc=lambda: kp.append(1) or ["146"])

    def luc_dau_hong():
        lan.append(1)
        if len(lan) == 1:
            raise RuntimeError("sập")
        return {}

    assert k.chay_don_vi("a", luc_dau_hong) and len(kp) == 1

    def luon_hong():
        raise RuntimeError("sập")

    assert not k.chay_don_vi("b", luon_hong)
    assert k.trang_thai("a") == XONG and k.trang_thai("b") == THAT_BAI
    assert k.chay_don_vi("c", lambda: {})                                     # chạy tiếp phần sau
    assert "THAT_BAI" in (tmp_path / "nhat_ky.md").read_text()


def test_don_vi_nen_that_bai_duoc_chay_lai(tmp_path):
    k = Khung("X", str(tmp_path))

    def hong():
        raise RuntimeError("MinIO chưa bật")

    k.chay_don_vi("nen", hong)
    k.chay_don_vi("khac", hong)
    k = Khung("X", str(tmp_path))
    k.bo_that_bai("nen")
    assert k.trang_thai("nen") is None and k.trang_thai("khac") == THAT_BAI
    assert k.chay_don_vi("nen", lambda: {})


def test_ctrl_c_khong_bi_nuot(tmp_path):
    k = Khung("X", str(tmp_path))

    def ngat():
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        k.chay_don_vi("a", ngat)
    assert Khung("X", str(tmp_path)).trang_thai("a") is None


def test_them_dong_khac_tieu_de_thi_bao_loi(tmp_path):
    t = str(tmp_path / "r.csv")
    them_dong(t, [{"don_vi": "a", "x": 1}])
    with pytest.raises(ValueError):
        them_dong(t, [{"don_vi": "a", "y": 1}])
    assert xoa_dong_don_vi(t, "a") == 1 and doc_csv(t) == []
    assert open(t).read().strip() == "don_vi,x"


def test_tien_do_uoc_luong():
    t = tinh_tien_do({"ke_hoach": list("abcd"), "don_vi": {"a": {"trang_thai": XONG, "giay": 10},
                                                            "b": {"trang_thai": THAT_BAI, "giay": 99}}})
    assert t == {"xong": 1, "that_bai": 1, "tong": 4, "tb_giay": 10.0, "con_lai_giay": 20}


def _vp(loai, muc, bang, lo="", details="", ai="ai_ready_encounters"):
    return {"error_type": loai, "severity": muc, "affected_table": bang, "batch": lo, "details": details,
            "affected_ai_table": ai}


def test_quy_vi_pham_ve_lo():
    lo = "hospital_146/2026-01-05_20-00-00"
    vp = [_vp("COMPLETENESS", "BREAKING", "raw_patient_hospital_146", lo, "[Cột: admissionweight] trống"),
          _vp("RAW_BATCH_MODIFIED", "WARNING", "raw_patient_hospital_146", lo, "đổi"),
          _vp("DISTRIBUTION_INCONSISTENCY", "BREAKING", "standardized_labs", "",
              f"Lô {lo}: trung vị 'glucose' theo bệnh nhân = 6.8, toàn hệ thống = 130"),
          _vp("DISTRIBUTION_INCONSISTENCY", "WARNING", "standardized_patients", "", f"Lô {lo}: trung vị 'gcs' theo ..."),
          _vp("REIDENTIFICATION_RISK", "WARNING", "ai_ready_encounters")]
    kq = dg.vi_pham_theo_lo(vp)
    assert set(kq) == {("patient", lo), ("lab", lo), ("apache", lo)}
    assert [(v["cong"], v["cot"]) for v in kq[("patient", lo)]] == [("gate2", "admissionweight")]
    assert kq[("lab", lo)][0]["cong"] == "gate3"


def test_dem_lo_sach_khong_tinh_lo_tiem_tu_nhien_va_keo_theo():
    a, b, c = (f"hospital_{x}/d3" for x in "123")

    def lo(loai, ten, tt="ACCEPTED"):
        return {"table_name": f"raw_{loai}_hospital_{ten.split('/')[0][9:]}", "batch": ten, "status": tt, "row_count": 1}

    cac_lo = [lo("patient", a, "BLOCKED"), lo("vital", a, "SKIPPED"), lo("patient", b), lo("vital", b, "BLOCKED"),
              lo("patient", c), lo("lab", c)]
    theo_lo = {("lab", c): [{"severity": "WARNING", "error_type": "PLAUSIBILITY", "cot": "x", "details": ""}]}
    kq = dg.dem_lo_sach(cac_lo, theo_lo, {("patient", a)}, {("vital", b)})
    kq.pop("_chi_tiet")
    assert kq == {"so_lo_sach_da_kiem": 3, "so_lo_sach_bi_chan": 0, "so_lo_sach_bi_canh_bao": 1, "so_lo_bi_keo_theo": 1}

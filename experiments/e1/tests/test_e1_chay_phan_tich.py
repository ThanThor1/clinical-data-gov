"""E1: quy vi phạm về lượt, chạy tiếp, thử nhanh, phân tích trên CSV giả (không cần Spark)."""

import contextlib
import os

import pytest

from experiments.chung import danh_gia as dg
from experiments.chung.khung import XONG, Khung, doc_csv, doc_json, ghi_csv, ghi_json
from experiments.e1 import chay, phan_tich, thiet_ke

LO = "hospital_146/2026-01-05_20-00-00"
NGUONG = {"ty_le_dong_pct": 1.0, "toi_thieu": 5, "max_null_pct": 40.0}


def _vp(loai, muc, cot, cong=None):
    return {"error_type": loai, "severity": muc, "cot": cot, "cong": cong or dg.cong_cua(loai)}


# ----- phân loại -----

def test_phan_loai_muc_nang_quyet_dinh_cong():
    assert chay._phan_loai([]) == ("LOT", "none", "", "")
    assert chay._phan_loai([_vp("PLAUSIBILITY", "WARNING", "heartrate")]) == ("CANH_BAO", "gate2", "gate2", "PLAUSIBILITY")
    assert chay._phan_loai([_vp("PIPELINE_OUTPUT_DRIFT", "WARNING", "weight_kg")])[:2] == ("CANH_BAO", "drift")
    assert chay._phan_loai([_vp("DISTRIBUTION_INCONSISTENCY", "BREAKING", "glucose"), _vp("COMPLETENESS", "WARNING", "x"),
                            _vp("SCHEMA_TYPE_CHANGED", "BREAKING", "y")]) == ("CHAN", "gate1", "gate1|gate3", "SCHEMA_TYPE_CHANGED")


def test_chi_tinh_vi_pham_moi_va_dung_cot():
    vp = [_vp("PLAUSIBILITY", "WARNING", "heartrate"), _vp("SCHEMA_TYPE_CHANGED", "WARNING", "labresulttext")]
    tinh, la = chay.vi_pham_cua_luot("nhip_tim_500", vp, "")
    assert [v["cot"] for v in tinh] == ["heartrate"] and [v["cot"] for v in la] == ["labresulttext"]
    tinh, _ = chay.vi_pham_cua_luot("nhip_tim_500", vp, "COMPLETENESS/WARNING(x) | PLAUSIBILITY/WARNING(heartrate)")
    assert tinh == []                                                         # cùng mức như lúc sạch: không phải do tiêm
    tinh, _ = chay.vi_pham_cua_luot("nhip_tim_500", [_vp("PLAUSIBILITY", "BREAKING", "heartrate")], "PLAUSIBILITY/WARNING(heartrate)")
    assert len(tinh) == 1                                                     # nặng lên: do tiêm


def test_moi_loai_loi_deu_co_cot_lien_quan():
    assert set(chay.COT_LIEN_QUAN) == set(phan_tich.THU_TU_LOAI) - {"can_nang_pound", "dao_nhan_ra_vien"}


def _vpdb(ma, loai, muc, bang, details, lo=""):
    return {"id": ma, "error_type": loai, "severity": muc, "affected_table": bang, "batch": lo, "details": details,
            "affected_ai_table": "ai_ready_encounters", "status": "OPEN", "action": ""}


def test_vi_pham_loi_code_bo_vi_pham_da_co_luc_sach():
    mau_thuan = _vpdb(1, "LABEL_INTEGRITY", "WARNING", "standardized_patients", "3/900 lượt tử vong lúc ra ICU nhưng ra viện còn sống")
    k_anon = _vpdb(2, "REIDENTIFICATION_RISK", "WARNING", "ai_ready_encounters", "43/95 dòng")
    ty_le = _vpdb(3, "LABEL_INTEGRITY", "BREAKING", "ai_ready_encounters", "[Cột: hospitaldischargestatus] Tỷ lệ nhãn 91%")
    lech = _vpdb(4, "PIPELINE_OUTPUT_DRIFT", "BREAKING", "standardized_patients", "[Cột: weight_kg] cột 'weight_kg' trung bình")
    gate2 = _vpdb(5, "PLAUSIBILITY", "WARNING", "raw_vital_hospital_1", "[Cột: heartrate] x", LO)
    gui_lai = _vpdb(6, "RAW_BATCH_MODIFIED", "WARNING", "raw_patient_hospital_1", "đổi", LO)
    phan_phoi = _vpdb(7, "DISTRIBUTION_INCONSISTENCY", "WARNING", "standardized_patients",
                      f"Lô {LO}: trung vị 'gcs' theo bệnh nhân = 3")
    tat_ca = [{**mau_thuan, "details": "4/900 lượt"}, k_anon, ty_le, lech, gate2, gui_lai, phan_phoi]
    cua = lambda bang: [v["id"] for v in chay.vi_pham_cua_loi_code(tat_ca, [mau_thuan, k_anon], bang)]          # noqa: E731
    assert cua("standardized_patients") == [3, 4, 7]
    assert cua("ai_ready_encounters") == [3]


# ----- luồng chạy với môi trường giả -----

class MtGia:
    """Đủ giao diện MoiTruong mà chay_tiem / chay_loi_code dùng; ghi lại thứ tự thao tác."""
    ten = "gia"

    def __init__(self, vi_pham=None, ghi=None):
        self.viec, self.vi_pham, self.ghi, self.so = [], vi_pham or {}, ghi or {}, 0

    def khoi_phuc(self, tat_ca=False):
        self.viec.append("khoi_phuc")
        return []

    def gui_lai_hop_le(self, vien, seed):
        self.viec.append(f"gui_lai {vien}")

    def chay(self, ghi_chu):
        from pipeline.inject_errors import loi_pipeline

        self.so += 1
        self.viec.append("chay" + (f" {loi_pipeline()}" if loi_pipeline() else ""))
        return {"run_id": f"r{self.so}", "giay": 1.0, "ai_gold": {"encounters": 900, "vitals": 1, "labs": 1}, "loi": loi_pipeline()}


@pytest.fixture
def khung(tmp_path):
    k = Khung("E1", str(tmp_path))
    ghi_csv(k.duong("E1_hieu_chinh.csv"), [{"don_vi": "HC_day_du", "loai": "tham_chieu", "thoi_gian_s": "10",
                                            "ai_ready": '{"encounters": 900}'}])
    ghi_csv(k.duong("vi_pham_tham_chieu.csv"), [], ["don_vi", "error_type", "severity", "bang", "lo", "details"])
    return k


def _gia_lap_code(monkeypatch, vp_khi_loi, ghi):
    """vp_khi_loi: vi phạm của lần chạy có lỗi code; ghi: {bảng: số dòng ghi khi có lỗi}."""
    from governance_client import vi_pham as gc

    def do(mt, kq):
        return {"vi_pham": vp_khi_loi if kq["loi"] else [], "theo_lo": {}, "cac_lo": [], "trang_thai": "SUCCESS"}

    monkeypatch.setattr(chay, "do_lan_chay", do)
    monkeypatch.setattr(chay, "_bang_ai_ghi_boi", lambda run_id, bang: ghi.get(bang, 0))
    monkeypatch.setattr(gc, "get_violations", lambda run_id=None, **k: [{**v, "status": "RESOLVED"} for v in vp_khi_loi])


def _luot_code(loai, dk, vien=""):
    return {"loai_loi": loai, "nhom_loi": "code", "cuong_do": dk, "seed": "42", "vien": vien, "nhom_vien": ""}


def _chay_don_vi_code(khung, mt, ma, luot, nen, cuoi):
    """Qua Khung như harness thật: các dòng CSV được ghi, đơn vị sau đọc lại được."""
    kq = {}
    assert khung.chay_don_vi(ma, lambda: kq.setdefault("x", chay.chay_loi_code(mt, khung, ma, luot, nen, cuoi)))
    return kq["x"]


def test_loi_code_bi_chan_khong_chay_sua_don_vi_cuoi_kiem_vong_doi(khung, monkeypatch):
    lech = _vpdb(4, "PIPELINE_OUTPUT_DRIFT", "BREAKING", "standardized_patients", "[Cột: weight_kg] lệch")
    _gia_lap_code(monkeypatch, [lech], {"ai_ready_encounters": 900})          # std bị chặn, AI dựng lại từ std cũ đúng
    mt, nen = MtGia(), {"sach": False}
    kq = _chay_don_vi_code(khung, mt, "C01", _luot_code("can_nang_pound", "chi_code"), nen, False)
    assert mt.viec == ["khoi_phuc", "chay", "chay can_nang_pound"] and nen["sach"]       # nền sạch, lỗi; KHÔNG chạy sửa
    d, s = kq["E1_luot_thu.csv"][0], kq["E1_loi_code.csv"][0]
    assert (d["ket_qua"], d["cong_bat"], d["so_dong_lot_ai"], d["da_resolved"], d["so_dong_lo"]) == ("CHAN", "drift", 0, "", 900)
    assert (s["bang_sai_duoc_ghi"], s["chay_code_da_sua"], s["run_id_sua"]) == (False, False, "") and "bị chặn" in s["ly_do"]
    assert [x["loai"] for x in kq["E1_lan_chay.csv"]] == ["nen_sach", "loi_code"]
    # Đơn vị cuối của loại, có viện gửi lại: gửi lại -> lỗi -> khôi phục viện -> code đã sửa; kiểm vòng đời cả loại (C01 + C02)
    mt.viec.clear()
    kq = _chay_don_vi_code(khung, mt, "C02", _luot_code("can_nang_pound", "code_va_du_lieu", "146"), nen, True)
    assert mt.viec == ["khoi_phuc", "gui_lai 146", "chay can_nang_pound", "khoi_phuc", "chay"] and nen["sach"]
    s = kq["E1_loi_code.csv"][0]
    assert s["chay_code_da_sua"] and s["khoi_phuc_vien"] == "146" and "đơn vị cuối" in s["ly_do"] and "viện 146" in s["ly_do"]
    assert (s["so_vi_pham_loai"], s["con_open_loai"], s["da_resolved_loai"]) == (1, 0, True)
    assert kq["E1_luot_thu.csv"][0]["da_resolved"] is True
    assert "PIPELINE_LOI_GIA_LAP" not in os.environ


def test_loi_code_lot_thi_sua_ngay_du_khong_phai_don_vi_cuoi(khung, monkeypatch):
    _gia_lap_code(monkeypatch, [], {"ai_ready_encounters": 900, "standardized_patients": 900})
    mt = MtGia()
    s = chay.chay_loi_code(mt, khung, "C01", _luot_code("can_nang_pound", "chi_code"), {"sach": True}, False)["E1_loi_code.csv"][0]
    assert mt.viec == ["khoi_phuc", "chay can_nang_pound", "chay"]
    assert s["bang_sai_duoc_ghi"] and s["chay_code_da_sua"] and "lọt" in s["ly_do"] and s["da_resolved_loai"] == ""


def test_loi_code_vi_pham_con_open_thi_chua_dong(khung, monkeypatch):
    from governance_client import vi_pham as gc

    lech = _vpdb(4, "PIPELINE_OUTPUT_DRIFT", "BREAKING", "standardized_patients", "[Cột: weight_kg] lệch")
    _gia_lap_code(monkeypatch, [lech], {})
    monkeypatch.setattr(gc, "get_violations", lambda run_id=None, **k: [{**lech, "status": "OPEN"}])
    s = chay.chay_loi_code(MtGia(), khung, "C01", _luot_code("can_nang_pound", "chi_code"), {"sach": True})["E1_loi_code.csv"][0]
    assert (s["con_open_loai"], s["da_resolved_loai"]) == (1, False)


def _thiet_ke_cu(khung):
    """Thiết kế lập trước khi đổi: 170 lượt dữ liệu + 12 lượt code (3 lần lặp)."""
    vien = [str(100 + i) for i in range(10)]
    nhom = {v: g for v, g in zip(vien, ("nho", "vua", "lon") * 4)}
    tk = thiet_ke.sinh(vien, [42, 43], nhom, so_lap_code=3)
    ghi_csv(khung.duong("thiet_ke.csv"), tk, thiet_ke.COT)
    ghi_json(khung.duong("tham_so_thiet_ke.json"), {"so_vien": 10, "cac_vien": vien, "nhom_cua_vien": nhom, "seeds": [42, 43]})
    khung.dat_ke_hoach([*thiet_ke.theo_lan_chay(tk), "PHAN_BO_DOT3"])
    return doc_csv(khung.duong("thiet_ke.csv")), vien


def test_doi_thiet_ke_loi_code_khi_chua_don_vi_c_nao_chay(khung, monkeypatch):
    tk, vien = _thiet_ke_cu(khung)
    khung._danh_dau("T001", XONG, 1)
    monkeypatch.setattr(chay, "ung_vien_tiem", lambda k: pytest.fail("chạy tiếp không được chọn lại viện"))
    moi = chay.lap_thiet_ke(khung, False, None, None)
    code = [d for d in moi if d["nhom_loi"] == "code"]
    assert [d for d in moi if d["nhom_loi"] != "code"] == [d for d in tk if d["nhom_loi"] != "code"]       # T không đổi
    assert [(d["lan_chay"], d["loai_loi"], d["cuong_do"], d["vien"]) for d in code] == [
        ("C01", "can_nang_pound", "chi_code", ""), ("C02", "can_nang_pound", "code_va_du_lieu", vien[1]),
        ("C03", "dao_nhan_ra_vien", "chi_code", ""), ("C04", "dao_nhan_ra_vien", "code_va_du_lieu", vien[3])]
    assert doc_csv(khung.duong("thiet_ke.csv")) == moi and doc_csv(khung.duong("thiet_ke_truoc_doi_loi_code.csv")) == tk
    kh = doc_json(khung.duong("tien_do.json"))["ke_hoach"]
    assert kh[-5:] == ["C01", "C02", "C03", "C04", "PHAN_BO_DOT3"] and "C05" not in kh
    assert doc_json(khung.duong("tham_so_thiet_ke.json"))["doi_loi_code"]["sau"] == 4
    assert "Đổi thiết kế lỗi code TRƯỚC" in open(khung.duong("nhat_ky.md")).read()
    assert chay.lap_thiet_ke(khung, False, None, None) == moi                                      # chạy lại: không đổi nữa


@pytest.mark.parametrize("dau_vet", ["trang_thai", "dong_csv"])
def test_khong_doi_thiet_ke_khi_don_vi_c_da_chay(khung, dau_vet):
    tk, _ = _thiet_ke_cu(khung)
    if dau_vet == "trang_thai":
        khung._danh_dau("C01", "THAT_BAI", 1)
    else:                                                                      # đơn vị dở: chỉ có dòng nền "C01n"
        ghi_csv(khung.duong("E1_lan_chay.csv"), [{"don_vi": "C01", "lan_chay": "C01n"}])
    assert chay.lap_thiet_ke(khung, False, None, None) == tk
    assert not os.path.exists(khung.duong("thiet_ke_truoc_doi_loi_code.csv"))


def test_loi_code_lot_thi_dem_ca_bang(khung, monkeypatch):
    _gia_lap_code(monkeypatch, [], {"ai_ready_encounters": 900, "standardized_patients": 900})
    d = chay.chay_loi_code(MtGia(), khung, "C07", _luot_code("dao_nhan_ra_vien", "chi_code"), {"sach": True})["E1_luot_thu.csv"][0]
    assert (d["ket_qua"], d["cong_bat"], d["so_dong_lot_ai"], d["da_resolved"]) == ("LOT", "none", 900, "")


def test_loi_code_hong_giua_chung_thi_lan_sau_lam_lai_nen(khung, monkeypatch):
    _gia_lap_code(monkeypatch, [], {})
    mt, nen = MtGia(), {"sach": True}

    def hong(ghi_chu):
        raise RuntimeError("Spark chết")

    monkeypatch.setattr(mt, "chay", hong)
    with pytest.raises(RuntimeError):
        chay.chay_loi_code(mt, khung, "C01", _luot_code("can_nang_pound", "chi_code"), nen)
    assert nen["sach"] is False and "PIPELINE_LOI_GIA_LAP" not in os.environ


def _chuan_bi_thiet_ke(khung, monkeypatch, cac_vien):
    nhom = {v: g for v, g in zip(cac_vien, ("nho", "vua", "lon") * 20)}
    monkeypatch.setattr(chay, "ung_vien_tiem", lambda k: (list(cac_vien), nhom, "thử"))
    monkeypatch.setattr(chay, "nguong_can_nang", lambda: NGUONG)


def test_thu_nhanh_du_moi_loai_moi_muc_ke_ca_khi_2_vien(khung, monkeypatch):
    _chuan_bi_thiet_ke(khung, monkeypatch, ["146", "157"])
    tk = chay.lap_thiet_ke(khung, True, None, None)
    t = [d for d in tk if d["nhom_loi"] != "code"]
    assert len(t) == len({(d["loai_loi"], d["cuong_do"]) for d in t}) == 3 + 6 + 2
    assert len([d for d in tk if d["nhom_loi"] == "code"]) == 4 and {d["vien"] for d in t} == {"146", "157"}
    assert all(len({d["vien"] for d in ds}) == len(ds) for ma, ds in thiet_ke.theo_lan_chay(tk).items() if ma[0] == "T")


def test_chay_tiep_dung_lai_thiet_ke_va_mo_rong_giu_luot_cu(khung, monkeypatch):
    _chuan_bi_thiet_ke(khung, monkeypatch, [str(100 + i) for i in range(20)])
    lan_1 = chay.lap_thiet_ke(khung, False, None, None)
    cu = doc_csv(khung.duong("thiet_ke.csv"))
    assert len(cu) == len(lan_1) == 174                                         # 170 lượt dữ liệu + 4 lỗi code
    monkeypatch.setattr(chay, "ung_vien_tiem", lambda k: pytest.fail("chạy tiếp không được chọn lại viện"))
    assert chay.lap_thiet_ke(khung, False, None, None) == cu
    _chuan_bi_thiet_ke(khung, monkeypatch, [str(100 + i) for i in range(20)])
    moi = chay.lap_thiet_ke(khung, False, 12, None)
    assert moi[:174] == cu and doc_json(khung.duong("tham_so_thiet_ke.json"))["so_vien"] == 12


def test_uoc_tinh_qua_6_gio_thi_con_6_vien(khung, monkeypatch):
    _chuan_bi_thiet_ke(khung, monkeypatch, [str(100 + i) for i in range(20)])
    monkeypatch.setattr(chay, "thoi_gian_hieu_chinh", lambda k: {"t_day_du": 450.0, "t_tang_dan": None})     # tăng dần THAT_BAI
    tk = chay.lap_thiet_ke(khung, False, None, None)
    assert len({d["vien"] for d in tk if d["vien"]}) == 6 and "tự giảm còn 6 viện" in open(khung.duong("nhat_ky.md")).read()


def test_tham_chieu_that_bai_lan_truoc_thi_lam_lai(tmp_path, monkeypatch):
    k = Khung("E1", str(tmp_path))
    k._danh_dau("HC_day_du", "THAT_BAI", 1)
    goi = []
    monkeypatch.setattr(chay, "chay_tham_chieu", lambda mt: goi.append(1) or (_ for _ in ()).throw(RuntimeError("vẫn hỏng")))
    with contextlib.suppress(SystemExit):
        chay.hieu_chinh(None, k, True)
    assert len(goi) == 2


# ----- phân tích -----

def _luot(ma, loai, nhom, ket_qua, cd="", vien="146", nhom_vien="lon", cong="gate2", n=1000, so=5, mo_ta="", ct="", lot=None):
    return {"don_vi": ma, "lan_chay": ma, "run_id": "r", "loai_loi": loai, "nhom_loi": nhom, "cuong_do": cd, "seed": 42, "vien": vien,
            "nhom_vien": nhom_vien, "bang_bi_tiem": "b", "lo": "" if nhom == "code" else f"hospital_{vien}/2026-01-05_20-00-00",
            "so_dong_lo": n, "so_o_sua": so, "ket_qua": ket_qua, "cong_bat": "none" if ket_qua == "LOT" else cong,
            "cac_cong": "" if ket_qua == "LOT" else cong, "error_type": "", "dung_lo": ket_qua != "LOT", "bang_ai_bi_anh_huong": "",
            "anh_huong_dung": ket_qua != "LOT", "so_dong_lot_ai": (0 if ket_qua == "CHAN" else n) if lot is None else lot,
            "da_resolved": True if nhom == "code" and ket_qua != "LOT" else "", "thoi_gian_chay_s": 1, "mo_ta": mo_ta,
            "chi_tiet_vi_pham": ct}


def ket_qua_gia(thu_muc) -> None:
    """Thư mục kết quả E1 nhỏ: T001, T002, C01 XONG; T003 THAT_BAI; T004 chưa chạy."""
    p = lambda t: os.path.join(str(thu_muc), t)                               # noqa: E731
    ds = [_luot("T001", "doi_ten", "cau_truc", "CHAN", cong="gate1"),
          _luot("T001", "nhip_tim_500", "gia_tri", "CANH_BAO", "duoi", "157", so=5, ct="x"),
          _luot("T001", "thieu_can_nang", "gia_tri", "CANH_BAO", "vua", "73", "nho", n=4, so=3, mo_ta="xóa 3 ô cân nặng, tổng trống 4/4"),
          _luot("T002", "nhip_tim_500", "gia_tri", "CHAN", "vua"),
          _luot("T002", "glucose_mmol", "don_vi", "LOT", vien="157", mo_ta="Đã đổi 9 kết quả glucose sang mmol/L (4 bệnh nhân)", lot=0),
          _luot("C01", "dao_nhan_ra_vien", "code", "LOT", "chi_code", "", "", n=95, so="")]
    ghi_csv(p("E1_luot_thu.csv"), ds + [_luot("T003", "xoa_cot", "cau_truc", "LOT")])                # dòng sót của đơn vị THAT_BAI
    tk = [{"lan_chay": d["lan_chay"], "loai_loi": d["loai_loi"], "nhom_loi": d["nhom_loi"], "vien": d["vien"]} for d in ds]
    tk += [{"lan_chay": "T003", "loai_loi": "xoa_cot", "nhom_loi": "cau_truc", "vien": "1"},
           {"lan_chay": "T004", "loai_loi": "xoa_cot", "nhom_loi": "cau_truc", "vien": "2"},
           {"lan_chay": "T005", "loai_loi": "chay_sach", "nhom_loi": "sach", "vien": ""}]
    ghi_csv(p("thiet_ke.csv"), tk)
    lan = [{"don_vi": m, "lan_chay": m, "run_id": "r", "loai": "tiem", "so_luot_tiem": 3, "so_lo_sach_da_kiem": 3,
            "so_lo_sach_bi_chan": a, "so_lo_sach_bi_canh_bao": b, "so_lo_bi_keo_theo": 1, "thoi_gian_s": 5, "trang_thai_run": "PARTIAL",
            "ai_ready": "{}"} for m, a, b in (("T001", 1, 0), ("T002", 1, 1))]
    ghi_csv(p("E1_lan_chay.csv"), lan)
    ghi_csv(p("E1_hieu_chinh.csv"), [{**lan[0], "don_vi": "HC_day_du", "lan_chay": "HC_day_du", "loai": "tham_chieu",
                                      "so_lo_sach_bi_chan": 0}])
    lo = [{"don_vi": "HC_day_du", "loai_bang": t, "lo": f"hospital_{v}/2026-01-05_20-00-00", "so_dong": 6, "checksum": "x"}
          for v in ("146", "157") for t in ("patient", "lab")]
    ghi_csv(p("lo_tham_chieu.csv"), lo)
    ghi_csv(p("lo_loi_tu_nhien.csv"), [{**lo[3], "muc": "CANH_BAO", "vi_pham": "x"}])
    oan = lambda m, l, t, s: {"don_vi": m, "lan_chay": m, "run_id": "r", "loai_bang": l["loai_bang"], "lo": l["lo"], "error_type": t,   # noqa: E731,E741
                              "severity": s, "cot": "c", "details": ""}
    ghi_csv(p("E1_lo_sach_bi_bao.csv"), [oan("T001", lo[0], "DISTRIBUTION_INCONSISTENCY", "BREAKING"),
                                         oan("T002", lo[0], "DISTRIBUTION_INCONSISTENCY", "BREAKING"),
                                         oan("T002", lo[1], "COMPLETENESS", "WARNING")])
    vp = lambda m, l, t, s: {"don_vi": m, "lan_chay": m, "run_id": "r", "id": 1, "error_type": t, "severity": s, "bang": "b", "lo": l}   # noqa: E731,E741
    ghi_csv(p("E1_vi_pham.csv"), [vp("T001", ds[0]["lo"], "SCHEMA_COLUMN_RENAMED", "BREAKING"),
                                  vp("T001", ds[1]["lo"], "PLAUSIBILITY", "WARNING"), vp("T001", ds[2]["lo"], "COMPLETENESS", "WARNING"),
                                  vp("T002", ds[3]["lo"], "PLAUSIBILITY", "BREAKING")])
    ghi_json(p("tham_so_thiet_ke.json"), {"nguong": NGUONG, "seeds": [42]})
    ghi_json(p("tien_do.json"), {"tn": "E1", "ke_hoach": ["T001", "T002", "T003", "T004", "C01"], "don_vi": {
        **{m: {"trang_thai": XONG, "giay": 1} for m in ("HC_day_du", "T001", "T002", "C01")},
        "T003": {"trang_thai": "THAT_BAI", "giay": 1}}})


def test_phan_tich_tren_csv_mot_phan(tmp_path):
    ket_qua_gia(tmp_path)
    kq = phan_tich.phan_tich(str(tmp_path), False)
    assert kq["so_luot"] == {"thiet_ke": 8, "bi_loai_that_bai": 1, "chua_chay": 1, "lan_that_bai": ["T003"]}
    tc = kq["toan_cuc"]["du_lieu__chan"]
    assert (tc["tp"], tc["fn"], tc["fp"], tc["tn"]) == (2, 3, 2, 4) and tc["recall"] == 0.4 and tc["precision"] == 0.5
    assert (kq["toan_cuc"]["du_lieu_va_code__chan_hoac_canh_bao"]["tp"], kq["toan_cuc"]["du_lieu_va_code__chan"]["fn"]) == (4, 4)
    # một lô bị chặn oan ở hai lần chạy: theo lô chỉ tính một, mẫu số bỏ lô bất thường tự nhiên
    assert (kq["fpr"]["theo_lo_chan"]["so"], kq["fpr"]["theo_lo_chan"]["tren"]) == (1, 3)
    assert kq["fpr"]["theo_lo_chan_hoac_canh_bao"]["so"] == 2 and kq["fpr"]["lan_x_lo_chan"]["tren"] == 6
    assert kq["khong_ke_duoi"]["gia_tri"]["n"] == 2 and kq["khong_ke_duoi"]["gia_tri"]["recall"] == 0.5
    assert kq["contam"] == {"tong": 1000 + 4 + 95, "du_lieu": 1004, "luot_khong_chan": 4, "luot_khong_chan_nhung_0_dong": 1}
    ca = {(d["loai_loi"], d["ket_qua"]): d["nguyen_nhan"] for d in doc_csv(str(tmp_path / "E1_ca_khong_chan.csv"))}
    assert ca[("nhip_tim_500", "CANH_BAO")].startswith("dưới ngưỡng %")
    assert ca[("thieu_can_nang", "CANH_BAO")].startswith("chưa đủ 5 dòng lỗi: 4/4")
    assert "4 bệnh nhân có glucose" in ca[("glucose_mmol", "LOT")]
    assert "từ 200 dòng" in ca[("dao_nhan_ra_vien", "LOT")]
    bao_cao = (tmp_path / "BAO_CAO_E1.md").read_text()
    assert "không độc lập" in bao_cao and "CHƯA RÕ" not in bao_cao
    assert (tmp_path / "E1_recall_theo_loai.png").exists() and (tmp_path / "E1_recall_theo_cuong_do.png").exists()


def test_phan_tich_khi_moi_co_hieu_chinh_hoac_chua_co_gi(tmp_path):
    ghi_json(str(tmp_path / "tien_do.json"), {"tn": "E1", "ke_hoach": ["T001"], "don_vi": {}})
    assert phan_tich.phan_tich(str(tmp_path), True)["so_lo"] == 0
    assert "Chưa có lượt" in (tmp_path / "BAO_CAO_E1.md").read_text()


def test_nguyen_nhan_gate3():
    d = _luot("T1", "can_nang_pound_nguon", "don_vi", "CANH_BAO", cong="gate3",
              ct="Lô x: trung vị 'weight_kg' theo bệnh nhân = 180, toàn hệ thống = 80 (lệch 2.2 lần, 12 bệnh nhân)")
    assert phan_tich.nguyen_nhan(d, NGUONG).startswith("lệch < 3 lần") and "2.2 lần" in phan_tich.nguyen_nhan(d, NGUONG)
    lot = {**d, "ket_qua": "LOT", "chi_tiet_vi_pham": "", "mo_ta": "cân nặng x2.2 cho 12/12 dòng (12 bệnh nhân)"}
    assert phan_tich.nguyen_nhan(lot, NGUONG).startswith("lệch < 2 lần")
    assert "CHƯA RÕ" in phan_tich.nguyen_nhan(_luot("T1", "nhip_tim_500", "gia_tri", "LOT", "xa", n=100, so=10), NGUONG)

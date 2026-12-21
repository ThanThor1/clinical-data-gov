import importlib
import json
import threading
from types import SimpleNamespace

import pytest

from experiments.e56 import do_buoc
from experiments.e56.do_buoc import ANH_XA, BUOC, DoDac, DongHo


class GioGia:
    """Đồng hồ giả: chỉ chạy khi gọi troi()."""

    def __init__(self):
        self.t = 100.0

    def __call__(self):
        return self.t

    def troi(self, giay):
        self.t += giay


def test_dong_ho_doc_quyen_khi_long_nhau():
    gio = GioGia()
    dh = DongHo(gio)
    dh.bat_dau()
    gio.troi(1)
    with dh.do("gate12"):
        gio.troi(2)
        with dh.do("provenance"):
            gio.troi(4)
            with dh.do("gate12"):                    # cùng bước mở lại ở trong
                gio.troi(8)
        gio.troi(16)
    gio.troi(32)
    dh.ket_thuc()
    assert dict(dh.giay) == {"khac": 33, "gate12": 26, "provenance": 4}
    assert dh.tong == 63 == sum(dh.giay.values()) and dh.so_lan["gate12"] == 2


def test_dong_ho_ngoai_le_van_dong_buoc_va_tong_khop():
    gio = GioGia()
    dh = DongHo(gio)
    dh.bat_dau()
    with pytest.raises(ValueError):
        with dh.do("lineage"):
            gio.troi(3)
            with dh.do("provenance"):
                gio.troi(5)
                raise ValueError
    assert dh.buoc() == "khac"
    gio.troi(1)
    dh.ket_thuc()
    assert dict(dh.giay) == {"lineage": 3, "provenance": 5, "khac": 1} and dh.tong == 9
    assert not dh.dang_do()


def test_luong_khac_khong_lam_lech_ngan_xep():
    dh = DongHo()
    do = DoDac()
    do.dong_ho = dh
    dh.bat_dau()
    ham, thay = do._boc(lambda: dh.buoc(), "gate3", ()), []
    t = threading.Thread(target=lambda: thay.append(ham()))
    t.start()
    t.join()
    assert thay == ["khac"] and ham() == "gate3" and dh.so_lan["gate3"] == 1


def _phan_hoi(gui: bytes, nhan: dict, ma=200):
    nd = json.dumps(nhan).encode()
    return SimpleNamespace(status_code=ma, content=nd, request=SimpleNamespace(content=gui), json=lambda: nhan)


def test_loi_goi_api_ghi_dung_buoc_va_dem_byte():
    gio = GioGia()
    do = DoDac(gio)

    def gui_gia(duong_dan, than, db_path):
        gio.troi(2)
        if than == "hong":
            raise OSError
        return _phan_hoi(b"12345", {"ket_qua": 1})

    gui = do._boc_gui(gui_gia)
    gui("/gates/check", {}, None)                    # ngoài lần chạy: không ghi
    do.dong_ho.bat_dau()
    with do.dong_ho.do("gate12"):
        gio.troi(1)
        gui("/gates/check", {}, None)
        gui("/gates/check", {}, None)
        with pytest.raises(OSError):
            gui("/gates/check", "hong", None)
    gui("/catalog/register", {}, None)
    gio.troi(3)
    do.dong_ho.ket_thuc()
    o = do.api[("gate12", "gates.check")]
    assert (o["so_loi_goi"], o["giay"], o["byte_gui"], o["so_loi"]) == (3, 6, 10, 1)
    t = do.tom_tat()
    assert (t["tong_giay"], t["t_gov_giay"], t["t_proc_giay"], t["so_loi_goi_api"]) == (12, 8, 4, 4)
    assert t["qt_pipeline_duoi_giay"] == 1           # gate12: 7 giây, 6 giây trong API
    dong = {d["buoc"]: d for d in do.dong_buoc()}
    assert set(dong) == set(BUOC) and sum(d["giay"] for d in dong.values()) == t["tong_giay"]
    assert dong["khac"]["giay_trong_api"] == 2 and dong["khac"]["giay_ngoai_api"] == 3
    assert all(d["giay_ngoai_api"] >= 0 for d in dong.values())


def test_can_tren_gom_buoc_lan():
    gio = GioGia()
    do = DoDac(gio)
    do.dong_ho.bat_dau()
    for buoc, giay in (("ho_so", 1), ("ho_so_std", 10), ("ho_so_ai", 100), ("chuan_hoa", 1000)):
        with do.dong_ho.do(buoc):
            gio.troi(giay)
    do.dong_ho.ket_thuc()
    t = do.tom_tat()
    assert (t["qt_pipeline_duoi_giay"], t["qt_pipeline_tren_giay"], t["tong_giay"]) == (1, 111, 1111)


def test_anh_xa_khop_ma_nguon_va_go_bo_tra_lai_nguyen():
    goc = {(m, t): getattr(importlib.import_module(m), t) for m, t, *_ in ANH_XA}
    assert {b for _, _, b, _ in ANH_XA} <= set(BUOC)
    assert {x for *_, g in ANH_XA for x in g} <= set(BUOC)
    with DoDac():
        assert all(getattr(importlib.import_module(m), t) is not f for (m, t), f in goc.items())
    assert all(getattr(importlib.import_module(m), t) is f for (m, t), f in goc.items())


def test_cai_dat_loi_giua_chung_thi_go_sach(monkeypatch):
    from pipeline import standardize

    goc = standardize.ban_gui_moi_nhat
    monkeypatch.setattr(do_buoc, "ANH_XA", [ANH_XA[0], ("pipeline.standardize", "ham_da_doi_ten", "gate12", ())])
    with pytest.raises(AttributeError):
        DoDac().cai_dat()
    assert standardize.ban_gui_moi_nhat is goc


def test_chay_qua_ma_that_voi_api_gia(monkeypatch):
    """Đi qua hàm thật của pipeline / governance_client (không Spark): bước lồng nhau tách đúng, tổng khớp."""
    from governance_client import hop_dong, ho_so, ket_noi
    from pipeline import run_pipeline, standardize

    gio = GioGia()

    def gui(duong_dan, than, db_path=None):
        gio.troi({"/provenance/start_run": 1, "/gates/check": 10, "/provenance/record_batch": 100,
                  "/violations/update_affected_ai_tables": 1000}.get(duong_dan, 0))
        kq = {"/gates/check": [True, []], "/schema/latest": [1, None], "/contracts/all": [], "/provenance/start_run": "r1",
              "/provenance/record_batch": 7}.get(duong_dan)
        return _phan_hoi(b"{}", {"ket_qua": kq})

    def std_gia(*_):
        with_f = standardize.FileGui("146", "d1", "patient", "/x/patient.csv", ("a",), "c" * 64)
        assert standardize.kiem_tra_lo(with_f, {"so_dong": 1}, da_nhan={}) == (True, 7)
        standardize.profile_spark(None)
        gio.troi(5)
        return {}

    monkeypatch.setattr(ket_noi, "_gui", gui)
    monkeypatch.setattr(standardize, "profile_spark", lambda *_: gio.troi(50))
    monkeypatch.setattr(standardize, "_kiem_tra_cac_lo", std_gia)
    monkeypatch.setattr(run_pipeline, "buoc_standardize", lambda *_: standardize._kiem_tra_cac_lo())
    monkeypatch.setattr(run_pipeline, "buoc_ai_ready", lambda *_: {})
    monkeypatch.setattr(run_pipeline, "buoc_hoan_tat", lambda run_id, *_: run_pipeline.update_affected_ai_tables([run_id]))
    hop_dong.lam_moi()
    with DoDac(gio) as do:
        run_pipeline.chay_mot_lan(None)
    hop_dong.lam_moi()
    giay = {d["buoc"]: d["giay"] for d in do.dong_buoc() if d["giay"]}
    assert giay == {"gate12": 25, "provenance": 101, "ho_so_std": 50, "lineage": 1000}
    assert do.tom_tat()["tong_giay"] == 1176 and do.tom_tat()["t_gov_giay"] == 1121
    assert {b for b, tt in do.api if tt == "provenance.record_batch"} == {"provenance"}
    assert ho_so.profile_spark is not None


def test_ho_so_trong_buoc_lap_ho_so_khong_bi_tach():
    do = DoDac(GioGia())
    ham = do._boc(lambda: do.dong_ho.buoc(), "ho_so_std", ("ho_so", "so_lech"))
    do.dong_ho.bat_dau()
    assert ham() == "ho_so_std"
    for b in ("ho_so", "so_lech"):
        with do.dong_ho.do(b):
            assert ham() == b


def test_thieu_bang_ai_ready_chi_duoc_phep_khi_noi_ro(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace

    monkeypatch.setattr(do_buoc, "DoDac", lambda: nullcontext("do"))
    mt = SimpleNamespace(spark=lambda: None, chay=lambda g: {"ai_gold": {"encounters": 1, "vitals": 2, "labs": None}})
    with pytest.raises(RuntimeError, match="labs"):
        do_buoc.chay_co_do(mt, "x1")
    assert do_buoc.chay_co_do(mt, "x5", cho_phep_chan=True)[0]["bang_ai_khong_ghi"] == ["ai_ready_labs"]

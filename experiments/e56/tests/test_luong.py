"""Trình tự của E5 và của một mức td* với môi trường giả (không Spark, không dịch vụ)."""

import os
from types import SimpleNamespace

import pytest

import lake
from experiments.chung.khung import Khung, doc_csv
from experiments.e56 import chay_e5, do_buoc, mot_muc


class MtGia:
    """Ghi lại các việc được gọi; `loi` = {mã lần chạy: số lần lỗi còn lại}."""
    viec: list = []

    def __init__(self, ten, che_do="pg", **k):
        self.ten = ten

    def __getattr__(self, ten):
        def ham(*a, **k):
            MtGia.viec.append((ten, *a) if ten in ("gui_lai_hop_le",) else ten)
            return {"chuan_bi": False, "khoi_phuc": []}.get(ten)
        return ham


@pytest.fixture
def e5(monkeypatch):
    MtGia.viec = []
    hong = {}

    def do(mt, ma, loai, vien=""):
        MtGia.viec.append(f"DO {ma}")
        if hong.get(ma, 0) > 0:
            hong[ma] -= 1
            raise RuntimeError("hỏng")
        return {"E5_lan_chay.csv": [{"lan_chay": ma, "loai": loai, "vien": vien}]}

    monkeypatch.setattr(chay_e5, "MoiTruong", MtGia)
    monkeypatch.setattr(chay_e5, "do_mot_lan", do)
    monkeypatch.setattr(chay_e5, "chon_vien", lambda: "146")
    monkeypatch.setattr(do_buoc, "chay_co_do", lambda *a: MtGia.viec.append("LAM NONG"))
    return hong


def _truoc(viec, moc):
    """Việc ngay trước `moc`."""
    return viec[viec.index(moc) - 1]


def test_e5_trinh_tu_va_lam_moi_truoc_moi_lan_day_du(e5, tmp_path):
    k = Khung("E5", str(tmp_path))
    chay_e5.chay(k, False)
    v = MtGia.viec
    assert [x for x in v if str(x).startswith(("DO", "LAM"))] == [f"DO {m}" for m in ("KD", "F1", "F2", "F3", "T1", "T2", "T3")]
    assert all(_truoc(v, f"DO {m}") == "lam_moi_dau_ra" for m in ("KD", "F1", "F2", "F3"))
    gui = [_truoc(v, f"DO T{i}") for i in (1, 2, 3)]
    assert all(g[:2] == ("gui_lai_hop_le", "146") for g in gui) and len({g[2] for g in gui}) == 3
    assert v[-1] == "ket_thuc" and v.count("lam_moi_dau_ra") == 4
    assert [d["vien"] for d in doc_csv(k.duong("E5_lan_chay.csv"))] == [""] * 4 + ["146"] * 3


def test_e5_chay_tiep_lam_nong_mot_lan_va_thu_lai_doi_seed(e5, tmp_path):
    k = Khung("E5", str(tmp_path))
    for ma in ("KD", "F1", "F2", "F3", "T1"):
        k.chay_don_vi(ma, lambda: None)
    e5["T2"] = 1
    chay_e5.chay(Khung("E5", str(tmp_path)), False)
    v = MtGia.viec
    assert v.count("LAM NONG") == 1 and _truoc(v, "LAM NONG") == "lam_moi_dau_ra"
    assert [x for x in v if str(x).startswith("DO")] == ["DO T2", "DO T2", "DO T3"]
    seed = [x[2] for x in v if x[0] == "gui_lai_hop_le"]
    assert len(seed) == len(set(seed)) == 3
    assert Khung("E5", str(tmp_path)).tom_tat_tien_do()["that_bai"] == 0


@pytest.fixture
def td(tmp_path, monkeypatch):
    """Kho cục bộ 3 viện, mỗi viện 3 đợt; chay_co_do chỉ chụp lại những gì đang có trong raw."""
    for v in ("73", "146", "459"):
        for gio in ("08", "14", "20"):
            d = tmp_path / "kho" / "raw" / f"hospital_{v}" / f"2026-01-05_{gio}-00-00"
            d.mkdir(parents=True)
            (d / "patient.csv").write_text("a\n1\n")
    viec = []
    mt = SimpleNamespace(
        ten="e6_td", kho=str(tmp_path / "kho"), raw=str(tmp_path / "kho" / "raw"), viec=viec,
        tien_trinh_api=SimpleNamespace(pid=None), chuan_bi=lambda v: viec.append("chuan_bi") or False,
        lam_moi_dau_ra=lambda: viec.append(("lam_moi", len(lake.walk_files(mt.raw)))),
        spark=lambda: SimpleNamespace(sparkContext=SimpleNamespace(defaultParallelism=4)), trang_thai_run=lambda r: "SUCCESS")
    truoc = [set()]

    def chay_co_do(mt, ghi_chu):
        nay = set(lake.walk_files(mt.raw))
        viec.append(("chay", len(nay)))
        doi = sorted({t.split("/")[0][len("hospital_"):] for t in nay ^ truoc[0]})
        truoc[0] = nay
        if ghi_chu in mt_hong:
            raise RuntimeError("hỏng")
        do = do_buoc.DoDac()
        do.dong_ho.bat_dau()
        do.dong_ho.ket_thuc()
        return {"run_id": "r", "standardize": {"dung_lai": doi}}, do

    mt_hong = []
    mt.hong = mt_hong
    monkeypatch.setattr(do_buoc, "chay_co_do", chay_co_do)
    monkeypatch.setattr(do_buoc, "thong_ke_lo", lambda r: {"so_vien": 3, "so_lo": 9, "so_lo_bi_chan": 0, "so_dong_raw": 9})
    from governance_client import provenance

    monkeypatch.setattr(provenance, "get_batches", lambda r: [
        {"batch": f"hospital_{v}/2026-01-05_{g}-00-00", "row_count": 1} for v in ("73", "146", "459") for g in ("08", "14", "20")])
    return mt


def test_td_dang_ky_du_roi_moi_cat(td):
    kq = mot_muc.do_muc(td, mot_muc.doc_muc("td100"), 1, False)["lan_chay"]
    assert td.viec == ["chuan_bi", ("lam_moi", 9), ("chay", 6), ("chay", 9)]
    assert (kq["so_vien_co_dot_moi"], kq["so_vien_dung_lai"], kq["so_dong_moi"], kq["byte_moi"]) == (3, 3, 3, 12)
    td.viec.clear()
    kq1 = mot_muc.do_muc(td, mot_muc.doc_muc("td1"), 1, False)["lan_chay"]
    assert td.viec[1:] == [("lam_moi", 9), ("chay", 8), ("chay", 9)] and kq1["so_vien_co_dot_moi"] == 1
    assert list(kq) == list(kq1) and kq1["jvm"] == "nong" and kq1["ram_tong_mb"] > 0


def test_td_loi_giua_chung_van_tra_dot3_va_lan_sau_tra_truoc_tien(td):
    td.hong.append("E6 td100 lần 1: chưa có đợt 3 của 3 viện, không tính giờ")
    with pytest.raises(RuntimeError):
        mot_muc.do_muc(td, mot_muc.doc_muc("td100"), 1, False)
    assert len(lake.walk_files(td.raw)) == 9
    from experiments.e56.cat_dot3 import CatDot3

    CatDot3(td.raw, lake.join(td.kho, "_cat_dot3")).cat(["73"])                  # như bị kill -9 lúc đang cất
    td.hong.clear()
    td.viec.clear()
    mot_muc.do_muc(td, mot_muc.doc_muc("td_day_du"), 1, False)
    assert td.viec == ["chuan_bi", ("lam_moi", 9), ("chay", 9), ("lam_moi", 9), ("chay", 9)]


def test_x_lam_moi_neu_dung_tiep_va_cung_cot_voi_td(td, monkeypatch):
    kq = mot_muc.do_muc(td, mot_muc.doc_muc("x1"), 2, False)
    assert td.viec == ["chuan_bi", ("lam_moi", 9), ("chay", 9)] and kq["lan_chay"]["so_vien_co_dot_moi"] == ""
    td.viec.clear()
    td.chuan_bi = lambda v: td.viec.append("chuan_bi") or True
    kq2 = mot_muc.do_muc(td, mot_muc.doc_muc("td1"), 1, False)
    assert td.viec == ["chuan_bi", ("chay", 8), ("chay", 9)]                     # vừa dựng mới: DB đã sạch, đã đăng ký
    assert list(kq["lan_chay"]) == list(kq2["lan_chay"]) and os.path.isdir(td.raw)

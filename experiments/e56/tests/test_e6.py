import os
import signal
import subprocess
import sys
import time

import psutil
import pytest

import lake
from experiments.chung import duong_dan as dd
from experiments.chung.khung import Khung, doc_csv
from experiments.e56 import chay_e6, mot_muc
from experiments.e56.cat_dot3 import CatDot3
from experiments.e56.mot_muc import chon_vien_td, doc_muc, so_vien_td


# ----- mức -----

def test_doc_muc():
    assert (doc_muc("x5").he_so, doc_muc("x5").moi_truong, os.path.basename(doc_muc("x5").staging)) == (5, "e6_x5", "staging_x5")
    assert doc_muc("x1").staging is None and doc_muc("td10").staging is None and doc_muc("td10").moi_truong == "e6_td"
    c = doc_muc("core4")
    assert (c.moi_truong, c.staging, c.spark_master, c.he_so) == ("e6_x1", None, "local[4]", 1)     # dữ liệu gốc, không nhân bản
    assert doc_muc("core2", True).moi_truong == "nhanh_e6_x1" and doc_muc("x5").spark_master is None
    assert (doc_muc("v372").he_so, doc_muc("v744").he_so) == (2, 4)
    for sai in ("x0", "v200", "v186", "td101", "cor4", "x", "e1", "../x5"):
        with pytest.raises(ValueError):
            doc_muc(sai)


def test_loc_muc():
    cac, bo = chay_e6.loc_muc(None, 4)
    assert [m.ten for m in cac] == ["core1", "core2", "core4"]
    assert len(bo) == 1 and "core6" in bo[0]
    mac_dinh = chay_e6.loc_muc(None, 12)[0]
    assert [d for m in mac_dinh for d in chay_e6.don_vi(m)] == [f"core{n}_{i}" for n in (1, 2, 4, 6) for i in (1, 2)]
    assert {m.moi_truong for m in mac_dinh} == {"e6_x1"} and {m.staging for m in mac_dinh} == {None}
    assert [m.ten for m in chay_e6.loc_muc(["core2", "x10", " x1", "x1"], 12)[0]] == ["x1", "x10", "core2"]
    nhanh = chay_e6.loc_muc(None, 12, True)[0]
    assert [m.ten for m in nhanh] == ["core1", "core2", "core4", "core6"] and [chay_e6.don_vi(m) for m in nhanh][-1] == ["core6_1"]
    td = chay_e6.loc_muc(["td1"], 12)[0]
    assert [m.ten for m in td] == ["td_day_du", "td1"]                                  # tùy chọn vẫn chạy được
    assert len(chay_e6.don_vi(doc_muc("td50"))) == 3 and len(chay_e6.don_vi(doc_muc("x5"))) == 2


def test_chon_vien_td_long_nhau_c2012_cuoi():
    vien = [str(i) for i in range(100, 286)] + ["c2012"]
    assert [so_vien_td(p, 187) for p in (1, 10, 50, 100)] == [1, 19, 94, 187] and so_vien_td(10, 3) == 1
    tap = [chon_vien_td(vien, p) for p in (1, 10, 50, 100)]
    assert all(set(a) < set(b) for a, b in zip(tap, tap[1:]))
    assert "c2012" not in tap[2] and tap[3][-1] == "c2012"
    assert chon_vien_td(list(reversed(vien)), 10) == tap[1]


# ----- cất / trả đợt 3 -----

DOT = "2026-01-05_20-00-00"


def _tao_raw(goc):
    for v in ("73", "146", "459"):
        for dot in ("2026-01-05_08-00-00", DOT):
            for t in ("patient.csv", "lab.csv"):
                d = goc / "raw" / f"hospital_{v}" / dot
                d.mkdir(parents=True, exist_ok=True)
                (d / t).write_text(f"{v} {dot} {t}")
    return CatDot3(str(goc / "raw"), str(goc / "_cat_dot3"))


def _anh(cat):
    return {t: open(os.path.join(cat.raw, t)).read() for t in lake.walk_files(cat.raw)}


def test_cat_roi_tra(tmp_path):
    cat = _tao_raw(tmp_path)
    goc = _anh(cat)
    assert sorted(cat.cac_vien_co_dot()) == ["146", "459", "73"]
    cat.cat(["73", "459"])
    assert cat.cac_vien_co_dot() == ["146"] and len(_anh(cat)) == len(goc) - 4
    cat.cat(["146"])
    assert cat.tra_het() == ["146", "459", "73"] and _anh(cat) == goc
    assert cat.tra_het() == [] and lake.walk_files(cat.noi_cat) == []


class _Chet(BaseException):
    pass


def test_kill_o_moi_diem_deu_tra_lai_du(tmp_path, monkeypatch):
    """Giết ở TỪNG thao tác ghi kho của cả vòng cất + trả (chép dở để lại tệp cụt); khởi động lại rồi tra_het -> raw nguyên vẹn."""
    that = {t: getattr(lake, t) for t in ("copy", "rmtree", "open")}
    diem = 0
    while True:
        goc_tm = tmp_path / str(diem)
        cat = _tao_raw(goc_tm)
        goc, con = _anh(cat), [diem]

        def boc(ten, con=con):
            def ham(*a, **k):
                if con[0] == 0:
                    if ten == "copy":
                        with that["open"](a[1], "w") as f:              # tệp chép dở
                            f.write("cụt")
                    elif ten == "rmtree" and os.path.isdir(a[0]):       # mới xóa được một phần
                        for t in lake.walk_files(a[0])[:1]:
                            os.remove(os.path.join(a[0], t))
                    con[0] -= 1
                    raise _Chet
                con[0] -= 1
                return that[ten](*a, **k)
            return ham

        with monkeypatch.context() as m:
            for t in that:
                m.setattr(lake, t, boc(t))
            try:
                cat.cat(["73", "146"])
                cat.tra_het()
                xong = True
            except _Chet:
                xong = False
        CatDot3(cat.raw, cat.noi_cat).tra_het()
        assert _anh(cat) == goc, f"mất dữ liệu khi chết ở thao tác thứ {diem}"
        if xong:
            break
        diem += 1
    assert diem > 15


# ----- đĩa -----

@pytest.fixture
def khung(tmp_path, monkeypatch):
    monkeypatch.setattr(dd, "LAM_VIEC", str(tmp_path / "lv"))
    for t in ("e6_x1", "e6_x5", "e6_td", "staging_x5", "staging_goc", "e1"):
        os.makedirs(tmp_path / "lv" / t)
    return Khung("E6", str(tmp_path / "kq"))


def test_thieu_dia_chi_xoa_moi_truong_da_xong(khung):
    cac = chay_e6.loc_muc(["x1", "x5", "core1", "td1"], 12)[0]
    khung.dat_ke_hoach([d for m in cac for d in chay_e6.don_vi(m)])
    for d in ("x1_1", "x1_2", "x5_1", "x5_2"):
        khung.chay_don_vi(d, lambda: None)
    x5, td = doc_muc("x5"), doc_muc("td1")
    assert [m.moi_truong for m in chay_e6.moi_truong_xoa_duoc(khung, cac, td)] == ["e6_x5"]       # x1 còn core1 cần
    da_xoa = []
    assert not chay_e6.du_dia(khung, td, cac, lambda: 5.0, lambda m: da_xoa.append(m.moi_truong))
    assert da_xoa == ["e6_x5"] and "BỎ QUA td1" in open(khung.duong("nhat_ky.md")).read()
    for d in ("core1_1", "core1_2"):
        khung.chay_don_vi(d, lambda: None)
    # Lần gọi sau chỉ yêu cầu td1: vẫn biết e6_x1 của lần trước đã xong; đủ chỗ thì dừng xóa
    trong = iter([5.0, 5.0, 25.0, 25.0])
    da_xoa.clear()
    assert chay_e6.du_dia(khung, td, [td], lambda: next(trong), lambda m: da_xoa.append(m.moi_truong)) and len(da_xoa) == 1
    assert x5.moi_truong not in [m.moi_truong for m in chay_e6.moi_truong_xoa_duoc(khung, cac, x5)]


def test_xoa_khong_dung_gi_ngoai_e6(khung, monkeypatch):
    lenh = []
    monkeypatch.setattr(subprocess, "run", lambda l, **k: lenh.append(l) or subprocess.CompletedProcess(l, 0, "", ""))
    chay_e6.xoa_moi_truong(doc_muc("x5"))
    assert lenh[0][-1] == "e6_x5" and sorted(os.listdir(dd.LAM_VIEC)) == ["e1", "e6_td", "e6_x1", "staging_goc"]
    chay_e6.xoa_moi_truong(doc_muc("x1"))
    assert os.path.isdir(os.path.join(dd.LAM_VIEC, "staging_goc"))
    for ten in ("e1", "e5", "staging_goc", "e6_", "nhanh_e1", "e6_x5/../e1"):
        assert not mot_muc.MAU_MOI_TRUONG.fullmatch(ten)
        with pytest.raises(SystemExit):
            mot_muc.main(["--viec", "xoa", "--moi-truong", ten])


# ----- tiến trình con -----

def _con_gia(khung, monkeypatch, ma_nguon, that=chay_e6.chay_lenh):
    monkeypatch.setattr(chay_e6, "chay_lenh", lambda lenh, log: that(
        [sys.executable, "-c", ma_nguon, lenh[lenh.index("--ket-qua") + 1]], log))


def test_con_tra_ket_qua_va_con_loi(khung, monkeypatch):
    _con_gia(khung, monkeypatch, "import sys,json; json.dump({'lan_chay': {'muc':'x1'}, 'buoc': [{'buoc':'ho_so'}]}, open(sys.argv[1],'w'))")
    m = doc_muc("x1")
    assert khung.chay_don_vi("x1_1", lambda: chay_e6.chay_con(khung, m, 1, False))
    assert doc_csv(khung.duong("E6_lan_chay.csv")) == [{"don_vi": "x1_1", "muc": "x1"}]
    _con_gia(khung, monkeypatch, "import os; print('hết RAM', flush=True); os.kill(os.getpid(), 9)")
    with pytest.raises(RuntimeError, match="mã -9.*hết RAM"):
        chay_e6.chay_con(khung, m, 1, False)                                     # tệp kết quả cũ không được dùng lại
    assert not khung.chay_don_vi("x1_2", lambda: chay_e6.chay_con(khung, m, 2, False))


def test_ctrl_c_o_cha_dung_ca_con_lan_chau(tmp_path, monkeypatch):
    con = ("import signal,subprocess,sys,time\n"
           "c = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
           "open(sys.argv[1], 'w').write(str(c.pid))\n"
           "signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))\n"
           "try: time.sleep(60)\nfinally: open(sys.argv[1] + '.don', 'w').write('da don')\n")
    tep = tmp_path / "pid"
    that = subprocess.Popen.wait
    dau = [True]

    def wait(self, timeout=None):
        if dau[0]:
            dau[0] = False
            han = time.time() + 20
            while not (tep.exists() and tep.read_text()) and time.time() < han:
                time.sleep(0.05)
            time.sleep(0.2)
            raise KeyboardInterrupt
        return that(self, timeout)

    monkeypatch.setattr(subprocess.Popen, "wait", wait)
    with pytest.raises(KeyboardInterrupt):
        chay_e6.chay_lenh([sys.executable, "-c", con, str(tep)], str(tmp_path / "log"))
    time.sleep(0.2)
    pid = int(tep.read_text())
    assert (tmp_path / "pid.don").read_text() == "da don"
    assert not psutil.pid_exists(pid) or psutil.Process(pid).status() == psutil.STATUS_ZOMBIE


def test_tin_hieu_dung_chi_ngat_mot_lan(monkeypatch):
    import threading

    monkeypatch.setattr(mot_muc, "_DANG_DON", threading.Event())
    with pytest.raises(SystemExit):
        mot_muc._nhan_tin_hieu(signal.SIGTERM, None)
    mot_muc._nhan_tin_hieu(signal.SIGTERM, None)                                 # đang dọn: không ngắt nữa


# ----- RAM -----

def test_ram_dinh_cua_tong_khong_phai_tong_cac_dinh():
    r = mot_muc.LayMauRam()
    r.ghi({"python": 100 << 20, "jvm": 900 << 20, "api": 10 << 20, "khac": 0})
    r.ghi({"python": 500 << 20, "jvm": 300 << 20, "api": 20 << 20, "khac": 0})
    assert r.mb() == {"ram_tong_mb": 1010, "ram_python_mb": 500, "ram_jvm_mb": 900, "ram_api_mb": 20, "ram_khac_mb": 0}


def test_lay_mau_ram_tien_trinh_that():
    con = subprocess.Popen([sys.executable, "-c", "import time; x = bytearray(60 << 20); time.sleep(30)"])
    try:
        with mot_muc.LayMauRam(con.pid, chu_ky=0.05) as r:
            time.sleep(1)
    finally:
        con.kill()
        con.wait()
    assert r.so_mau > 3 and r.mb()["ram_api_mb"] > 60 and r.mb()["ram_python_mb"] > 20

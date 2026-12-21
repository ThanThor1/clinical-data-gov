import pandas as pd

from experiments.chung.khung import them_dong
from experiments.d import chay, phan_tich

BN1 = "patientunitstayid,uniquepid,age,gender,admissionweight,unitdischargestatus,hospitaldischargestatus\n"


def test_dem_o_trong_va_nhan():
    df = chay.doc_chuoi((BN1 + "1,p1,45,Male,,Alive,Expired\n2,p1,> 89,, 70 ,Alive,\n3,p2,NA,Female,80,Expired,Alive\n").encode())
    d = chay.dem_o_trong(df, ["age", "gender", "admissionweight", "admissionheight"])
    assert d == {"age": (0, 0), "gender": (1, 0), "admissionweight": (1, 0), "admissionheight": (0, 3)}
    t = chay.tom_tat_vien([df])
    assert t.pop("_nguoi") == {"p1", "p2"}
    assert t == {"so_luot_icu": 3, "so_nguoi": 2, "co_nhan_ra_vien": 2, "tu_vong_vien": 1, "co_nhan_ra_icu": 3, "tu_vong_icu": 1}


def test_nguon_khong_co_ma_nguoi():
    t = chay.tom_tat_vien([pd.DataFrame({"patientunitstayid": ["1", "2"], "hospitaldischargestatus": ["Alive", "Expired"]})])
    assert t["so_nguoi"] == "" and t["co_nhan_ra_icu"] == 0


def _gia(thu_muc, chi_quet=False):
    def ghi(ten, dong):
        them_dong(str(thu_muc / ten), [{"don_vi": "x", **d} for d in dong])

    vien = [{"nguon": "eicu_demo", "vien": str(v), "so_dot": 3, "so_luot_icu": n, "so_nguoi": n, "co_nhan_ra_vien": n,
             "tu_vong_vien": 1, "co_nhan_ra_icu": n, "tu_vong_icu": 0} for v, n in ((1, 10), (2, 20), (3, 60))]
    vien.append({**vien[0], "nguon": "challenge2012", "vien": "c2012", "so_nguoi": "", "so_luot_icu": 100, "co_nhan_ra_vien": 100})
    ghi("D_vien.csv", vien)
    ghi("D_nguon.csv", [{"nguon": "eicu_demo", "so_vien": 3, "so_luot_icu": 90, "so_nguoi": 88},
                        {"nguon": "challenge2012", "so_vien": 1, "so_luot_icu": 100, "so_nguoi": ""}])
    ghi("D_tep_raw.csv", [{"nguon": n, "vien": v, "dot": d, "loai_bang": loai, "so_dong": 5, "so_byte": 1000}
                          for n, v in (("eicu_demo", "1"), ("challenge2012", "c2012")) for d in "abc" for loai in ("patient", "lab")])
    ghi("D_o_trong.csv", [{"nguon": n, "loai_bang": "patient", "cot": "uniquepid", "bat_buoc": False, "so_dong": 100, "so_o_trong": t,
                           "so_dong_thieu_cot": th} for n, t, th in (("eicu_demo", 10, 0), ("challenge2012", 0, 100))])
    if chi_quet:
        return
    ghi("D_lo.csv", [{"nguon": "eicu_demo", "loai_bang": "lab", "lo": f"hospital_1/{i}", "so_dong": 5,
                      "trang_thai": "BLOCKED" if i == 0 else "ACCEPTED"} for i in range(4)])
    ghi("D_lo_bat_thuong.csv", [{"nguon": "eicu_demo", "loai_bang": "lab", "lo": "hospital_1/0", "bang": "raw_lab_hospital_1",
                                 "so_dong": 5, "trang_thai_lo": "BLOCKED", "muc": "CHAN", "vi_pham": "COMPLETENESS/BREAKING(labresult)"}])
    ghi("D_ai_ready.csv", [{"bang": b, "nguon": n, "so_dong": 7} for b in chay.BANG_AI for n in ("eicu_demo", "challenge2012")])


def test_phan_tich_day_du_va_mot_phan(tmp_path):
    a, b, c = tmp_path / "a", tmp_path / "b", tmp_path / "c"
    for t in (a, b, c):
        t.mkdir()
    _gia(a)
    k = phan_tich.phan_tich(str(a))
    assert k["nguon"]["eicu_demo"]["luot_icu_moi_vien"] == {"min": 10, "trung_vi": 20.0, "max": 60}
    assert k["nguon"]["eicu_demo"]["so_nguoi"] == 88 and k["nguon"]["challenge2012"]["so_nguoi"] is None
    assert k["lo"]["chan_tu_nhien"] == 1 and k["ai_ready"]["ai_ready_labs"]["tổng"] == 14
    chu = (a / "BAO_CAO_D.md").read_text()
    assert "không có cột" in chu and "10.0%" in chu and (a / "D_o_trong.png").exists()
    _gia(b, chi_quet=True)
    assert "lo" not in phan_tich.phan_tich(str(b))
    phan_tich.phan_tich(str(c))


def test_quet_raw(tmp_path):
    import types

    for v, dot, nguoi in (("t1", "a", "p1"), ("t1", "b", "p1"), ("t2", "a", "p1"), ("c2012", "a", None)):
        t = tmp_path / f"hospital_{v}" / dot
        t.mkdir(parents=True)
        cot = "patientunitstayid,hospitaldischargestatus" + (",uniquepid" if nguoi else "")
        (t / "patient.csv").write_text(f"{cot}\n{v}{dot},Expired{',' + nguoi if nguoi else ''}\n")
        (t / "lab.csv").write_text("patientunitstayid,labresultoffset,labname,labresult\n")
    kq = chay.quet_raw(types.SimpleNamespace(raw=str(tmp_path)))
    ng = {d["nguon"]: d for d in kq["D_nguon.csv"]}
    assert (ng["eicu_demo"]["so_vien"], ng["eicu_demo"]["so_luot_icu"], ng["eicu_demo"]["so_nguoi"]) == (2, 3, 1)
    assert ng["challenge2012"]["so_nguoi"] == "" and len(kq["D_tep_raw.csv"]) == 8
    o = {(d["nguon"], d["loai_bang"], d["cot"]): d for d in kq["D_o_trong.csv"]}
    assert o["challenge2012", "patient", "uniquepid"]["so_dong_thieu_cot"] == 1
    for ten, dong in kq.items():
        them_dong(str(tmp_path / ten), [{"don_vi": "x", **d} for d in dong])
    phan_tich.phan_tich(str(tmp_path))

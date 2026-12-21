import json
import os

import pandas as pd
import pytest

from experiments.chung.khung import ghi_csv
from experiments.e56 import phan_tich_e5, phan_tich_e6, so_lieu
from experiments.e56.do_buoc import BUOC


def test_gop():
    assert so_lieu.gop([]) is None and so_lieu.gop([float("nan")]) is None
    g = so_lieu.gop([1, 3])
    assert (g["tb"], g["min"], g["max"], g["n"]) == (2, 1, 3, 2) and so_lieu.chu(g) == "2.0 (1.0–3.0, n=2)"


# ----- E5 -----

def _csv_e5(tm, cac_lan):
    lan, buoc, api, db = [], [], [], []
    for ma, loai, tong in cac_lan:
        c = {"don_vi": ma, "lan_chay": ma, "loai": loai}
        lan.append({**c, "run_id": "r", "trang_thai_run": "SUCCESS", "vien": "", "so_vien": 187, "so_lo": 2000, "so_lo_bi_chan": 3,
                    "so_dong_raw": 2_000_000, "giay_mt_chay": tong, "tong_giay": tong, "t_gov_giay": tong / 4,
                    "t_proc_giay": tong * 3 / 4, "gov_tren_proc": 1 / 3, "qt_pipeline_duoi_giay": 10, "qt_pipeline_tren_giay": 40,
                    "so_loi_goi_api": 9000, "byte_gui_api": 2 ** 20, "byte_nhan_api": 2 ** 20, "kiem_toan_so_lan": 5000,
                    "kiem_toan_giay": 3, "so_su_kien_openlineage": 50, "byte_openlineage": 2 ** 20, "byte_raw": 100 * 2 ** 20,
                    "byte_raw_moi": 100 * 2 ** 20 if loai != "tang_dan" else 2 ** 20, "db_truoc": 0, "db_sau": 2 ** 20,
                    "db_tang": 2 ** 20})
        buoc += [{**c, "buoc": b, "ten_buoc": t, "loai_buoc": lb, "giay": tong / len(BUOC), "giay_trong_api": 1,
                  "giay_ngoai_api": tong / len(BUOC) - 1, "so_lan_vao": 1} for b, (t, lb) in BUOC.items()]
        api.append({**c, "thao_tac": "gates.check", "buoc": "gate12", "so_loi_goi": 4000, "giay": 9, "byte_gui": 9, "byte_nhan": 9,
                    "so_loi": 0})
        db.append({**c, "bang": "audit_log", "byte_truoc": 0, "byte_sau": 2 ** 20, "byte_tang": 2 ** 20})
    for ten, d in (("lan_chay", lan), ("buoc", buoc), ("api", api), ("db", db)):
        ghi_csv(str(tm / f"E5_{ten}.csv"), d)


def test_e5_bo_lan_khoi_dong(tmp_path):
    _csv_e5(tmp_path, [("KD", "khoi_dong", 7777), ("F1", "day_du", 100), ("F2", "day_du", 120), ("T1", "tang_dan", 30)])
    kq = phan_tich_e5.phan_tich(str(tmp_path), False)
    assert kq["so_lan"] == {"day_du": 2, "tang_dan": 1} and kq["day_du"]["tong_giay"]["tb"] == 110
    json.dumps(kq)
    bc = (tmp_path / "BAO_CAO_E5.md").read_text()
    assert "7,777" not in bc and "100.0 / 120.0" in bc and "**không** tính khoảng tin cậy" in bc
    assert all((tmp_path / f"{t}.png").stat().st_size > 5000 for t in
               ("E5_thoi_gian_theo_buoc", "E5_quan_tri_day_du", "E5_quan_tri_tang_dan"))


@pytest.mark.parametrize("cac_lan", [[], [("KD", "khoi_dong", 9)], [("KD", "khoi_dong", 9), ("F1", "day_du", 100)]])
def test_e5_moi_co_mot_phan(tmp_path, cac_lan):
    if cac_lan:
        _csv_e5(tmp_path, cac_lan)
    kq = phan_tich_e5.phan_tich(str(tmp_path), True)
    assert sum(kq["so_lan"].values()) == len(cac_lan) // 2 and os.path.exists(tmp_path / "BAO_CAO_E5.md")


# ----- E6 -----

def _dong(muc, lan, loai, tong, dong=2_000_000, **k):
    return {"don_vi": f"{muc}_{lan}", "muc": muc, "lan": lan, "loai": loai, "du_lieu": "td" if loai.startswith("td") else "x5",
            "he_so": 1, "so_luong_spark": 4, "jvm": "lanh", "run_id": "r", "trang_thai_run": "SUCCESS", "so_vien": 187, "so_lo": 2,
            "so_lo_bi_chan": 0, "bang_ai_khong_ghi": k.get("chan", ""),
            "ly_do_khong_ghi": "1 vi phạm: creatinine" if k.get("chan") else "", "so_dong_raw": dong, "byte_raw": dong * 60, "so_vien_co_dot_moi": k.get("vien", ""),
            "so_vien_dung_lai": k.get("vien", "toàn bộ"), "so_dong_moi": k.get("moi", ""), "byte_moi": "", "tong_giay": tong,
            "t_gov_giay": 10, "t_proc_giay": tong - 10, "gov_tren_proc": 0.1, "qt_pipeline_duoi_giay": 1, "qt_pipeline_tren_giay": 2,
            "so_loi_goi_api": 1, "byte_gui_api": 1, "byte_nhan_api": 1, "ram_tong_mb": 3000, "ram_python_mb": 300,
            "ram_jvm_mb": 2500, "ram_api_mb": 200, "ram_khac_mb": 0}


def test_speedup():
    d = pd.DataFrame({"so": [1, 1, 2, 2, 4], "tong_giay": [100.0, 140, 80, 70, 40]})
    b = phan_tich_e6.bang_speedup(d)
    assert list(b["speedup"]) == [1, 1.6, 3] and list(b["hieu_suat"]) == [1, 0.8, 0.75]
    assert b["min"][1] == 70 and b["max"][1] == 80
    assert phan_tich_e6.bang_speedup(d[d["so"] > 1])["speedup"].isna().all()          # không có core1: không bịa mốc


def test_e6_day_du(tmp_path):
    d = [_dong("x1", i, "x", 100 + i) for i in (1, 2)] + [_dong("x5", i, "x", 300 + i, 10_000_000) for i in (1, 2)]
    d += [_dong("v372", i, "v", 180, 3_000_000) for i in (1, 2)]
    d += [_dong(f"core{n}", i, "core", 800 / n) for n in (1, 2, 4) for i in (1, 2)]
    d += [_dong("td_day_du", i, "td_day_du", 80) for i in (1, 2, 3)]
    d += [_dong(m, i, "td", t, vien=v, moi=v * 1000) for m, t, v in (("td1", 20, 1), ("td100", 60, 187)) for i in (1, 2, 3)]
    ghi_csv(str(tmp_path / "E6_lan_chay.csv"), d)
    kq = phan_tich_e6.phan_tich(str(tmp_path), False)
    json.dumps(kq)
    assert kq["theo_du_lieu_x"][1]["du_lieu_so_x1"] == 5 and kq["speedup"][2]["speedup"] == 4
    assert kq["tang_dan"][0]["ty_le_so_toan_bo"] == 0.25 and kq["dung_lai_toan_bo"]["tb"] == 80
    assert [x["muc"] for x in kq["theo_du_lieu_v"]] == ["x1", "v372"]
    for t in ("E6_theo_du_lieu_x", "E6_theo_du_lieu_v", "E6_speedup", "E6_tang_dan"):
        assert (tmp_path / f"{t}.png").stat().st_size > 5000


def test_e6_neu_ro_bang_bi_gate3_chan(tmp_path):
    ghi_csv(str(tmp_path / "E6_lan_chay.csv"), [_dong("x1", 1, "x", 100), _dong("x5", 1, "x", 300, 10_000_000, chan="ai_ready_labs")])
    assert phan_tich_e6.phan_tich(str(tmp_path), False)["bang_ai_bi_chan"] == {"x5": ["ai_ready_labs"]}
    bc = (tmp_path / "BAO_CAO_E6.md").read_text()
    assert "cận dưới" in bc and "creatinine" in bc


@pytest.mark.parametrize("muc, thieu", [([], "Chưa đo"), ([("x5", "x")], "Chưa đo mức core*"),
                                       ([("core2", "core")], "Chưa có mức core1"), ([("td1", "td")], "Chưa đo mức core*"),
                                       ([("td_day_du", "td_day_du")], "Chưa đo mức td*")])
def test_e6_moi_co_mot_phan(tmp_path, muc, thieu):
    if muc:
        ghi_csv(str(tmp_path / "E6_lan_chay.csv"), [_dong(m, 1, loai, 50, vien=1, moi=5) for m, loai in muc])
    kq = phan_tich_e6.phan_tich(str(tmp_path), True)
    bc = (tmp_path / "BAO_CAO_E6.md").read_text()
    assert set(kq["cac_muc_da_do"]) == {m for m, _ in muc} and thieu in bc


def test_e6_mac_dinh_chi_strong_scaling(tmp_path):
    """Chỉ có core*: báo cáo có speedup, T_gov và RAM theo số luồng; không có mục nhân bản / tăng dần."""
    d = [{**_dong(f"core{n}", i, "core", 600 / n + 20), "du_lieu": "x1", "ram_tong_mb": 2000 + 300 * n}
         for n in (1, 2, 4, 6) for i in (1, 2)]
    ghi_csv(str(tmp_path / "E6_lan_chay.csv"), d)
    kq = phan_tich_e6.phan_tich(str(tmp_path), False)
    bc = (tmp_path / "BAO_CAO_E6.md").read_text()
    assert [r["so_luong"] for r in kq["speedup"]] == [1, 2, 4, 6] and kq["bang_ai_bi_chan"] == {}
    assert "dữ liệu gốc" in bc and "local[6]" in bc and "3800" in bc and "T_gov TB" in bc
    assert "Mở rộng dữ liệu" not in bc and "tăng dần" not in bc.lower()

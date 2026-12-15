"""Kiểm thử gate3 - AI readiness (governance/readiness.py)."""

import pandas as pd

from governance import readiness as rd

def _pp(bien, theo_lo):
    """Bảng dài (giá trị theo bệnh nhân) từ {(viện, lô): [giá trị của từng bệnh nhân]}."""
    dong = []
    for (vien, lo), cac_gia_tri in theo_lo.items():
        for i, g in enumerate(cac_gia_tri):
            dong.append({"bien": bien, "source_hospital": vien, "source_batch": f"hospital_{vien}/{lo}",
                         "patient_id": f"{vien}{lo}{i}", "gia_tri": g})
    return pd.DataFrame(dong)


# ---------------------------------------------------------------------------
# Nhất quán phân phối
# ---------------------------------------------------------------------------

def test_lo_sai_don_vi_bi_chan_dung_lo():
    binh_thuong = [110.0 + i for i in range(12)]
    pp = _pp("glucose", {("1", "d1"): binh_thuong, ("2", "d1"): binh_thuong,
                         ("1", "d3"): [g / 18.016 for g in binh_thuong]})
    van_de, chi_tiet = rd.evaluate_consistency(pp)
    assert [(v["error_type"], v["severity"]) for v in van_de] == [("DISTRIBUTION_INCONSISTENCY", "BREAKING")]
    assert "hospital_1/d3" in van_de[0]["message"] and "'glucose'" in van_de[0]["message"]
    assert chi_tiet[0]["doi_tuong"] == "hospital_1/d3" and chi_tiet[0]["lech_lan"] > 10


def test_lo_it_benh_nhan_khong_so():
    pp = _pp("glucose", {("1", "d1"): [120.0] * 12, ("2", "d1"): [6.0] * (rd.MIN_BN_LO - 1)})
    assert rd.evaluate_consistency(pp) == ([], [])


def test_lech_vua_chi_canh_bao():
    pp = _pp("age", {("1", "d1"): [70.0] * 12, ("2", "d1"): [70.0] * 12, ("3", "d1"): [30.0] * 12})
    van_de, _ = rd.evaluate_consistency(pp)
    assert [v["severity"] for v in van_de] == ["WARNING"]


def test_khac_biet_giua_nguon_khong_con_la_canh_bao_cua_gate3():
    """GCS eICU (APACHE) và Challenge 2012 (thấp nhất 24 giờ) khác định nghĩa: khai báo ở sổ nguồn, không phải gate3."""
    pp = _pp("gcs", {("1", "d1"): [15.0] * 40, ("c2012", "d1"): [8.0] * 40})
    assert rd.evaluate_consistency(pp) == ([], [])


# ---------------------------------------------------------------------------
# Nhãn, một người nhiều lượt (số đếm trên tầng standardized)
# ---------------------------------------------------------------------------

CAU_HINH = {"label": "mortality", "label_source_column": "hospitaldischargestatus", "label_missing": "excluded",
            "label_pct": [3, 30]}


def test_nhan_mau_thuan_theo_luat_ty_le():
    it = {"tong": 1000, "nhan_mau_thuan": 3}
    nhieu = {"tong": 1000, "nhan_mau_thuan": 50}
    assert [v["severity"] for v in rd.evaluate_inputs(it, CAU_HINH, 5)[0]] == ["WARNING"]
    assert [v["severity"] for v in rd.evaluate_inputs(nhieu, CAU_HINH, 5)[0]] == ["BREAKING"]
    # Phát hiện của dữ liệu nguồn: ghi vào bảng standardized, không vào từng bảng AI-ready
    assert rd.evaluate_inputs(it, CAU_HINH, 5)[0][0]["bang"] == "standardized_patients"


def test_nhan_thieu_bi_gan_0_thi_canh_bao():
    van_de, _ = rd.evaluate_inputs({"tong": 100, "nhan_thieu": 2}, {**CAU_HINH, "label_missing": "zero"}, 5)
    assert [(v["error_type"], v["severity"]) for v in van_de] == [("LABEL_INTEGRITY", "WARNING")]
    # Nhãn thiếu nhưng bị loại khỏi bảng: chỉ là thông tin
    assert rd.evaluate_inputs({"tong": 100, "nhan_thieu": 2}, CAU_HINH, 5)[0] == []


def test_mot_nguoi_nhieu_luot():
    dem = {"tong": 100, "co_ma_nguoi": 80, "nguoi_nhieu_luot": 15, "luot_cua_nguoi_nhieu_luot": 35,
           "nhieu_luot_nhat": 4}
    van_de, muc = rd.evaluate_inputs(dem, CAU_HINH, 5)
    assert [(v["error_type"], v["severity"], v["bang"]) for v in van_de] == [
        ("MULTIPLE_STAYS", "WARNING", "standardized_patients")]
    assert "person_hash" in van_de[0]["message"]
    assert any("20 lượt của nguồn không ghi mã người" in m[3] for m in muc)


# ---------------------------------------------------------------------------
# Trên chính bảng AI-ready
# ---------------------------------------------------------------------------

def _tk(theo_nguon, trung=0, hiem=0):
    return {"theo_nguon": pd.DataFrame(theo_nguon, columns=["nguon", "so_dong", "so_duong"]), "trung": trung,
            "k_anon": {"cot": ["age"], "k": 5, "dong_hiem": hiem, "so_nhom": 10}, "nhom_con": []}


def test_ty_le_nhan_ngoai_khoang_bi_chan():
    cau_hinh = {**CAU_HINH, "label_pct_by_source": {"eicu_demo": [4, 15]}}
    # Đảo nhãn: 90% tử vong
    van_de, _ = rd.evaluate_table(_tk([("eicu_demo", 1000, 900)]), cau_hinh)
    assert {(v["error_type"], v["severity"]) for v in van_de} == {("LABEL_INTEGRITY", "BREAKING")}
    assert len(van_de) == 2                                     # toàn bảng + theo nguồn
    assert rd.evaluate_table(_tk([("eicu_demo", 1000, 80)]), cau_hinh)[0] == []


def test_it_dong_thi_khong_danh_gia_ty_le_nhan():
    van_de, muc = rd.evaluate_table(_tk([("eicu_demo", 50, 45)]), CAU_HINH)
    assert van_de == [] and any(m[2] == "SKIPPED" for m in muc)


def test_trung_ban_ghi_va_k_anonymity():
    van_de, _ = rd.evaluate_table(_tk([("eicu_demo", 1000, 80)], trung=3, hiem=12), CAU_HINH)
    assert {(v["error_type"], v["severity"]) for v in van_de} == {("DUPLICATE_RECORD", "BREAKING"),
                                                                 ("REIDENTIFICATION_RISK", "WARNING")}


# ---------------------------------------------------------------------------
# Chạy thật bằng Spark, ghi báo cáo
# ---------------------------------------------------------------------------

def test_check_readiness_ghi_bao_cao(spark, db_path):
    from pipeline.build_ai_ready import TEN_XET_NGHIEM_24H, build_encounters

    bn = spark.createDataFrame(
        [(i, 40 + i % 40, "M" if i % 2 else "F", 70.0, 170.0, 2000 if i != 3 else 300,
          "Expired" if i % 10 == 0 else "Alive", "Expired" if i % 10 == 0 else "Alive", 15,
          f"p{i // 2}", "1", "hospital_1/d1") for i in range(40)],
        "patient_id long, age int, gender string, weight_kg double, height_cm double, icu_los_min int, "
        "unitdischargestatus string, hospitaldischargestatus string, gcs int, person_id string, "
        "source_hospital string, source_batch string")
    bang = build_encounters(bn, secret=b"khoa-kiem-thu-0123456789")
    dat, loi, bao_cao = rd.check_readiness("ai_ready_encounters", bang, {"standardized_patients": bn}, db_path,
                                           TEN_XET_NGHIEM_24H)
    assert dat and bao_cao["so_dong"] == 40
    assert any("MULTIPLE_STAYS" in x for x in loi)              # person_id p0, p0, p1, p1, ...
    luu = rd.get_readiness_reports("ai_ready_encounters", db_path=db_path)
    assert len(luu) == 1 and luu[0]["passed"] == 1
    ds = luu[0]["report"]["datasheet"]
    assert ds["nhan"] == "hospitaldischargestatus" and {n["ten"] for n in ds["nguon"]} >= {"eicu_demo", "challenge2012"}
    assert any(c["cot"] == "hospitaldischargestatus" for c in ds["tu_dien"])


def test_hop_dong_khong_co_readiness_thi_bo_qua(spark, db_path):
    df = spark.createDataFrame([(1,)], "a int")
    assert rd.check_readiness("standardized_patients", df, {}, db_path) == (True, [], {})


def test_phat_hien_cua_du_lieu_nguon_chi_ghi_mot_lan_moi_lan_chay(spark, db_path):
    """Bảng standardized_patients được kiểm tra nhiều lần trong một lần chạy: một người nhiều lượt chỉ thành MỘT vi phạm."""
    from governance import provenance as pv
    from governance.violation_engine import get_violations
    from pipeline.build_ai_ready import TEN_XET_NGHIEM_24H, build_encounters

    bn = spark.createDataFrame(
        [(i, 40 + i % 40, "M", 70.0, 170.0, 2000, "Alive", "Alive", 15, 80.0, f"p{i // 2}", "1", "hospital_1/d1")
         for i in range(40)],
        "patient_id long, age int, gender string, weight_kg double, height_cm double, icu_los_min int, "
        "unitdischargestatus string, hospitaldischargestatus string, gcs int, heartrate_mean double, "
        "person_id string, source_hospital string, source_batch string")
    khoa = b"khoa-kiem-thu-0123456789"
    with pv.pipeline_run("pipeline_service", "thử", db_path):
        for _ in range(2):          # ví dụ: chạy lại gate3 của ai_ready_encounters trong cùng lần chạy
            dat, loi, _ = rd.check_readiness("ai_ready_encounters", build_encounters(bn, secret=khoa),
                                             {"standardized_patients": bn}, db_path, TEN_XET_NGHIEM_24H)
            assert any("MULTIPLE_STAYS" in x for x in loi)
    nhieu_luot = [v for v in get_violations(db_path) if v["error_type"] == "MULTIPLE_STAYS"]
    assert len(nhieu_luot) == 1 and nhieu_luot[0]["affected_table"] == "standardized_patients"

"""Kiểm thử giả danh hóa HMAC và luật quyền riêng tư của tầng AI-ready."""

import hashlib
import os
import stat

import pytest

from governance.contracts import find_contract, load_contracts
from governance.gates import check_gate
from governance.privacy import check_privacy, get_secret, pseudonymize_id, pseudonymize_series, sensitive_column_names
from governance.readiness import evaluate_privacy
from governance.sample_data import build_encounters, make_hospital, standardize_patients

AI = "ai_ready_encounters"
KHOA = b"khoa-kiem-thu-0123456789abcdef"


@pytest.fixture
def ai_df():
    return build_encounters(standardize_patients({v: make_hospital(v) for v in "ABC"}))


def test_hmac_on_dinh_va_phu_thuoc_khoa():
    ma = pseudonymize_id(141234, KHOA)
    assert ma == pseudonymize_id(141234, KHOA)
    assert len(ma) == 64 and all(c in "0123456789abcdef" for c in ma)
    assert ma != pseudonymize_id(141234, b"khoa-khac-0123456789abcdef")
    assert ma != pseudonymize_id(141235, KHOA)


def test_khong_do_nguoc_duoc_bang_sha256_thuong():
    """Kẻ tấn công thử băm SHA-256 mọi mã bệnh nhân -> không khớp mã giả danh nào."""
    ma = pseudonymize_id(141234, KHOA)
    bang_tra = {hashlib.sha256(str(i).encode()).hexdigest() for i in range(141000, 142000)}
    assert ma not in bang_tra


def test_chuan_hoa_ma_truoc_khi_bam():
    assert pseudonymize_id(141234, KHOA) == pseudonymize_id(141234.0, KHOA) == pseudonymize_id(" 141234 ", KHOA)


def test_gia_danh_ca_cot():
    import pandas as pd
    cot = pseudonymize_series(pd.Series([1, 2, 1]), KHOA)
    assert cot[0] == cot[2] != cot[1]


def test_khoa_lay_tu_bien_moi_truong(monkeypatch):
    monkeypatch.setenv("PATIENT_HASH_SECRET", "x" * 20)
    assert get_secret() == b"x" * 20
    monkeypatch.setenv("PATIENT_HASH_SECRET", "ngan")
    with pytest.raises(ValueError):
        get_secret()


def test_tu_sinh_file_khoa_quyen_600(monkeypatch, tmp_path):
    duong_dan = tmp_path / "bi_mat" / "patient_hash.key"
    monkeypatch.delenv("PATIENT_HASH_SECRET")
    monkeypatch.setenv("PATIENT_HASH_KEY_FILE", str(duong_dan))
    khoa = get_secret()
    assert duong_dan.exists() and len(khoa) == 64
    assert stat.S_IMODE(os.stat(duong_dan).st_mode) == 0o600
    assert get_secret() == khoa                    # lần sau đọc lại đúng khóa cũ


def test_file_khoa_qua_ngan_bi_tu_choi(monkeypatch, tmp_path):
    duong_dan = tmp_path / "patient_hash.key"
    duong_dan.write_text("ngan")
    monkeypatch.delenv("PATIENT_HASH_SECRET")
    monkeypatch.setenv("PATIENT_HASH_KEY_FILE", str(duong_dan))
    with pytest.raises(ValueError):
        get_secret()


def test_cot_dinh_danh_lay_tu_hop_dong():
    assert {"patientunitstayid", "uniquepid", "patient_id"} <= sensitive_column_names()
    assert "age" not in sensitive_column_names()


def _rieng_tu(df):
    """Phần quyền riêng tư của gate3 (A0): danh sách (loại lỗi, mức độ)."""
    van_de, _ = evaluate_privacy(AI, df.columns, find_contract(AI))
    return [(v["error_type"], v["severity"]) for v in van_de]


def test_ai_ready_sach_qua_phan_rieng_tu_cua_gate3(ai_df):
    assert _rieng_tu(ai_df) == []


def test_chan_cot_dinh_danh_o_ai_ready(ai_df):
    assert _rieng_tu(ai_df.assign(patient_id=range(len(ai_df)))) == [("PRIVACY_SENSITIVE_COLUMN", "BREAKING")]


def test_chan_cot_ngoai_hop_dong_o_ai_ready(ai_df):
    assert _rieng_tu(ai_df.assign(ethnicity="Asian")) == [("PRIVACY_UNDECLARED_COLUMN", "BREAKING")]


def test_tang_khac_khong_ap_luat_rieng_tu():
    std = standardize_patients({"A": make_hospital("A")}).assign(cot_them=1)
    hop_dong = next(h for h in load_contracts() if h["name"] == "standardized_patients")
    assert check_privacy("standardized_patients", std, hop_dong) == []


@pytest.mark.parametrize("cong", ["gate1", "gate2"])
def test_gate1_gate2_chi_nhan_lo_raw(db_path, ai_df, cong):
    """Mỗi cổng chạy ở đúng một giai đoạn: gate1 / gate2 từ chối bảng tầng standardized / AI-ready."""
    with pytest.raises(ValueError, match="chỉ kiểm tra lô raw"):
        check_gate(AI, ai_df, cong, db_path)
    with pytest.raises(ValueError, match="chỉ kiểm tra lô raw"):
        check_gate("standardized_patients", standardize_patients({"A": make_hospital("A")}), cong, db_path)


def test_pattern_sai_trong_hop_dong_bi_bao_loi(tmp_path):
    (tmp_path / "hd.yaml").write_text(
        "name: x\napplies_to: [x]\nowner: o\nversion: '1'\ncolumns:\n  a:\n    type: string\n    pattern: '[a-'\n",
        encoding="utf-8")
    with pytest.raises(ValueError, match="pattern"):
        load_contracts(str(tmp_path))


def test_tang_sai_trong_hop_dong_bi_bao_loi(tmp_path):
    (tmp_path / "hd.yaml").write_text(
        "name: x\napplies_to: [x]\nowner: o\nversion: 1\ntier: gold\ncolumns:\n  a:\n    type: string\n",
        encoding="utf-8")
    with pytest.raises(ValueError, match="tầng"):
        load_contracts(str(tmp_path))


def test_hmac_spark_khop_python_va_khoa_khong_nam_trong_ke_hoach(spark):
    """Giả danh bằng Spark ra đúng mã như Python; khóa không hiện trong kế hoạch truy vấn (Spark UI)."""
    from governance.privacy import pseudonymize_spark

    df = spark.createDataFrame([(141234,), (2,)], "patient_id long")
    kq = pseudonymize_spark(df, secret=KHOA)
    assert kq.columns == ["patient_id", "patient_hash"]
    assert {r["patient_id"]: r["patient_hash"] for r in kq.collect()} == {
        141234: pseudonymize_id(141234, KHOA), 2: pseudonymize_id(2, KHOA)}

    ke_hoach = kq._jdf.queryExecution().toString().upper()
    ipad = bytes(b ^ 0x36 for b in KHOA.ljust(64, b"\0")).hex().upper()
    opad = bytes(b ^ 0x5C for b in KHOA.ljust(64, b"\0")).hex().upper()
    assert ipad[:32] not in ke_hoach and opad[:32] not in ke_hoach
    assert KHOA.hex().upper()[:24] not in ke_hoach and KHOA.decode().upper() not in ke_hoach

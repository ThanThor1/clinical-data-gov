"""
Phân quyền các thao tác duyệt và API báo gửi:
  - chỉ kỹ sư dữ liệu (data_engineer) được duyệt phiên bản code / cấu hình, chấp nhận / bỏ chấp nhận rủi ro, duyệt đổi
    tên cột; tài khoản bệnh viện (hospital_submitter, có quyền ghi raw của mình) bị từ chối, có dòng audit DENIED;
  - API báo gửi (tiep_nhan.record_submission) không tin đường dẫn bên gửi tự khai.
"""

import pytest

from catalog_access import get_audit_logs, get_dataset
from governance import tiep_nhan
from governance.pipeline_drift import approve_code_version, approve_config_version
from governance.schema_registry import approve_rename, get_schema_approvals
from governance.violation_engine import (acknowledge_violations, get_acknowledgements, report_violation,
                                         revoke_acknowledgement)

BENH_VIEN = "benh_vien_X"
BANG_RAW = "raw_patient_hospital_X"


def _canh_bao(db_path, cot="admissionweight"):
    return report_violation("COMPLETENESS", "WARNING", BANG_RAW, "nhiều ô trống", column=cot,
                            blocked=False, db_path=db_path)


def _dong_audit_moi_nhat(db_path):
    dong = get_audit_logs(limit=1, db_path=db_path)[0]
    return dong["ai"], dong["ket_qua"]


# ---------------------------------------------------------------------------
# 1. Quyền duyệt chỉ dành cho kỹ sư dữ liệu
# ---------------------------------------------------------------------------

def _thao_tac_duyet(nguoi, db_path, ma_chap_nhan):
    """5 thao tác duyệt, mỗi thao tác một hàm không tham số (cùng người thực hiện)."""
    return {
        "approve_code_version": lambda: approve_code_version(nguoi, "v-moi", "cố ý", db_path),
        "approve_config_version": lambda: approve_config_version(nguoi, "c-moi", "cố ý", db_path),
        "acknowledge_violations": lambda: acknowledge_violations(nguoi, [_canh_bao(db_path, "age")["id"]],
                                                                 "chấp nhận", db_path),
        "revoke_acknowledgement": lambda: revoke_acknowledgement(nguoi, ma_chap_nhan, db_path),
        "approve_rename": lambda: approve_rename(nguoi, BANG_RAW, "weight", "admissionweight", "đổi tên",
                                                 db_path=db_path),
    }


def test_benh_vien_bi_tu_choi_ca_5_thao_tac_duyet(db_path):
    # Tài khoản bệnh viện ĐƯỢC ghi raw của chính mình (trước đây vì vậy mà duyệt được)
    from catalog_access.access import evaluate_access

    assert evaluate_access(BENH_VIEN, BANG_RAW, "write", db_path=db_path)["allowed"]
    acknowledge_violations("engineer_alice", [_canh_bao(db_path)["id"]], "kỹ sư chấp nhận", db_path)
    ma_chap_nhan = get_acknowledgements(db_path)[0]["id"]

    for ten, lam in _thao_tac_duyet(BENH_VIEN, db_path, ma_chap_nhan).items():
        with pytest.raises(PermissionError, match="data_engineer"):
            lam()
        assert _dong_audit_moi_nhat(db_path) == (BENH_VIEN, "DENIED"), ten

    # Không thao tác nào để lại kết quả
    assert get_schema_approvals(db_path=db_path) == []
    assert [a["id"] for a in get_acknowledgements(db_path)] == [ma_chap_nhan]       # chưa bị bỏ
    from catalog_access.init_db import get_db_connection

    conn = get_db_connection(db_path)
    assert conn.execute("SELECT COUNT(*) FROM code_approvals").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM config_approvals").fetchone()[0] == 0
    assert conn.execute("SELECT COUNT(*) FROM violation_acknowledgements").fetchone()[0] == 1
    conn.close()


def test_ky_su_du_lieu_duoc_ca_5_thao_tac_duyet(db_path):
    acknowledge_violations("engineer_alice", [_canh_bao(db_path)["id"]], "kỹ sư chấp nhận", db_path)
    ma_chap_nhan = get_acknowledgements(db_path)[0]["id"]

    for ten, lam in _thao_tac_duyet("engineer_alice", db_path, ma_chap_nhan).items():
        kq = lam()
        if ten == "acknowledge_violations":
            assert kq["chap_nhan"] >= 1
        assert _dong_audit_moi_nhat(db_path) == ("engineer_alice", "SUCCESS"), ten
    assert len(get_schema_approvals(db_path=db_path)) == 1
    assert ma_chap_nhan not in [a["id"] for a in get_acknowledgements(db_path)]      # đã bỏ chấp nhận


# ---------------------------------------------------------------------------
# 2. API báo gửi không tin đường dẫn bên gửi tự khai
# ---------------------------------------------------------------------------

DOT = "2026-12-06_09-00-00"


@pytest.fixture
def goc_raw(tmp_path, monkeypatch):
    goc = str(tmp_path / "raw")
    monkeypatch.setattr(tiep_nhan, "GOC_RAW", goc)
    return goc


def _tep(goc, vien, loai="patient", ten="patient.csv", dot=DOT, **them):
    return {"loai": loai, "duong_dan": tiep_nhan.to_catalog_path(f"{goc}/hospital_{vien}/{dot}/{ten}"),
            "so_dong": 2, "checksum": "a" * 64, **them}


def test_bao_gui_dung_duong_dan_duoc_nhan_va_mau_file_do_nen_tang_tinh(db_path, goc_raw):
    kq = tiep_nhan.record_submission("benh_vien_A", "A", DOT,
                                     [_tep(goc_raw, "A", mau_file="s3://bucket-la/*/patient.csv")], db_path=db_path)
    assert kq == {"bang": ["raw_patient_hospital_A"], "so_tep": 1}
    gui = tiep_nhan.get_submissions(db_path=db_path)[0]
    assert gui["file_path"] == tiep_nhan.to_catalog_path(f"{goc_raw}/hospital_A/{DOT}/patient.csv")
    # Mẫu tệp của bảng trong catalog do nền tảng tính, không lấy mau_file bên gửi truyền
    assert get_dataset("raw_patient_hospital_A", db_path)["file_path"] == tiep_nhan.to_catalog_path(
        f"{goc_raw}/hospital_A/*/patient.csv")
    assert tiep_nhan.latest_submissions(db_path) == {gui["file_path"]: "a" * 64}


@pytest.mark.parametrize("ten_ca, tep, dot", [
    ("viện A báo tệp nằm trong hospital_B", lambda g: _tep(g, "B"), DOT),
    ("đường dẫn trỏ ra ngoài thư mục đợt", lambda g: _tep(g, "A", ten="../../hospital_B/x/patient.csv"), DOT),
    ("tên tệp không khớp loại", lambda g: _tep(g, "A", ten="lab.csv"), DOT),
    ("loại lạ", lambda g: _tep(g, "A", loai="xray", ten="xray.csv"), DOT),
    ("đợt sai mẫu", lambda g: _tep(g, "A", dot="../hospital_B"), "../hospital_B"),
])
def test_bao_gui_sai_bi_tu_choi_va_ghi_audit_denied(db_path, goc_raw, ten_ca, tep, dot):
    with pytest.raises(ValueError):
        tiep_nhan.record_submission("benh_vien_A", "A", dot, [tep(goc_raw)], db_path=db_path)
    dong = get_audit_logs(limit=1, db_path=db_path)[0]
    assert (dong["ai"], dong["lam_gi"], dong["ket_qua"]) == ("benh_vien_A", "submit:raw", "DENIED"), ten_ca
    assert tiep_nhan.get_submissions(db_path=db_path) == []                    # không ghi nhận gì
    assert get_dataset("raw_patient_hospital_A", db_path) is None


def test_mot_tep_sai_thi_ca_lan_gui_bi_tu_choi(db_path, goc_raw):
    with pytest.raises(ValueError):
        tiep_nhan.record_submission("benh_vien_A", "A", DOT,
                                    [_tep(goc_raw, "A"), _tep(goc_raw, "B", loai="lab", ten="lab.csv")],
                                    db_path=db_path)
    assert tiep_nhan.get_submissions(db_path=db_path) == []


def test_ghi_tep_nen_tang_tu_nap_bo_qua_tep_khong_doi(db_path):
    tep = {"ma_vien": "A", "dot": "d1", "loai": "patient", "duong_dan": "raw/hospital_A/d1/patient.csv",
           "so_dong": 3, "checksum": "b" * 64}
    assert tiep_nhan.record_platform_files([tep], db_path=db_path) == 1
    assert tiep_nhan.record_platform_files([tep], db_path=db_path) == 0            # không đổi -> bỏ qua
    assert tiep_nhan.record_platform_files([{**tep, "checksum": "c" * 64}], db_path=db_path) == 1
    assert [s["resubmission"] for s in tiep_nhan.get_submissions(db_path=db_path)] == [1, 0]
    with pytest.raises(ValueError):
        tiep_nhan.record_platform_files([{**tep, "loai": "xray"}], db_path=db_path)


def test_ket_qua_cua_tung_ban_gui_theo_dung_duong_dan_va_checksum(db_path):
    """Kết quả là lần xử lý mới nhất của ĐÚNG bản gửi; bản gửi lại có nội dung khác thì vẫn chưa xử lý."""
    from governance.provenance import record_batch

    def gui(loai, checksum):
        duong_dan = f"raw/hospital_A/d1/{tiep_nhan.TEP_THEO_LOAI[loai]}"
        tiep_nhan.record_platform_files([{"ma_vien": "A", "dot": "d1", "loai": loai, "duong_dan": duong_dan,
                                          "so_dong": 3, "checksum": checksum}], db_path=db_path)
        return duong_dan

    def xu_ly(duong_dan, checksum, ket_qua):
        record_batch("raw_x_hospital_A", "A", "hospital_A/d1", duong_dan, 3, ket_qua, db_path=db_path, checksum=checksum)

    xu_ly(gui("patient", "p1"), "p1", "BLOCKED")
    xu_ly(gui("patient", "p1"), "p1", "ACCEPTED")                    # xử lý lại (ví dụ vừa duyệt đổi tên): lấy lần mới nhất
    xu_ly(gui("lab", "l1"), "l1", "BLOCKED")
    gui("lab", "l2")                                                 # gửi lại, pipeline chưa chạy
    gui("vital", "p1")                                               # trùng checksum với tệp khác, khác đường dẫn
    ds = tiep_nhan.get_submissions(hospital="A", db_path=db_path)
    assert [(s["table_name"], s["checksum"], s["ket_qua"]) for s in ds] == [
        ("raw_vital_hospital_A", "p1", ""), ("raw_lab_hospital_A", "l2", ""), ("raw_lab_hospital_A", "l1", "BLOCKED"),
        ("raw_patient_hospital_A", "p1", "ACCEPTED")]
    assert tiep_nhan.get_submissions(hospital="B", db_path=db_path) == []

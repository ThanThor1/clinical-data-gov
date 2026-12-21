"""
Bộ giả lập bệnh viện + tiếp nhận đợt gửi trên nền tảng (API chạy trong tiến trình, DB tạm, kho = thư mục tạm):
tài khoản từng viện chỉ ghi được raw của chính mình, mỗi lần gửi được ghi audit / catalog, đợt lỗi được gửi lại.
"""

import json
import os

import pandas as pd
import pytest

from catalog_access import get_audit_logs, list_datasets
from catalog_access.access import evaluate_access
from governance.tiep_nhan import get_submissions
from governance_client import ket_noi
from governance_client.loi import AccessDenied
from governance_client.tiep_nhan import gui_dot
from pipeline.inject_errors import lam_hong
from simulator.benh_vien import GiaLap


def _staging(thu_muc, cac_vien=("A", "B"), so_bn=20):
    for v in cac_vien:
        d = thu_muc / f"hospital_{v}"
        d.mkdir(parents=True)
        ids = [hash((v, i)) % 10**7 for i in range(so_bn)]
        pd.DataFrame({"patientunitstayid": ids, "gender": "Male", "age": "60", "admissionweight": 70.0,
                      "admissionheight": 170.0, "unitdischargeoffset": 900, "hospitaldischargestatus": "Alive",
                      "unitdischargestatus": "Alive"}).to_csv(d / "patient.csv", index=False)
        pd.DataFrame({"patientunitstayid": ids, "labname": "glucose", "labresult": 110.0,
                      "labresultoffset": 60}).to_csv(d / "lab.csv", index=False)
        pd.DataFrame({"patientunitstayid": ids, "observationoffset": 30, "heartrate": 80}).to_csv(
            d / "vitalPeriodic.csv", index=False)
    return str(thu_muc)


@pytest.fixture
def moi_truong(db_path, tmp_path, monkeypatch):
    import catalog_access.init_db as init_db
    from governance import tiep_nhan

    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", db_path)      # API trong tiến trình dùng DB tạm này
    monkeypatch.setattr(tiep_nhan, "GOC_RAW", str(tmp_path / "raw"))  # nền tảng tính đường dẫn tệp trong raw tạm
    monkeypatch.delenv("GOVERNANCE_API_URL", raising=False)
    return {"db": db_path, "staging": _staging(tmp_path / "staging"), "raw": str(tmp_path / "raw"),
            "trang_thai": str(tmp_path / "tt.json")}


def test_tai_khoan_benh_vien_chi_ghi_raw_cua_chinh_minh(db_path):
    cho_phep = [(b, a) for b, a in [("raw_patient_hospital_146", "write"), ("raw_patient_hospital_1460", "write"),
                                    ("raw_patient_hospital_123", "write"), ("raw_patient_hospital_146", "read"),
                                    ("standardized_patients", "write")]
                if evaluate_access("benh_vien_146", b, a, db_path=db_path)["allowed"]]
    assert cho_phep == [("raw_patient_hospital_146", "write")]


def test_lam_hong_tren_bo_nho():
    tep = {"patient.csv": pd.DataFrame({"admissionweight": [70.0] * 10, "gender": ["Male"] * 10})}
    assert lam_hong("doi_ten", tep) and "weight" in tep["patient.csv"].columns
    assert lam_hong("glucose_mmol", tep) is None                   # đợt không có lab.csv -> không gây được


def test_gui_dot_ghi_tep_catalog_audit(moi_truong):
    from governance_api.cap_token_benh_vien import cap_token

    token = cap_token(["A", "B"], 1)
    du_lieu = {"patient.csv": pd.DataFrame({"patientunitstayid": [1, 2], "gender": ["Male", "Female"]})}
    with ket_noi.voi_token(token["A"]):
        kq = gui_dot("A", "2026-12-06_09-00-00", du_lieu, moi_truong["raw"])
    assert kq["bang"] == ["raw_patient_hospital_A"]
    assert os.path.isfile(os.path.join(moi_truong["raw"], "hospital_A", "2026-12-06_09-00-00", "patient.csv"))
    gui = get_submissions(db_path=moi_truong["db"])[0]
    assert (gui["submitted_by"], gui["row_count"], gui["resubmission"]) == ("benh_vien_A", 2, 0)
    bang = {d["name"]: d for d in list_datasets(db_path=moi_truong["db"])}
    assert bang["raw_patient_hospital_A"]["owner"].endswith("Bệnh viện A")
    dong = get_audit_logs(limit=1, db_path=moi_truong["db"])[0]
    assert (dong["ai"], dong["lam_gi"], dong["bang_nao"], dong["ket_qua"]) == (
        "benh_vien_A", "submit:raw", "hospital_A/2026-12-06_09-00-00", "SUCCESS")

    # Viện A ghi vào thư mục viện B: bị chặn TRƯỚC khi ghi tệp, audit DENIED
    with ket_noi.voi_token(token["A"]), pytest.raises(AccessDenied):
        gui_dot("B", "2026-12-06_09-00-00", du_lieu, moi_truong["raw"])
    assert not os.path.exists(os.path.join(moi_truong["raw"], "hospital_B"))
    dong = get_audit_logs(limit=1, db_path=moi_truong["db"])[0]
    assert (dong["ai"], dong["bang_nao"], dong["ket_qua"]) == ("benh_vien_A", "raw_patient_hospital_B", "DENIED")


def test_gia_lap_gui_loi_roi_gui_lai_ban_dung(moi_truong):
    g = GiaLap(moi_truong["staging"], moi_truong["raw"], moi_truong["trang_thai"], hat_giong=1, so_vien=2,
               it_nhat=10, nhieu_nhat=10, ty_le_loi=1.0, ty_le_sua=1.0)
    viec = g.nhip()
    assert sum("kèm lỗi" in v for v in viec) == 2
    cho_sua = list(g.trang_thai["cho_sua"])
    assert len(cho_sua) == 2 and all(c["nhip_sua"] in (2, 3, 4) for c in cho_sua)

    g.ty_le_loi = 0
    for _ in range(3):
        g.nhip()
    assert g.trang_thai["cho_sua"] == []                             # mọi đợt lỗi đã được gửi lại
    gui_lai = [s for s in get_submissions(db_path=moi_truong["db"]) if s["resubmission"]]
    assert {(s["hospital"], s["batch"]) for s in gui_lai} == {(c["vien"], c["dot"]) for c in cho_sua}
    # Bản gửi lại là dữ liệu đúng: không còn cột bị đổi tên / thiếu, checksum khác bản lỗi
    for c in cho_sua:
        cac_ban = [s["checksum"] for s in get_submissions(db_path=moi_truong["db"])
                   if (s["hospital"], s["batch"]) == (c["vien"], c["dot"])]
        assert len(set(cac_ban)) >= 2
    # Mỗi viện có 20 bệnh nhân, mỗi đợt 10: sau 4 nhịp đã gửi hết, trạng thái ghi lại được để chạy tiếp
    assert json.load(open(moi_truong["trang_thai"], encoding="utf-8"))["da_gui"] == {"A": 20, "B": 20}
    assert "Mọi bệnh viện đã gửi hết dữ liệu: không còn đợt mới" in g.nhip()


def test_tung_buoc_khong_co_viec_va_lan_chay_dang_do(moi_truong):
    from governance_client import provenance
    from pipeline import tung_buoc

    assert tung_buoc.ket_thuc("None") == tung_buoc.MA_BO_QUA            # cảm biến bỏ qua -> không có run_id
    run_id = provenance.start_run("pipeline_service", "đang chạy")
    assert tung_buoc.bat_dau("Airflow thử") == tung_buoc.MA_BO_QUA      # lần chạy khác còn dở
    provenance.finish_run(run_id, "FAILED")
    assert tung_buoc.bat_dau("Airflow thử") == 0


def test_api_bao_gui_tu_choi_duong_dan_vien_khac(moi_truong):
    """Qua API (token viện A): báo một tệp nằm ở hospital_B, hay loại lạ -> ValueError, audit DENIED, không ghi nhận."""
    from governance_api.cap_token_benh_vien import cap_token
    from governance_client.kho import to_catalog_path

    token = cap_token(["A"], 1)
    dot = "2026-12-06_09-00-00"
    sai = [
        {"loai": "patient", "duong_dan": to_catalog_path(os.path.join(moi_truong["raw"], "hospital_B", dot,
                                                                         "patient.csv")),
         "so_dong": 1, "checksum": "a" * 64},
        {"loai": "ghi_chu", "duong_dan": to_catalog_path(os.path.join(moi_truong["raw"], "hospital_A", dot,
                                                                         "ghi_chu.csv")),
         "so_dong": 1, "checksum": "a" * 64},
    ]
    for tep in sai:
        with ket_noi.voi_token(token["A"]), pytest.raises(ValueError):
            ket_noi.goi("ingest.submit", nguoi_gui="", ma_vien="A", dot=dot, cac_tep=[tep])
        dong = get_audit_logs(limit=1, db_path=moi_truong["db"])[0]
        assert (dong["ai"], dong["lam_gi"], dong["ket_qua"]) == ("benh_vien_A", "submit:raw", "DENIED")
    assert get_submissions(db_path=moi_truong["db"]) == []

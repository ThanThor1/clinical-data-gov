"""
Kiểm thử dashboard bằng streamlit.testing (chạy app không cần trình duyệt) trên DB tạm
đã có dữ liệu giả đi qua pipeline Spark. Tự bỏ qua nếu máy chưa cài streamlit hoặc chưa có Spark.
App nhiều trang (st.navigation): vào trang bằng AppTest.switch_page("app_pages/<tệp>.py").
"""

import os

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from catalog_access import get_audit_logs  # noqa: E402
from pipeline import inject_errors, run_pipeline  # noqa: E402

APP = os.path.join(os.path.dirname(__file__), "..", "app.py")
TRANG = ["tong_quan", "demo", "du_lieu_ai", "danh_muc", "quyen_cua_toi", "su_co", "nguon_goc", "lich_su", "audit"]


@pytest.fixture(scope="module")
def du_lieu(mt_dung_chung, spark):
    """DB tạm dùng chung cho cả file: 1 lần chạy sạch + 1 lần chạy có lỗi đổi tên cột ở viện B."""
    mt = mt_dung_chung
    run_pipeline.chay_mot_lan(spark, mt["db"], mt["raw"], mt["std"], mt["ai"])
    inject_errors.gay_loi("doi_ten", mt["raw"], mt["backup"], db_path=mt["db"])
    run_pipeline.chay_mot_lan(spark, mt["db"], mt["raw"], mt["std"], mt["ai"])
    return mt


@pytest.fixture
def mt(du_lieu):
    return du_lieu


@pytest.fixture(autouse=True)
def go_nguon_token_sau_test():
    """app.py đặt nguồn token theo phiên Streamlit cho CẢ tiến trình (ket_noi.dat_nguon_token): gỡ ra sau mỗi test,
    nếu không các test chạy sau trong cùng phiên pytest (pipeline, simulator) gửi token người dùng cũ -> 401."""
    from governance_client import ket_noi

    yield
    ket_noi.dat_nguon_token(None)


@pytest.fixture
def app(du_lieu, monkeypatch):
    import catalog_access.init_db as init_db
    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", du_lieu["db"])
    # Trang Demo gây / gỡ lỗi giả lập trên tầng raw của DB tạm, không đụng tới dữ liệu thật của repo
    monkeypatch.setattr(inject_errors, "RAW_DIR", du_lieu["raw"])
    monkeypatch.setattr(inject_errors, "BACKUP_DIR", du_lieu["backup"])
    at = AppTest.from_file(APP, default_timeout=120)
    at.run()
    assert not at.exception
    return at


def _mo_trang(at, trang, nguoi_dung="engineer_alice"):
    """Vào trang `trang` bằng phiên đã đăng nhập của `nguoi_dung` (form đăng nhập có test riêng bên dưới)."""
    from governance_api.xac_thuc import tao_token

    at.session_state["nguoi_dung"] = nguoi_dung
    at.session_state["token"] = tao_token(nguoi_dung)       # như sau khi đăng nhập qua governance-api
    at.run()
    assert any(b.label == "Đăng xuất" for b in at.button), "phiên bị đưa về form đăng nhập (token bị từ chối?)"
    if trang != "tong_quan":
        at.switch_page(f"app_pages/{trang}.py").run()
    assert not at.exception, at.exception
    return at


def _tieu_de(cac_alert):
    return [a.proto.title for a in cac_alert]


@pytest.mark.parametrize("trang", TRANG)
def test_moi_trang_hien_thi_khong_loi(app, trang):
    _mo_trang(app, trang)


@pytest.mark.parametrize("nguoi_dung, thay, khong_thay", [
    ("guest_charlie", ["danh_muc", "quyen_cua_toi"],
     ["demo", "du_lieu_ai", "su_co", "nguon_goc", "lich_su", "audit"]),
    ("researcher_bob", ["du_lieu_ai", "su_co", "lich_su"], ["audit", "demo"]),
    ("analyst_dave", ["du_lieu_ai", "su_co"], ["demo"]),
])
def test_menu_theo_vai_tro(app, nguoi_dung, thay, khong_thay):
    for trang in thay:
        _mo_trang(app, trang, nguoi_dung)
    for trang in khong_thay:
        with pytest.raises(ValueError):
            _mo_trang(app, trang, nguoi_dung)


def test_tong_quan_bao_du_lieu_hong_da_bi_chan(app):
    at = _mo_trang(app, "tong_quan")
    assert "Đã chặn dữ liệu hỏng, cần xử lý" in _tieu_de(at.warning)
    noi_dung = " ".join(m.value for m in at.markdown)
    assert "Bệnh viện đổi tên cột" in noi_dung                       # việc cần xử lý, tên dễ hiểu
    assert "ai_ready_encounters" in noi_dung                         # trạng thái gate3


def test_nha_nghien_cuu_doc_raw_bi_tu_choi_va_ghi_audit(app, mt):
    at = _mo_trang(app, "quyen_cua_toi", "researcher_bob")
    at.selectbox[0].set_value("raw_patient_hospital_B")
    at.button[0].click()
    at.run()
    assert "TỪ CHỐI TRUY CẬP" in _tieu_de(at.error)
    dong = get_audit_logs(db_path=mt["db"])[0]
    assert (dong["ai"], dong["bang_nao"], dong["ket_qua"]) == ("researcher_bob", "raw_patient_hospital_B", "DENIED")


def test_chuyen_vien_phan_tich_bi_an_cot_dinh_danh(app):
    at = _mo_trang(app, "quyen_cua_toi", "analyst_dave")
    at.selectbox[0].set_value("standardized_patients")
    at.button[0].click()
    at.run()
    assert "ĐƯỢC PHÉP" in _tieu_de(at.success)
    assert any("patient_id" in w.value for w in at.warning)
    assert "patient_id" not in at.dataframe[0].value.columns          # bảng vừa đọc (trước ma trận phân quyền)


def test_nha_nghien_cuu_khong_xem_duoc_audit_nhung_ky_su_thi_duoc(app):
    with pytest.raises(ValueError):
        _mo_trang(app, "audit", "researcher_bob")
    at = _mo_trang(app, "audit")
    assert "Sổ audit toàn vẹn" in _tieu_de(at.success)
    assert len(at.dataframe[0].value) > 0


def test_su_co_gom_theo_loai_va_chi_ra_lo(app):
    at = _mo_trang(app, "su_co")
    theo_loai = at.dataframe[0].value
    assert "Bệnh viện đổi tên cột" in set(theo_loai["loai"])
    danh_sach = at.dataframe[1].value
    doi_ten = danh_sach[danh_sach["error_type"] == "SCHEMA_COLUMN_RENAMED"]
    assert len(doi_ten) == 1 and doi_ten.iloc[0]["batch"].startswith("hospital_B/")
    assert doi_ten.iloc[0]["affected_table"] == "raw_patient_hospital_B"
    assert any(m.label == "Đang chặn dữ liệu" and int(m.value) > 0 for m in at.metric)


def test_su_co_bo_loc_trong_thi_chi_ra_noi_co_su_co(app):
    """Loại có trong ô chọn nhưng bị ô Mức / Trạng thái lọc hết: nói rõ ở đâu, bấm nút thì hiện ra."""
    at = _mo_trang(app, "su_co")
    assert "Thông tin" in at.pills(key="sc_muc").options
    at.selectbox(key="sc_loai").set_value("Bệnh viện đổi tên cột")
    at.pills(key="sc_muc").set_value(["Thông tin"]).run()
    assert not at.exception and any("trạng thái Đang mở, mức Chặn" in i.value for i in at.info)
    next(b for b in at.button if b.label == "Hiện các sự cố này").click().run()
    assert not at.exception and at.pills(key="sc_muc").value == ["Chặn"]
    assert set(at.dataframe[1].value["error_type"]) == {"SCHEMA_COLUMN_RENAMED"}


def test_lineage_khoa_noi_bang_hien_la_gian_tiep():
    """Khóa ghép bảng bị OpenLineage ghi DIRECT tới mọi cột: trang Nguồn gốc coi là gián tiếp, trừ cột tạo từ chính khóa."""
    import pandas as pd

    from dashboard import chung
    cot = ["source_table", "source_column", "target_table", "target_column", "transformation", "kind", "origin"]
    std, tu_dong = "standardized_patients", "tự động (OpenLineage): DIRECT/IDENTITY"
    canh = pd.DataFrame([("raw_vital_hospital_1", "patientunitstayid", std, "age", tu_dong, "direct", "openlineage"),
                         ("raw_patient_hospital_1", "age", std, "age", tu_dong, "direct", "openlineage"),
                         ("raw_patient_hospital_1", "patientunitstayid", std, "patient_id", tu_dong, "direct", "openlineage"),
                         ("raw_lab_hospital_1", "patientunitstayid", "standardized_labs", "patient_id", tu_dong, "direct",
                          "openlineage")], columns=cot)
    assert list(chung.khoa_noi_la_gian_tiep(canh)["kind"]) == ["indirect", "direct", "direct", "direct"]
    assert list(canh["kind"]) == ["direct"] * 4                   # không sửa dữ liệu gốc


def test_lineage_bang_khong_co_cot_bien_doi(app):
    at = _mo_trang(app, "nguon_goc")
    assert at.dataframe and all("transformation" not in d.value.columns for d in at.dataframe)
    assert "kind" not in at.dataframe[0].value.columns              # chỉ có quan hệ trực tiếp: không cần cột Loại
    at.toggle(key="ng_gian_tiep").set_value(True).run()
    assert not at.exception and "kind" in at.dataframe[0].value.columns


def test_provenance_kiem_tra_checksum(app):
    at = _mo_trang(app, "lich_su")
    # Phiên bản CŨ NHẤT của bảng AI-ready (mặc định) được tạo TRƯỚC khi viện B sửa file đợt 3 -> kiểm tra phải báo
    # file nguồn đã đổi
    at.selectbox[1].set_value(len(at.selectbox[1].options) - 1).run()
    at.button[0].click()
    at.run()
    assert "Có file không còn khớp provenance" in _tieu_de(at.error)
    # Bảng standardized tạo ở lần chạy sau (lô sửa đã bị chặn, không là nguồn) -> khớp
    at.selectbox[0].set_value("standardized_vitals").run()
    at.button[0].click()
    at.run()
    assert any("khớp checksum" in s.value for s in at.success)


def test_cay_provenance_an_lo_0_dong_va_hien_lai_duoc(app):
    at = _mo_trang(app, "lich_su")                                  # dữ liệu giả có sẵn các tệp chỉ có dòng tiêu đề
    gon = at.code[0].value
    assert "| 0 dòng" not in gon and "└─ lô #" in gon               # lô có dữ liệu vẫn còn
    ghi_chu = next(c.value for c in at.caption if "lô 0 dòng đang ẩn" in c.value)
    at.toggle(key="ls_lo_rong").set_value(True).run()
    du = at.code[0].value
    so_an = int(ghi_chu.split()[0])
    assert so_an > 0 and du.count("| 0 dòng (tệp rỗng từ nguồn)") == so_an
    assert du.count("└─ lô #") == gon.count("└─ lô #") + so_an      # không lô nào biến mất ngoài các lô đã báo


def test_tab_dot_gui_cho_biet_ket_qua_tung_tep(app, mt):
    from governance.provenance import record_batch
    from governance.tiep_nhan import record_platform_files

    # Hai tệp viện C gửi thêm: một tệp bị chặn, một tệp pipeline chưa xử lý (các tệp nạp sẵn đã qua cổng)
    for loai, ten in (("lab", "lab.csv"), ("vital", "vitalPeriodic.csv")):
        record_platform_files([{"ma_vien": "C", "dot": "dot-thu", "loai": loai, "duong_dan": f"raw/thu/{ten}", "so_dong": 7,
                                "checksum": f"thu-{loai}"}], db_path=mt["db"])
    record_batch("raw_lab_hospital_C", "Bệnh viện C", "hospital_C/dot-thu", "raw/thu/lab.csv", 7, "BLOCKED",
                 db_path=mt["db"], checksum="thu-lab")

    at = _mo_trang(app, "lich_su")
    at.selectbox(key="ls_gui_vien").set_value("C").run()
    assert not at.exception, at.exception
    gui = next(d.value for d in at.dataframe if "submitted_by" in d.value.columns)
    assert set(gui["hospital"]) == {"C"}
    thu = gui[gui["batch"] == "dot-thu"].set_index("table_name")["ket_qua"]
    assert dict(thu) == {"raw_lab_hospital_C": "Bị chặn", "raw_vital_hospital_C": "Chưa xử lý"}
    assert set(gui[gui["batch"] != "dot-thu"]["ket_qua"]) == {"Qua cổng"}


def test_chuyen_vien_phan_tich_khong_thay_tab_dot_gui(app):
    at = _mo_trang(app, "lich_su", "analyst_dave")
    assert len(at.tabs) == 2 and not any("Đợt gửi" in t.label for t in at.tabs)


# ---------------------------------------------------------------------------
# Đăng nhập bằng mật khẩu
# ---------------------------------------------------------------------------

def _dang_nhap(at, ten, mat_khau):
    at.text_input[0].input(ten)
    at.text_input[1].input(mat_khau)
    at.button[0].click()
    at.run()
    assert not at.exception, at.exception
    return at


def test_chua_dang_nhap_chi_thay_form(app):
    assert len(app.text_input) == 2 and not any(b.label == "Đăng xuất" for b in app.button)


def test_sai_mat_khau_bi_tu_choi_va_ghi_audit(app, mt):
    at = _dang_nhap(app, "researcher_bob", "mat-khau-sai")
    assert any("Sai tài khoản hoặc mật khẩu" in e.value for e in at.error)
    assert "nguoi_dung" not in at.session_state
    dong = get_audit_logs(db_path=mt["db"])[0]
    assert (dong["ai"], dong["lam_gi"], dong["ket_qua"]) == ("researcher_bob", "login", "DENIED")


def test_token_khong_hop_le_thi_ve_form_dang_nhap(app):
    app.session_state["nguoi_dung"] = "engineer_alice"
    app.session_state["token"] = "token-gia"                 # hết hạn / bị sửa: API trả 401
    app.run()
    assert not app.exception and "nguoi_dung" not in app.session_state and len(app.text_input) == 2


def test_dung_mat_khau_thi_vao_duoc(app, mt):
    at = _dang_nhap(app, "analyst_dave", "dave@2026")
    assert at.session_state["nguoi_dung"] == "analyst_dave"
    assert any("analyst_dave" in m.value for m in at.sidebar.markdown)
    assert any(b.label == "Đăng xuất" for b in at.button)
    dong = get_audit_logs(db_path=mt["db"])[0]
    assert (dong["ai"], dong["lam_gi"], dong["ket_qua"]) == ("analyst_dave", "login", "ALLOWED")


# ---------------------------------------------------------------------------
# Duyệt đổi tên cột trên trang Sự cố
# ---------------------------------------------------------------------------

def test_ky_su_duyet_doi_ten_cot_tren_dashboard(app, mt):
    from governance.schema_registry import get_schema_approvals

    at = _mo_trang(app, "su_co")
    next(b for b in at.button if b.label == "Duyệt đổi tên cột").click()
    at.run()
    assert not at.exception, at.exception
    assert any("Đã duyệt" in s.value for s in at.success)
    duyet = get_schema_approvals(db_path=mt["db"])
    assert [(a["table_name"], a["source_column"], a["target_column"], a["approved_by"]) for a in duyet] == [
        ("raw_patient_hospital_B", "weight", "admissionweight", "engineer_alice")]


def test_chuyen_vien_phan_tich_khong_duyet_duoc(app):
    at = _mo_trang(app, "su_co", "analyst_dave")
    assert any("không duyệt được" in i.value for i in at.info)
    assert not any(b.label == "Duyệt đổi tên cột" for b in at.button)


# ---------------------------------------------------------------------------
# Duyệt phiên bản code / hợp đồng làm lệch đầu ra trên trang Sự cố
# ---------------------------------------------------------------------------

def _lan_chay_bi_lech(mt, code_version=None):
    """Một lần chạy mà bộ phát hiện lệch báo cân nặng gấp đôi ở standardized_patients (cùng đầu vào)."""
    import json

    from catalog_access import audit_context
    from governance import pipeline_drift, provenance

    truoc = provenance.get_latest_version("standardized_patients", mt["db"])
    dau_vao = [("batch", b["id"]) for b in provenance.direct_input_batches(truoc["id"], mt["db"])]
    ho_so = json.loads(truoc["profile_json"])
    ho_so["cot"]["weight_kg"]["mean"] *= 2
    ho_so["cot"]["age"]["null_pct"] += 50
    ma = provenance.start_run("pipeline_service", "thử lệch đầu ra", mt["db"], code_version)
    with audit_context(run_id=ma, batch=""):
        pipeline_drift.check_pipeline_drift("standardized_patients", ho_so, dau_vao, mt["db"], code_version=code_version)
    provenance.finish_run(ma, db_path=mt["db"])
    return ma


def _nut(at, nhan):
    return next(b for b in at.button if b.label == nhan)


def _nhan_tab_duyet_code(at):
    return next(t.label for t in at.tabs if "Duyệt thay đổi code" in t.label)


def test_ky_su_duyet_phien_ban_code_tren_dashboard(app, mt):
    from governance.pipeline_drift import get_code_approvals

    ma = _lan_chay_bi_lech(mt, "code-thu")
    at = _mo_trang(app, "su_co")
    assert _nhan_tab_duyet_code(at).endswith("(1)")
    lech = next(d.value for d in at.dataframe if "chi_tiet" in d.value.columns)
    assert len(lech) == 2 and set(lech["bang"]) == {"standardized_patients"} and set(lech["muc"]) == {"Chặn"}
    assert any(ma in m.value for m in at.markdown)
    assert any("mọi bảng và mọi cột" in w.value for w in at.warning)

    o_ly_do, o_tich = "sc_ly_do_code_code-thu", "sc_da_xem_code_code-thu"
    assert at.text_input(key=o_ly_do).value == "" and at.checkbox(key=o_tich).value is False
    at.checkbox(key=o_tich).check()                                  # có tích, thiếu lý do
    _nut(at, "Duyệt phiên bản code").click()
    at.run()
    assert any("phải ghi lý do" in e.value for e in at.error) and get_code_approvals(mt["db"]) == []
    at.checkbox(key=o_tich).uncheck()                                # có lý do, chưa tích
    at.text_input(key=o_ly_do).input("cố ý đổi đơn vị")
    _nut(at, "Duyệt phiên bản code").click()
    at.run()
    assert any("tích ô xác nhận" in e.value for e in at.error) and get_code_approvals(mt["db"]) == []

    at.checkbox(key=o_tich).check()
    _nut(at, "Duyệt phiên bản code").click()
    at.run()
    assert not at.exception, at.exception
    assert any("Đã duyệt phiên bản code" in s.value for s in at.success)
    assert [(a["code_version"], a["approved_by"], a["reason"]) for a in get_code_approvals(mt["db"])] == [
        ("code-thu", "engineer_alice", "cố ý đổi đơn vị")]
    # Đã duyệt, chưa chạy lại: không còn form, không còn tính là đang chờ
    assert any("Đã duyệt, chờ lần chạy sau" in m.value for m in at.markdown)
    assert not any(b.label == "Duyệt phiên bản code" for b in at.button)
    assert _nhan_tab_duyet_code(at).endswith("(0)")
    da_duyet = next(d.value for d in at.dataframe if "phien_ban" in d.value.columns)
    assert list(da_duyet["phien_ban"]) == ["code-thu"] and list(da_duyet["loai"]) == ["code"]


def test_chi_hop_dong_doi_thi_duyet_phien_ban_hop_dong(app, mt, monkeypatch):
    from governance import pipeline_drift, provenance

    with monkeypatch.context() as mp:
        for mo_dun in (provenance, pipeline_drift):
            mp.setattr(mo_dun, "get_config_version", lambda: "hop-dong-thu")
        _lan_chay_bi_lech(mt)
    at = _mo_trang(app, "su_co")
    at.text_input(key="sc_ly_do_hop_dong_hop-dong-thu").input("đổi ngưỡng")
    at.checkbox(key="sc_da_xem_hop_dong_hop-dong-thu").check()
    _nut(at, "Duyệt phiên bản hợp đồng").click()
    at.run()
    assert not at.exception, at.exception
    assert [a["config_version"] for a in pipeline_drift.get_config_approvals(mt["db"])] == ["hop-dong-thu"]
    assert "hop-dong-thu" not in {a["code_version"] for a in pipeline_drift.get_code_approvals(mt["db"])}


def test_chuyen_vien_phan_tich_khong_thay_form_duyet_code(app, mt):
    _lan_chay_bi_lech(mt, "code-khac")
    at = _mo_trang(app, "su_co", "analyst_dave")
    assert any("không duyệt được thay đổi code" in i.value for i in at.info)
    assert not any(b.label.startswith("Duyệt phiên bản") for b in at.button)
    assert not any((t.key or "").startswith("sc_ly_do_code") for t in at.text_input)


# ---------------------------------------------------------------------------
# gate3 - Dữ liệu AI-ready
# ---------------------------------------------------------------------------

def test_trang_du_lieu_ai_hien_ket_luan_va_datasheet(app):
    at = _mo_trang(app, "du_lieu_ai")
    assert any(t.endswith("dùng được cho AI") for t in _tieu_de(at.success))
    # Bảng mặc định (ai_ready_vitals) là bảng sự kiện: không có kiểm tra nhãn (grain: event)
    assert "Nhãn" not in set(at.dataframe[0].value["nhom"])
    at.segmented_control(key="ai_bang").set_value("ai_ready_encounters").run()
    assert not at.exception, at.exception
    kiem_tra = at.dataframe[0].value
    assert {"Nhãn", "Học máy", "Danh tính"} <= set(kiem_tra["nhom"])
    assert any(m.label == "Số dòng" for m in at.metric)


# ---------------------------------------------------------------------------
# Chấp nhận rủi ro cho cảnh báo
# ---------------------------------------------------------------------------

def test_ky_su_chap_nhan_rui_ro_cho_canh_bao(app, mt):
    from governance.violation_engine import get_acknowledgements, get_violations

    at = _mo_trang(app, "su_co")
    at.segmented_control(key="sc_trang_thai").set_value("Đang mở")
    at.pills(key="sc_muc").set_value(["Cảnh báo"]).run()
    assert not at.exception, at.exception
    ma = int(at.dataframe[1].value.iloc[0]["id"])                    # dòng đầu danh sách (đang được xem)
    at.text_input(key="sc_ly_do_mot").input("đặc điểm thật của dữ liệu nguồn")
    next(b for b in at.button if b.label == "Chấp nhận rủi ro").click()
    at.run()
    assert not at.exception, at.exception
    assert any("Đã chấp nhận rủi ro" in s.value for s in at.success)
    assert next(v for v in get_violations(mt["db"]) if v["id"] == ma)["status"] == "ACKNOWLEDGED"
    assert get_acknowledgements(mt["db"])[0]["acknowledged_by"] == "engineer_alice"


# ---------------------------------------------------------------------------
# Demo trực tiếp: gây lỗi giả lập rồi khôi phục (không chạy pipeline trong test)
# ---------------------------------------------------------------------------

def test_demo_gay_loi_roi_khoi_phuc(app, mt):
    from governance.provenance import file_checksum
    from governance.tiep_nhan import latest_submissions
    from governance_client.kho import to_catalog_path

    at = _mo_trang(app, "demo")
    # Fixture đã gây lỗi đổi tên cột cho viện B (không khôi phục): trang nhận ra viện đang có lỗi
    assert any("Viện B" in m.value for m in at.markdown)
    at.pills(key="demo_loai").set_value("nhip_tim_500").run()
    vien = next(b for b in at.button if b.label.startswith("Làm hỏng dữ liệu viện")).label.rsplit(" ", 1)[-1]
    next(b for b in at.button if b.label.startswith("Làm hỏng dữ liệu viện")).click()
    at.run()
    assert not at.exception, at.exception
    assert any("Đã gây lỗi" in s.value for s in at.success)
    goc = os.path.join(mt["backup"], f"hospital_{vien}", "vitalPeriodic.csv")
    dot_3 = inject_errors.get_batch_3_dir(vien, mt["raw"])
    tep = os.path.join(dot_3, "vitalPeriodic.csv")
    assert file_checksum(goc) != file_checksum(tep)
    assert latest_submissions(mt["db"])[to_catalog_path(tep)] == file_checksum(tep)      # đã báo gửi: pipeline sẽ xử lý

    at.button(key=f"demo_go_{vien}").click()
    at.run()
    assert not at.exception, at.exception
    assert file_checksum(goc) == file_checksum(tep) == latest_submissions(mt["db"])[to_catalog_path(tep)]
    assert any("Đã khôi phục" in s.value for s in at.success)


def test_danh_muc_nguon_va_anh_xa(app, du_lieu):
    """Tab Nguồn và ánh xạ: bảng ánh xạ, cột khác nghĩa, các đợt gửi tệp gốc kèm trạng thái; chỉ đọc metadata."""
    from governance import tiep_nhan_goc

    dot = "2026-12-06_09-00-00"
    ten_tep = {"records": "set-a.tar.gz", "outcomes": "Outcomes-a.txt"}
    tiep_nhan_goc.record_source_submission("benh_vien_c2012", "c2012", dot, [
        {"loai": loai, "checksum": "b" * 64, "duong_dan": tiep_nhan_goc.duong_dan_tep_goc("c2012", dot, ten, "b" * 64)}
        for loai, ten in ten_tep.items()], db_path=du_lieu["db"])
    dong = tiep_nhan_goc.get_source_submissions(db_path=du_lieu["db"])
    tiep_nhan_goc.finish_source_batch([d["id"] for d in dong], "FAILED", "tệp bị cắt cụt", db_path=du_lieu["db"])

    at = _mo_trang(app, "danh_muc", "guest_charlie")
    assert at.selectbox(key="dm_nguon_anh_xa").value == "challenge2012"
    bang = {tuple(b.value.columns): b.value for b in at.dataframe}
    anh_xa = next(b for c, b in bang.items() if "tham_so" in c)
    can_nang = anh_xa[anh_xa["cot"] == "admissionweight"].iloc[0]
    assert (can_nang["tham_so"], can_nang["bang"]) == ("Weight", "raw_patient_hospital_c2012")
    assert "first" in can_nang["cach_doi"]
    assert set(next(b for c, b in bang.items() if "nghia_nguon" in c)["cot"]) == {"unitdischargestatus", "sao2", "gcs"}
    gui = next(b for c, b in bang.items() if "file_path" in c and "details" in c)
    assert set(gui["status"]) == {"Lỗi"} and set(gui["details"]) == {"tệp bị cắt cụt"}
    # Nguồn đúng lược đồ chuẩn: không có bảng ánh xạ
    at.selectbox(key="dm_nguon_anh_xa").select("eicu_demo").run()
    assert not at.exception and not any("tham_so" in b.value.columns for b in at.dataframe)

"""
Trang Cấu hình của dashboard (streamlit.testing, không cần Spark): chỉ kỹ sư dữ liệu thấy; kiểm tra, lưu kèm lý do,
so sánh, khôi phục; phân quyền không lộ mật khẩu băm; thêm tài khoản bằng form.
"""

import os

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from catalog_access.auth import authenticate  # noqa: E402
from governance import config_store  # noqa: E402
from governance_api.xac_thuc import tao_token  # noqa: E402

APP = os.path.join(os.path.dirname(__file__), "..", "app.py")
HD = "standardized_patients.yaml"


@pytest.fixture
def at(db_path, monkeypatch):
    import catalog_access.init_db as init_db

    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", db_path)
    monkeypatch.delenv("GOVERNANCE_API_URL", raising=False)
    from governance_client import ket_noi

    # app.py đặt nguồn token cho cả tiến trình; trả lại như cũ sau test để test khác (pipeline, simulator) dùng token
    # dịch vụ như bình thường
    monkeypatch.setattr(ket_noi, "_NGUON_TOKEN", ket_noi._NGUON_TOKEN)
    return AppTest.from_file(APP, default_timeout=60)


def _vao(at, nguoi="engineer_alice"):
    at.session_state["nguoi_dung"] = nguoi
    at.session_state["token"] = tao_token(nguoi)
    at.run()
    assert not at.exception, at.exception
    return at


def _trang_cau_hinh(at):
    at.switch_page("app_pages/cau_hinh.py").run()
    assert not at.exception, at.exception
    return at


def _chu(cac):
    return " ".join(str(x.value) for x in cac)


@pytest.mark.parametrize("nguoi", ["researcher_bob", "analyst_dave", "guest_charlie"])
def test_vai_tro_khac_khong_thay_trang_cau_hinh(at, nguoi):
    """Trang không có trong menu (không đăng ký với st.navigation); API cũng từ chối (test_cau_hinh.py)."""
    _vao(at, nguoi)
    with pytest.raises(ValueError, match="Could not find a navigation page"):
        at.switch_page("app_pages/cau_hinh.py")


def test_sua_hop_dong_kiem_tra_luu_so_sanh_khoi_phuc(at, db_path):
    goc = config_store.get_document("contracts", HD, db_path=db_path)
    _trang_cau_hinh(_vao(at))
    at.selectbox(key="ch_ten_contracts").select(HD).run()
    o = at.text_area[0]
    assert o.value == goc["content"]

    o.input("name: [x\n").run()
    at.button[0].click().run()                                  # Kiểm tra
    assert "YAML sai cú pháp" in _chu(at.error)
    assert config_store.get_document("contracts", HD, db_path=db_path)["version"] == goc["version"]

    moi = goc["content"].replace("description:", "description: SỬA", 1) if "description:" in goc["content"] \
        else goc["content"] + "description: SỬA\n"
    at.text_area[0].input(moi).run()
    at.button[0].click().run()
    assert "Hợp lệ" in _chu(at.success) and "dựng lại toàn bộ" in _chu(at.warning)

    at.text_input(key=f"ch_ly_do_ch_o_contracts_{HD}_{goc['version']}").input("thêm mô tả")
    next(b for b in at.button if b.label == "Lưu phiên bản mới").click().run()
    assert not at.exception, at.exception
    assert f"v{goc['version'] + 1}" in _chu(at.success) and "dựng lại toàn bộ" in _chu(at.info)
    hien = config_store.get_document("contracts", HD, db_path=db_path)
    assert hien["content"] == moi and hien["note"] == "thêm mô tả" and hien["created_by"] == "engineer_alice"

    at.segmented_control(key="ch_viec").set_value("Lịch sử và so sánh").run()
    assert not at.exception, at.exception
    assert "dòng thêm" in " ".join(m.value for m in at.markdown)
    at.text_input(key=f"ch_ly_do_kp_contracts_{HD}").input("quay lại")
    next(b for b in at.button if b.label == "Khôi phục thành phiên bản mới").click().run()
    hien = config_store.get_document("contracts", HD, db_path=db_path)
    assert hien["version"] == goc["version"] + 2 and hien["content"] == goc["content"]
    assert hien["note"].startswith(f"Khôi phục v{goc['version']}")


def test_phan_quyen_khong_lo_mat_khau_va_them_tai_khoan(at, db_path):
    _trang_cau_hinh(_vao(at))
    at.segmented_control(key="ch_loai").set_value("policies").run()
    assert not at.exception, at.exception
    toan_bo = str(at.get("dataframe")[0].value.to_dict()) + _chu(at.markdown) + _chu(at.caption)
    assert "pbkdf2" not in toan_bo

    them = [t for t in at.text_input]
    them[0].input("engineer_binh")
    them[1].input("binh@2026x")
    them[2].input("binh@2026x")
    next(b for b in at.button if b.label == "Thêm tài khoản").click().run()
    assert not at.exception, at.exception
    assert "Đã thêm tài khoản engineer_binh" in _chu(at.success)
    assert authenticate("engineer_binh", "binh@2026x", db_path=db_path)

    at.segmented_control(key="ch_phan").set_value("Vai trò (YAML)").run()
    assert not at.exception, at.exception
    assert "pbkdf2" not in at.text_area[0].value and "engineer_binh" in at.text_area[0].value

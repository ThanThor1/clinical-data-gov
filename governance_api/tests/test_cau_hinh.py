"""
Quản trị cấu hình qua governance-api (governance/config_admin.py): chỉ kỹ sư dữ liệu, kiểm tra trước khi lưu, lưu kèm
lý do, khôi phục, mật khẩu băm không bao giờ trả về bên gọi, quản lý tài khoản bằng thao tác riêng.
"""

import warnings

import pytest
import yaml

with warnings.catch_warnings():
    warnings.simplefilter("ignore")
    from fastapi.testclient import TestClient

from catalog_access import get_audit_logs
from catalog_access.auth import authenticate
from governance import config_admin, config_store
from governance_api.app import create_app
from governance_api.xac_thuc import tao_token

HD = "standardized_patients.yaml"


@pytest.fixture
def api(db_path, monkeypatch):
    import catalog_access.init_db as init_db

    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", db_path)
    return TestClient(create_app(db_path, ma_dich_vu="dv", bat_nhat_ky=True), raise_server_exceptions=False)


def _goi(api, thao_tac, nguoi="engineer_alice", **than):
    return api.post(f"/api/v1/config/{thao_tac}", json=than, headers={"Authorization": f"Bearer {tao_token(nguoi)}"})


def _kq(phan_hoi):
    assert phan_hoi.status_code == 200, phan_hoi.text
    return phan_hoi.json()["ket_qua"]


@pytest.mark.parametrize("nguoi", ["researcher_bob", "analyst_dave", "benh_vien_A"])
def test_chi_ky_su_du_lieu_xem_va_sua_duoc(api, db_path, nguoi):
    """Bệnh viện có can_write (ghi raw) nhưng không được sửa cấu hình; từ chối được ghi audit."""
    assert _goi(api, "history", nguoi, kind="contracts").status_code == 403
    assert _goi(api, "get", nguoi, kind="policies", name="policies.yaml").status_code == 403
    assert _goi(api, "put", nguoi, kind="contracts", name=HD, content="x: 1\n", note="thử").status_code == 403
    assert _goi(api, "user_password", nguoi, ten=nguoi, mat_khau="12345678").status_code == 403
    dong = get_audit_logs(db_path=db_path)[0]
    assert (dong["ai"], dong["ket_qua"]) == (nguoi, "DENIED")


def test_doc_phan_quyen_khong_kem_mat_khau_bam(api, db_path):
    goc = config_store.get_document("policies", "policies.yaml", db_path=db_path)["content"]
    assert "pbkdf2_sha256$" in goc
    tl = _kq(_goi(api, "get", kind="policies", name="policies.yaml"))
    assert "pbkdf2_sha256$" not in tl["content"] and "passwords" not in yaml.safe_load(tl["content"])
    assert yaml.safe_load(tl["content"])["users"] == yaml.safe_load(goc)["users"]


def test_kiem_tra_khong_luu_va_bao_loi_cu_phap(api, db_path):
    truoc = config_store.get_document("contracts", HD, db_path=db_path)["version"]
    kq = _kq(_goi(api, "validate", kind="contracts", name=HD, content="name: [x\n"))
    assert not kq["hop_le"] and "dòng" in kq["loi"]
    kq = _kq(_goi(api, "validate", kind="contracts", name=HD, content="name: x\n"))
    assert not kq["hop_le"] and "thiếu trường" in kq["loi"]
    goc = config_store.get_document("contracts", HD, db_path=db_path)["content"]
    kq = _kq(_goi(api, "validate", kind="contracts", name=HD, content=goc))
    assert kq["hop_le"] and kq["khong_doi"] and any("dựng lại toàn bộ" in c for c in kq["canh_bao"])
    assert config_store.get_document("contracts", HD, db_path=db_path)["version"] == truoc


def test_luu_can_ly_do_bao_dung_lai_roi_khoi_phuc(api, db_path):
    goc = config_store.get_document("contracts", HD, db_path=db_path)
    du_lieu = yaml.safe_load(goc["content"])
    du_lieu["description"] = "mô tả mới"
    moi = yaml.safe_dump(du_lieu, allow_unicode=True, sort_keys=False)
    assert _goi(api, "put", kind="contracts", name=HD, content=moi, note=" ").status_code == 400
    kq = _kq(_goi(api, "put", kind="contracts", name=HD, content=moi, note="sửa mô tả"))
    assert kq["version"] == goc["version"] + 1 and kq["dung_lai"] and kq["config_version"]
    # Lưu lại y nguyên: không tạo phiên bản
    assert _kq(_goi(api, "put", kind="contracts", name=HD, content=moi, note="lần nữa"))["version"] is None
    # Khôi phục = lưu nội dung bản cũ thành phiên bản mới
    cu = _kq(_goi(api, "get", kind="contracts", name=HD, version=goc["version"]))["content"]
    kq = _kq(_goi(api, "put", kind="contracts", name=HD, content=cu, note=f"Khôi phục v{goc['version']}"))
    assert kq["version"] == goc["version"] + 2
    hien = config_store.get_document("contracts", HD, db_path=db_path)
    assert hien["content"] == goc["content"] and hien["created_by"] == "engineer_alice"
    ls = _kq(_goi(api, "history", kind="contracts", name=HD))
    assert [h["version"] for h in ls][:3] == [goc["version"] + 2, goc["version"] + 1, goc["version"]]


def test_so_nguon_kiem_tra_ca_so(api, db_path):
    """Thêm một nguồn thứ hai 'hospitals: default' làm sổ có hai nguồn mặc định -> không lưu."""
    noi_dung = "name: nguon_moi\nsystem: X\nformat: csv_wide\nhospitals: default\n"
    kq = _kq(_goi(api, "validate", kind="sources", name="nguon_moi.yaml", content=noi_dung))
    assert not kq["hop_le"] and "đúng một nguồn" in kq["loi"]
    assert _goi(api, "put", kind="sources", name="nguon_moi.yaml", content=noi_dung, note="x").status_code == 400
    assert _goi(api, "put", kind="sources", name="../thoat.yaml", content=noi_dung, note="x").status_code == 400


def test_sua_phan_quyen_bang_yaml_giu_nguyen_mat_khau(api, db_path):
    tl = _kq(_goi(api, "get", kind="policies", name="policies.yaml"))
    moi = tl["content"].replace('display_name: "Khách xem"', 'display_name: "Khách"')
    assert _kq(_goi(api, "put", kind="policies", name="policies.yaml", content=moi, note="đổi tên"))["version"]
    assert authenticate("engineer_alice", "alice@2026", db_path=db_path)
    assert config_admin.doc_mat_khau(config_store.get_document("policies", "policies.yaml", db_path=db_path)
                                     ["content"]).keys() >= {"engineer_alice", "researcher_bob"}
    # Gửi kèm mục passwords -> từ chối
    lach = moi + "passwords:\n  engineer_alice: pbkdf2_sha256$1$00$00\n"
    assert _goi(api, "put", kind="policies", name="policies.yaml", content=lach, note="x").status_code == 400
    # Tự khóa mình (không còn kỹ sư dữ liệu nào) -> từ chối
    khoa = moi.replace("engineer_alice: data_engineer", "engineer_alice: guest")
    kq = _kq(_goi(api, "validate", kind="policies", name="policies.yaml", content=khoa))
    assert not kq["hop_le"] and "ít nhất một tài khoản" in kq["loi"]


def test_them_doi_vai_tro_dat_mat_khau_xoa_tai_khoan(api, db_path):
    assert _goi(api, "user_set", ten="engineer_binh", vai_tro="data_engineer", mat_khau="ngan").status_code == 400
    assert _goi(api, "user_set", ten="engineer_binh", vai_tro="khong_co", mat_khau="binh@2026x").status_code == 400
    _kq(_goi(api, "user_set", ten="Engineer_Binh", vai_tro="analyst", mat_khau="binh@2026x"))
    assert authenticate("engineer_binh", "binh@2026x", db_path=db_path)
    ds = {t["ten"]: t for t in _kq(_goi(api, "users"))["tai_khoan"]}
    assert ds["engineer_binh"]["vai_tro"] == "analyst" and ds["engineer_binh"]["co_mat_khau"]
    assert "pbkdf2" not in str(_kq(_goi(api, "users")))

    _kq(_goi(api, "user_set", ten="engineer_binh", vai_tro="data_engineer"))
    _kq(_goi(api, "user_password", ten="engineer_binh", mat_khau="mat-khau-moi"))
    assert not authenticate("engineer_binh", "binh@2026x", db_path=db_path)
    assert authenticate("engineer_binh", "mat-khau-moi", db_path=db_path)

    # Chú thích của người viết policies.yaml vẫn còn sau các lần sửa bằng form
    noi_dung = config_store.get_document("policies", "policies.yaml", db_path=db_path)["content"]
    assert "# 1. Kỹ sư dữ liệu" in noi_dung and "engineer_binh: data_engineer" in noi_dung

    assert _goi(api, "user_remove", ten="engineer_alice").status_code == 400      # không tự xóa mình
    _kq(_goi(api, "user_remove", ten="engineer_binh"))
    assert not authenticate("engineer_binh", "mat-khau-moi", db_path=db_path)
    noi_dung = config_store.get_document("policies", "policies.yaml", db_path=db_path)["content"]
    assert "engineer_binh" not in noi_dung
    hanh_dong = [d["lam_gi"] for d in get_audit_logs(db_path=db_path, limit=50)]
    assert "config_user_remove:engineer_binh" in hanh_dong and "config_user_password:engineer_binh" in hanh_dong


def test_an_va_gan_mat_khau_tren_van_ban():
    van_ban = ("roles:\n  a: {}\n# chú thích users\nusers:\n  x: a  # ghi chú\n\n"
               "# Mật khẩu\n# dòng 2\npasswords:\n  x: pbkdf2_sha256$1$aa$bb\n\ndefault_role: a\n")
    an = config_admin.an_mat_khau(van_ban)
    assert "passwords" not in an and "Mật khẩu" not in an and "default_role: a" in an and "# chú thích users" in an
    lai = config_admin.gan_mat_khau(an, {"x": "pbkdf2_sha256$1$aa$bb", "da_xoa": "pbkdf2_sha256$1$cc$dd"})
    assert yaml.safe_load(lai)["passwords"] == {"x": "pbkdf2_sha256$1$aa$bb"}
    them = config_admin._dat_dong_users(an, "y", "a")
    assert yaml.safe_load(them)["users"] == {"x": "a", "y": "a"} and "# chú thích users" in them

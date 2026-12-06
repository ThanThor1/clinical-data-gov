"""
Kiểm thử governance-api qua HTTP (FastAPI TestClient trên DB tạm): xác thực, phân loại quyền của thao tác, danh tính
lấy từ token chứ không từ nội dung yêu cầu, nhận sự kiện OpenLineage, kho cấu hình có phiên bản.
"""

import warnings

import pytest

with warnings.catch_warnings():
    warnings.simplefilter("ignore")
    from fastapi.testclient import TestClient

from catalog_access import get_audit_logs
from governance_api.app import create_app
from governance_api.xac_thuc import tao_token

TOKEN_DV = "token-dich-vu-thu"


@pytest.fixture
def api(db_path, monkeypatch):
    import catalog_access.init_db as init_db

    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", db_path)    # cấu hình (hợp đồng, phân quyền) đọc từ DB này
    return TestClient(create_app(db_path, ma_dich_vu=TOKEN_DV, bat_nhat_ky=True), raise_server_exceptions=False)


def _tieu_de(token):
    return {"Authorization": f"Bearer {token}"}


def test_suc_khoe_khong_can_token(api):
    kq = api.get("/api/v1/health").json()
    assert kq["trang_thai"] == "ok" and kq["db"] in ("sqlite", "postgresql") and kq["so_thao_tac"] > 50


def test_dang_nhap_dung_sai_va_ghi_audit(api, db_path):
    assert api.post("/api/v1/auth/login", json={"nguoi_dung": "researcher_bob", "mat_khau": "sai"}).status_code == 401
    kq = api.post("/api/v1/auth/login", json={"nguoi_dung": " Engineer_Alice ", "mat_khau": "alice@2026"}).json()
    assert kq["ket_qua"]["nguoi_dung"] == "engineer_alice" and kq["ket_qua"]["token"]
    dong = [(d["ai"], d["lam_gi"], d["ket_qua"]) for d in get_audit_logs(db_path=db_path)[:2]]
    assert dong == [("engineer_alice", "login", "ALLOWED"), ("researcher_bob", "login", "DENIED")]


def test_thieu_hoac_sai_token_bi_401(api):
    assert api.post("/api/v1/catalog/list", json={}).status_code == 401
    assert api.post("/api/v1/catalog/list", json={}, headers=_tieu_de("gia.mao")).status_code == 401
    assert api.post("/api/v1/catalog/list", json={}, headers=_tieu_de(tao_token("bob", -10))).status_code == 401


def test_nguoi_dung_khong_goi_duoc_thao_tac_cua_dich_vu(api):
    token = tao_token("engineer_alice")
    phan_hoi = api.post("/api/v1/provenance/start_run", json={"actor": "x"}, headers=_tieu_de(token))
    assert phan_hoi.status_code == 403
    assert api.post("/api/v1/provenance/start_run", json={"actor": "pipeline_service"},
                    headers=_tieu_de(TOKEN_DV)).status_code == 200


def test_danh_tinh_lay_tu_token_khong_tu_noi_dung(api, db_path):
    """researcher_bob khai là engineer_alice trong nội dung: API vẫn quyết định theo token (bob) và ghi audit bob."""
    phan_hoi = api.post("/api/v1/access/decide", headers=_tieu_de(tao_token("researcher_bob")),
                        json={"nguoi_dung": "engineer_alice", "bang": "raw_patient_hospital_A", "action": "read"})
    assert phan_hoi.status_code == 403 and phan_hoi.json()["loi"] == "AccessDenied"
    dong = get_audit_logs(db_path=db_path)[0]
    assert (dong["ai"], dong["bang_nao"], dong["ket_qua"]) == ("researcher_bob", "raw_patient_hospital_A", "DENIED")


def test_tham_so_db_path_bi_bo_qua(api, tmp_path):
    """Bên gọi không chọn được DB / tệp cấu hình của nền tảng."""
    lam_gia = str(tmp_path / "khac.db")
    phan_hoi = api.post("/api/v1/catalog/list", json={"db_path": lam_gia}, headers=_tieu_de(TOKEN_DV))
    assert phan_hoi.status_code == 200 and not (tmp_path / "khac.db").exists()


def test_xem_audit_theo_vai_tro(api):
    assert api.post("/api/v1/audit/logs", json={}, headers=_tieu_de(tao_token("researcher_bob"))).status_code == 403
    assert api.post("/api/v1/audit/logs", json={}, headers=_tieu_de(tao_token("engineer_alice"))).status_code == 200


def test_nhan_su_kien_openlineage_chi_tu_dich_vu(api):
    su_kien = {"eventType": "COMPLETE", "eventTime": "2026-12-06T00:00:00Z", "run": {"runId": "r1"},
               "job": {"namespace": "clinical", "name": "job"}, "inputs": [],
               "outputs": [{"namespace": "file", "name": "/lake/std/standardized_patients",
                            "facets": {"columnLineage": {"fields": {"age": {"inputFields": []}}}}}]}
    assert api.post("/api/v1/lineage", json=su_kien, headers=_tieu_de(tao_token("engineer_alice"))).status_code == 403
    assert api.post("/api/v1/lineage", json=su_kien, headers=_tieu_de(TOKEN_DV)).status_code == 200
    tim = api.post("/api/v1/lineage/find_event", headers=_tieu_de(TOKEN_DV),
                   json={"duong_dan": "/lake/std/standardized_patients", "sau_id": 0}).json()["ket_qua"]
    assert tim and tim["run"]["runId"] == "r1"


def test_sua_cau_hinh_co_phien_ban_va_kiem_quyen(api, db_path):
    import yaml

    from governance import config_store

    goc = config_store.get_document("contracts", "standardized_patients.yaml", db_path=db_path)
    du_lieu = yaml.safe_load(goc["content"])
    du_lieu["description"] = "mô tả mới"
    noi_dung = yaml.safe_dump(du_lieu, allow_unicode=True, sort_keys=False)
    than = {"kind": "contracts", "name": "standardized_patients.yaml", "content": noi_dung, "note": "sửa mô tả"}

    assert api.post("/api/v1/config/put", json=than,
                    headers=_tieu_de(tao_token("researcher_bob"))).status_code == 403
    kq = api.post("/api/v1/config/put", json=than, headers=_tieu_de(tao_token("engineer_alice"))).json()["ket_qua"]
    assert kq["version"] == goc["version"] + 1
    lich_su = config_store.document_history("contracts", "standardized_patients.yaml", db_path=db_path)
    assert [h["version"] for h in lich_su][:2] == [goc["version"] + 1, goc["version"]]
    assert lich_su[0]["created_by"] == "engineer_alice"
    # Hợp đồng thiếu trường bắt buộc -> 400, không ghi phiên bản
    hong = api.post("/api/v1/config/put", headers=_tieu_de(tao_token("engineer_alice")),
                    json={**than, "content": "name: x\n"})
    assert hong.status_code == 400
    assert config_store.get_document("contracts", "standardized_patients.yaml", db_path=db_path)["version"] == kq["version"]

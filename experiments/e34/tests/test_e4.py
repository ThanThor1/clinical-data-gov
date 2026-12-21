import csv
import types

import pytest

from experiments.chung.khung import them_dong
from experiments.e34 import can_thiep_so, chay_e4, phan_tich_e4


@pytest.fixture
def so_db(db_path):
    from catalog_access.audit import log_event

    for i in range(60):
        log_event(f"nguoi_{i % 7}", "read:raw", f"raw_lab_hospital_{i}", "DENIED" if i % 3 else "ALLOWED", db_path=db_path)
    return db_path


@pytest.mark.parametrize("kieu", list(can_thiep_so.CAC_KIEU))
def test_can_thiep_so(kieu, so_db, tmp_path):
    from catalog_access.audit import verify_audit_chain

    kq = [chay_e4.thu_can_thiep(so_db, str(tmp_path), kieu, s) for s in chay_e4.CAC_VI_TRI]
    assert len({d["mo_ta"] for d in kq}) > 1                                      # vị trí khác nhau theo seed
    if kieu == "xoa_n_dong_cuoi_sua_sequence":
        assert not any(d["phat_hien"] for d in kq)                                # hạn chế đã biết: băm cuối không được neo
    else:
        assert all(d["phat_hien"] and d["dung_dong"] for d in kq), kq
    assert verify_audit_chain(so_db)["ok"] and verify_audit_chain(so_db)["so_dong"] == 60
    assert not (tmp_path / "ban_sao_so.db").exists()


def test_cham_sai_dong():
    k = can_thiep_so.cham({"ok": False, "dong_loi": 9, "ly_do": ""}, {5, 6})
    assert k["phat_hien"] and not k["dung_dong"] and k["dong_dung"] == "5|6"


@pytest.fixture(scope="module")
def kho_nho(tmp_path_factory):
    """Kho local nhỏ (3 viện raw đủ 4 loại bảng, 6 bảng Delta một dòng) đăng ký trong DB mặc định của phiên test."""
    import pandas as pd
    import pyarrow as pa
    from deltalake import write_deltalake

    from catalog_access import init_db
    from governance_client.catalog import register_dataset
    from governance_client.hop_dong import catalog_metadata, find_contract

    goc = tmp_path_factory.mktemp("kho")
    init_db.init_database(init_db.DEFAULT_DB_PATH, seed_sample_data=False)

    def dang_ky(bang, tang, duong):
        register_dataset(bang, hospital="x", tier=tang, owner="x", registered_by="pipeline_service", file_path=str(duong),
                         row_count=2, **catalog_metadata(bang))

    for v in ("9001", "9002", "c2012"):
        for loai in chay_e4.LOAI_RAW:
            bang = f"raw_{loai}_hospital_{v}"
            for dot in "ab":
                t = goc / "raw" / v / dot
                t.mkdir(parents=True, exist_ok=True)
                pd.DataFrame({c: ["1"] for c in find_contract(bang)["columns"]}).to_csv(t / f"{loai}.csv", index=False)
            dang_ky(bang, "raw", goc / "raw" / v / "*" / f"{loai}.csv")
    for bang in (*chay_e4.BANG_STD, *chay_e4.BANG_AI):
        write_deltalake(str(goc / bang), pa.table({c: ["1"] for c in find_contract(bang)["columns"]}))
        dang_ky(bang, bang.rsplit("_", 1)[0], goc / bang)
    return types.SimpleNamespace(db=init_db.DEFAULT_DB_PATH, thu_muc=str(goc))


def _csv(thu_muc, kq):
    for ten, dong in kq.items():
        them_dong(str(thu_muc / ten), [{"don_vi": "x", **d} for d in dong])


def test_ma_tran_va_phan_tich(kho_nho, tmp_path):
    kq = chay_e4.ma_tran(kho_nho, 2)
    dong = kq["E4_phan_quyen.csv"]
    assert {d["vai_tro"] for d in dong} >= {"data_engineer", "analyst", "researcher", "guest", "hospital_submitter"}
    assert len(dong) == len({d["tai_khoan"] for d in dong}) * (3 * 4 + 6) * 2
    sai = [d for d in dong if not d["dung"] or not d["audit_dung"] or d["an_dung"] is False]
    assert not sai, sai[:3]
    assert any(d["doc_that"] and d["an_thuc_te"] for d in dong)
    _csv(tmp_path, kq)
    k = phan_tich_e4.phan_tich(str(tmp_path), True)["phan_quyen"]
    assert k["ty_le_dung"] == 1 and k["to_hop_sai"] == [] and k["an_cot"]["co_dong_mask"] == 3


def test_thu_mot_phat_hien_ket_qua_khac_oracle(kho_nho):
    """Oracle đổi luật thì phép so phải báo sai: bảo đảm phép chấm không phải lúc nào cũng đúng."""
    from experiments.e34 import oracle

    cs = oracle.doc_chinh_sach()
    cs["roles"]["researcher"]["allowed_tiers"] = ["standardized"]
    d = chay_e4.thu_mot(kho_nho.db, cs, oracle.doc_hop_dong(), "researcher_bob", "ai_ready_labs", "read", False, [])
    assert d["mong_doi"] is False and d["thuc_te"] is True and not d["dung"] and not d["audit_dung"]


def test_do_tre_trong_tien_trinh(kho_nho, tmp_path):
    cau = chay_e4.cac_cau_hoi(["9001"])
    for che_do in ("ham", "trong_tien_trinh"):
        dong = chay_e4.do_tre(che_do, cau, 16)
        assert len(dong) == 16 + chay_e4.LAM_NONG
        assert {d["cho_phep"] for d in dong} == {True, False}
        _csv(tmp_path, {"E4_do_tre.csv": dong})
    k = phan_tich_e4.phan_tich(str(tmp_path))["do_tre_ms"]
    assert k["ham"]["so_lan"] == 16 and k["ham"]["p50"] <= k["ham"]["p99"]


def test_chon_vien_raw():
    bang = [f"raw_{x}_hospital_{v}" for v in ("1", "2", "3", "c2012") for x in chay_e4.LOAI_RAW] + ["raw_lab_hospital_9"]
    v = chay_e4.chon_vien_raw(bang, 2)
    assert v[0] == "c2012" and len(v) == 3 and "9" not in v and v == chay_e4.chon_vien_raw(bang, 2)


def test_phan_tich_so_va_thu_muc_rong(tmp_path):
    phan_tich_e4.phan_tich(str(tmp_path))
    dong = [{"don_vi": "x", "kieu": k, "phat_hien": k != "xoa_n_dong_cuoi_sua_sequence", "dung_dong": k == "sua_1_dong"}
            for k in can_thiep_so.CAC_KIEU for _ in range(5)]
    with open(tmp_path / "E4_so_can_thiep.csv", "w", newline="") as f:
        g = csv.DictWriter(f, list(dong[0]))
        g.writeheader()
        g.writerows(dong)
    k = phan_tich_e4.phan_tich(str(tmp_path))["so_can_thiep"]
    assert k["xoa_n_dong_cuoi"] == {"thu": 5, "phat_hien": 5, "chi_dung_dong": 0}
    assert "Hạn chế" in (tmp_path / "BAO_CAO_E4.md").read_text()


def test_do_tre_qua_http(kho_nho):
    """API riêng trên cùng DB (đúng hàm khởi động của harness), rồi trả lại chế độ trong tiến trình."""
    import os

    from experiments.chung.moi_truong import MoiTruong
    from governance_client import ket_noi

    kho_nho.khoi_dong_api = lambda: MoiTruong.khoi_dong_api(kho_nho)
    kho_nho.dong_api = lambda: MoiTruong.dong_api(kho_nho)
    moc = chay_e4.id_cuoi(kho_nho.db)
    dong = chay_e4.do_tre_che_do(kho_nho, "http", 8)["E4_do_tre.csv"]
    assert {d["cho_phep"] for d in dong} == {True, False} and kho_nho.tien_trinh_api is None
    assert chay_e4.id_cuoi(kho_nho.db) - moc == 8 + chay_e4.LAM_NONG
    assert not ket_noi._HTTP and "GOVERNANCE_API_URL" not in os.environ
    assert chay_e4.so_goc(kho_nho, "x")["E4_so_goc.csv"][0]["toan_ven"]

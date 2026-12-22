"""
Bệnh viện của nguồn khác định dạng gửi TỆP GỐC vào vùng landing: chỉ gửi được vào vùng của chính viện mình, tệp giữ
nguyên từng byte, bản gửi lại nằm cạnh bản cũ; bộ giả lập không chuyển đổi gì.
"""

import hashlib
import io
import json
import os
import tarfile

import pytest

from catalog_access import get_audit_logs
from governance.sample_data import make_eav_source
from governance.tiep_nhan import get_submissions
from governance_api.cap_token_benh_vien import cap_token
from governance_client import ket_noi
from governance_client.loi import AccessDenied
from governance_client.tiep_nhan import get_source_submissions, gui_dot, gui_tep_goc
from simulator import tep_goc
from simulator.benh_vien import GiaLap
from simulator.tep_goc import CAC_LOI_GOC, BenhVienTepGoc

DOT = "2026-12-06_09-00-00"
TEP = {"records": b"tar gia", "outcomes": b"RecordID\n1\n"}


@pytest.fixture
def mt_goc(db_path, tmp_path, monkeypatch):
    import catalog_access.init_db as init_db
    from governance import tiep_nhan, tiep_nhan_goc

    monkeypatch.setattr(init_db, "DEFAULT_DB_PATH", db_path)
    monkeypatch.setattr(tiep_nhan, "GOC_RAW", str(tmp_path / "raw"))
    monkeypatch.setattr(tiep_nhan_goc, "GOC_LANDING", str(tmp_path / "landing"))
    monkeypatch.delenv("GOVERNANCE_API_URL", raising=False)
    tai_ve = tmp_path / "tai_ve"
    tai_ve.mkdir()
    make_eav_source(tai_ve, so_luot=20)
    return {"db": db_path, "raw": str(tmp_path / "raw"), "landing": str(tmp_path / "landing"), "tai_ve": tai_ve,
            "bv": BenhVienTepGoc(tep_goc.cac_nguon_khac_dinh_dang()[0], str(tai_ve)), "goc": tmp_path}


def _audit(mt):
    d = get_audit_logs(limit=1, db_path=mt["db"])[0]
    return d["ai"], d["lam_gi"], d["bang_nao"], d["ket_qua"]


def _noi_dung(tar: bytes) -> dict:
    with tarfile.open(fileobj=io.BytesIO(tar), mode="r:gz") as t:
        return {m.name: t.extractfile(m).read() for m in t}


def test_gui_tep_goc_ghi_dung_vi_tri_va_giu_nguyen_byte(mt_goc):
    with ket_noi.voi_token(cap_token(["c2012"], 1)["c2012"]):
        assert gui_tep_goc("c2012", DOT, TEP, mt_goc["landing"]) == {"so_tep": 2}
    assert _audit(mt_goc) == ("benh_vien_c2012", "submit:landing", f"hospital_c2012/{DOT}", "SUCCESS")
    dong = {d["file_type"]: d for d in get_source_submissions()}
    assert set(dong) == {"records", "outcomes"}
    for loai, d in dong.items():
        assert (d["status"], d["submitted_by"], d["details"]) == ("RECEIVED", "benh_vien_c2012", "")
        assert d["checksum"] == hashlib.sha256(TEP[loai]).hexdigest()
        with open(d["file_path"], "rb") as f:
            assert f.read() == TEP[loai]
        assert os.path.basename(d["file_path"]).startswith(d["checksum"][:12] + "_")
    assert not os.path.exists(mt_goc["raw"]) and get_submissions(db_path=mt_goc["db"]) == []


def test_vien_khac_khong_gui_duoc_vao_landing_cua_c2012(mt_goc):
    token = cap_token(["146", "c2012"], 1)
    with ket_noi.voi_token(token["146"]):
        with pytest.raises(AccessDenied):
            gui_tep_goc("c2012", DOT, TEP, mt_goc["landing"])
        assert not os.path.exists(mt_goc["landing"])                  # bị chặn TRƯỚC khi ghi tệp
        # Bỏ qua thư viện, báo thẳng qua API: nền tảng tự kiểm lại quyền
        with pytest.raises(AccessDenied):
            ket_noi.goi("ingest.submit_source", nguoi_gui="benh_vien_c2012", ma_vien="c2012", dot=DOT, cac_tep=[])
    assert _audit(mt_goc) == ("benh_vien_146", "submit:landing", f"hospital_c2012/{DOT}", "DENIED")
    # c2012 khai tệp nằm ở thư mục của viện 146, hay thiếu tệp -> từ chối
    kho = os.path.join(mt_goc["landing"], "hospital_146", DOT)
    sai = [{"loai": k, "duong_dan": os.path.join(kho, "x"), "checksum": "a" * 64} for k in TEP]
    for cac_tep in (sai, sai[:1]):
        with ket_noi.voi_token(token["c2012"]), pytest.raises(ValueError):
            ket_noi.goi("ingest.submit_source", ma_vien="c2012", dot=DOT, cac_tep=cac_tep)
        assert _audit(mt_goc)[3] == "DENIED"
    assert get_source_submissions() == []


def test_nguon_khac_dinh_dang_khong_gui_thang_vao_raw_va_nguoc_lai(mt_goc):
    token = cap_token(["146", "c2012"], 1)
    bn = mt_goc["bv"]
    assert bn.ids[0] == 200000
    import pandas as pd

    with ket_noi.voi_token(token["c2012"]), pytest.raises(ValueError, match="gui_tep_goc"):
        gui_dot("c2012", DOT, {"patient.csv": pd.DataFrame({"patientunitstayid": [1]})}, mt_goc["raw"])
    assert not os.path.exists(mt_goc["raw"])
    tep = [{"loai": "patient", "duong_dan": os.path.join(mt_goc["raw"], "hospital_c2012", DOT, "patient.csv"),
            "so_dong": 1, "checksum": "a" * 64}]
    with ket_noi.voi_token(token["c2012"]), pytest.raises(ValueError, match="vùng landing"):
        ket_noi.goi("ingest.submit", ma_vien="c2012", dot=DOT, cac_tep=tep)
    assert _audit(mt_goc)[3] == "DENIED"
    with ket_noi.voi_token(token["146"]), pytest.raises(ValueError):
        gui_tep_goc("146", DOT, TEP, mt_goc["landing"])


def test_gui_lai_khong_ghi_de_va_trung_noi_dung_thi_bo_qua(mt_goc):
    moi = {**TEP, "records": b"tar da sua"}
    with ket_noi.voi_token(cap_token(["c2012"], 1)["c2012"]):
        gui_tep_goc("c2012", DOT, TEP, mt_goc["landing"])
        assert gui_tep_goc("c2012", DOT, TEP, mt_goc["landing"], gui_lai=True) == {"so_tep": 0}
        assert gui_tep_goc("c2012", DOT, moi, mt_goc["landing"], gui_lai=True) == {"so_tep": 2}
    assert _audit(mt_goc)[1] == "resubmit:landing"
    tep = os.listdir(os.path.join(mt_goc["landing"], "hospital_c2012", DOT))
    assert len([t for t in tep if t.endswith("set-a.tar.gz")]) == 2                # bản cũ còn nguyên cạnh bản mới
    assert [d["status"] for d in get_source_submissions()] == ["RECEIVED"] * 2 + ["FAILED"] * 2
    assert "bản gửi mới hơn" in get_source_submissions()[-1]["details"]


def test_dot_gui_chep_nguyen_byte_tung_benh_nhan(mt_goc):
    with open(mt_goc["tai_ve"] / "set-a.tar.gz", "rb") as f:
        goc = _noi_dung(f.read())
    tep = mt_goc["bv"].dot(3, 7)
    assert _noi_dung(tep["records"]) == {f"set-a/{m}.txt": goc[f"set-a/{m}.txt"] for m in range(200003, 200007)}
    assert [d.split(b",")[0] for d in tep["outcomes"].splitlines()] == [b"RecordID", *(b"%d" % m for m in range(200003, 200007))]
    assert mt_goc["bv"].dot(3, 7) == tep                                     # đóng gói lại vẫn cùng checksum


def test_moi_kieu_loi_doi_dung_tham_so_goc(mt_goc):
    bv, cac_id = mt_goc["bv"], mt_goc["bv"].ids
    sach = b"".join(_noi_dung(bv.cua(cac_id)["records"]).values()).decode()
    dem = {}
    for loi in CAC_LOI_GOC:
        tep = bv.cua(cac_id, loi)
        assert tep["records"] != bv.cua(cac_id)["records"], loi
        if loi != "tep_hong":
            dem[loi] = b"".join(_noi_dung(tep["records"]).values()).decode()
    assert ",Weight," not in dem["doi_ten"] and dem["doi_ten"].count(",Wt,") == sach.count(",Weight,")
    assert dem["doi_kieu"].count(" kg\n") == sach.count(",Weight,")
    assert ",Gender," not in dem["xoa_cot"]
    assert dem["nhip_tim_500"].count(",HR,500\n") == 3                       # 5% của 60 lần đo
    assert dem["thieu_can_nang"].count(",Weight,-1\n") >= 10
    assert dem["glucose_mmol"].count(",Glucose,7.2\n") == 20
    with pytest.raises(EOFError):
        _noi_dung(bv.cua(cac_id, "tep_hong")["records"])


def test_gia_lap_gui_tep_goc_roi_gui_lai_ban_dung(mt_goc):
    staging = mt_goc["goc"] / "staging"
    (staging / "hospital_c2012").mkdir(parents=True)                        # bản chuyển sẵn của cách cũ: không dùng
    g = GiaLap(str(staging), mt_goc["raw"], str(mt_goc["goc"] / "tt.json"), hat_giong=1, so_vien=1, it_nhat=10,
               nhieu_nhat=10, ty_le_loi=1.0, ty_le_sua=1.0, landing_dir=mt_goc["landing"],
               vien_tep_goc={"c2012": mt_goc["bv"]})
    assert g.cac_vien == ["c2012"]
    assert "kèm lỗi" in g.nhip()[0]
    g.ty_le_loi = 0
    for _ in range(3):
        g.nhip()
    assert g.trang_thai["cho_sua"] == [] and g.trang_thai["da_gui"] == {"c2012": 20}
    dung = {hashlib.sha256(mt_goc["bv"].dot(a, a + 10)["records"]).hexdigest() for a in (0, 10)}
    cho = [d for d in get_source_submissions() if d["status"] == "RECEIVED" and d["file_type"] == "records"]
    assert {d["checksum"] for d in cho} == dung
    assert not os.path.exists(mt_goc["raw"])


def test_cap_token_ca_vien_gui_tep_goc(tmp_path):
    from governance_api import cap_token_benh_vien

    (tmp_path / "staging" / "hospital_146").mkdir(parents=True)
    ra = tmp_path / "token.json"
    assert cap_token_benh_vien.main(["--ra", str(ra), "--staging", str(tmp_path / "staging")]) == 0
    assert set(json.loads(ra.read_text())) == {"146", "c2012"}

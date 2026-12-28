"""
Bước chuyển đổi nguồn (pipeline/chuyen_doi_nguon.py): tệp gốc trong vùng landing -> raw -> AI-ready.
So với cách cũ (source_adapters.chuyen_ra_staging rồi chia đợt, cách experiments/ vẫn dùng) trên cùng bệnh nhân, cùng cách
chia đợt: giá trị phải giống nhau; chạy lại không chuyển lại; gửi lại thì chuyển lại; tệp hỏng không ảnh hưởng viện khác.
"""

import io
import os
import tarfile

import numpy as np
import pandas as pd
import pytest

from catalog_access import get_audit_logs, get_dataset
from governance.sample_data import make_eav_source
from governance.sources import source_of_hospital
from governance_client import provenance
from governance_client.tiep_nhan import get_source_submissions, get_submissions, gui_tep_goc
from pipeline import chuyen_doi_nguon, ingest_raw, run_pipeline, source_adapters
from pipeline.split_snapshots import split_into_timestamps
from simulator.tep_goc import BenhVienTepGoc, gui_3_dot

TAI_VE_THAT = os.path.join(source_adapters.ROOT, "data", "01_landing", "challenge2012")
TEP_RAW = ["apacheApsVar.csv", "lab.csv", "patient.csv", "vitalPeriodic.csv"]


def _nguon_day_du(thu_muc, so_luot=30):
    """Như make_eav_source nhưng có đủ mọi tham số của ánh xạ (sinh hiệu, GCS, xét nghiệm), giá trị nguyên lẫn thập phân."""
    make_eav_source(thu_muc, so_luot=so_luot)
    nguon, rng = source_of_hospital("c2012"), np.random.default_rng(7)
    khoang = {"HR": (60, 110), "MAP": (65, 100), "SaO2": (90, 100), "RespRate": (12, 25), "Temp": (36, 38), "GCS": (3, 15)}
    # Glucose cùng khoảng với 3 viện mẫu, nếu không gate3 (so phân phối giữa các lô) chặn đúng như phải chặn
    khoang |= {p: (80, 130) if p == "Glucose" else (1, 2) for p in nguon["lab"]}
    tep = os.path.join(thu_muc, "set-a.tar.gz")
    with tarfile.open(tep) as t:
        cu = {m.name: t.extractfile(m).read() for m in t}
    with tarfile.open(tep, "w:gz") as t:
        for i, (ten, du_lieu) in enumerate(sorted(cu.items(), reverse=True)):        # thứ tự trong tar không theo mã
            for p, (a, b) in khoang.items():
                for gio in range(2, 30, 9):
                    x = float(rng.uniform(a, b))
                    if rng.random() < 0.9:
                        gia_tri = -1 if rng.random() < 0.05 else (int(x) if i % 3 == 0 or p == "GCS" else round(x, 1))
                        du_lieu += f"{gio:02d}:{i % 60:02d},{p},{gia_tri}\n".encode()
            muc = tarfile.TarInfo(ten)
            muc.size = len(du_lieu)
            t.addfile(muc, io.BytesIO(du_lieu))


@pytest.fixture
def mt_goc(mt, tmp_path, monkeypatch):
    """Môi trường mẫu 3 viện A, B, C (csv_wide) + dữ liệu gốc của viện c2012 chưa gửi."""
    from governance import tiep_nhan, tiep_nhan_goc

    monkeypatch.setattr(tiep_nhan, "GOC_RAW", mt["raw"])
    monkeypatch.setattr(tiep_nhan_goc, "GOC_LANDING", str(tmp_path / "landing"))
    tai_ve = tmp_path / "tai_ve"
    tai_ve.mkdir()
    _nguon_day_du(tai_ve)
    return {**mt, "landing": str(tmp_path / "landing"), "tai_ve": str(tai_ve),
            "bv": BenhVienTepGoc(source_of_hospital("c2012"), str(tai_ve))}


def _gui(mt):
    return gui_3_dot(mt["bv"], mt["landing"], mt["db"])


def _chuyen(mt):
    return chuyen_doi_nguon.main(mt["db"], mt["raw"])


def _trang_thai(mt):
    """{đợt: status} theo bản gửi mới nhất."""
    return {d["batch"]: d["status"] for d in reversed(get_source_submissions(db_path=mt["db"]))}


def _thu_muc(raw, dot=""):
    return os.path.join(raw, "hospital_c2012", dot)


def _so_raw(cu, moi):
    """Hai thư mục raw của viện c2012 cùng đợt, cùng tệp, cùng cột, cùng giá trị theo kiểu số (54 = 54.0)."""
    cac_dot = sorted(os.listdir(_thu_muc(cu)))
    assert sorted(os.listdir(_thu_muc(moi))) == cac_dot and len(cac_dot) == 3
    for dot in cac_dot:
        assert sorted(os.listdir(_thu_muc(moi, dot))) == sorted(os.listdir(_thu_muc(cu, dot))) == TEP_RAW
        for ten in TEP_RAW:
            a, b = (pd.read_csv(os.path.join(_thu_muc(goc, dot), ten)) for goc in (cu, moi))
            assert len(a) > 0
            pd.testing.assert_frame_equal(a, b, check_dtype=False, check_exact=True)


def _raw_cach_cu(tai_ve, goc):
    source_adapters.chuyen_ra_staging(source_of_hospital("c2012"), tai_ve, str(goc / "staging_cu"))
    split_into_timestamps(str(goc / "staging_cu"), str(goc / "raw_cu"), in_chi_tiet=False)
    return str(goc / "raw_cu")


def test_raw_giong_cach_cu(mt_goc, tmp_path):
    _gui(mt_goc)
    assert len(_chuyen(mt_goc)["da_chuyen"]) == 3
    _so_raw(_raw_cach_cu(mt_goc["tai_ve"], tmp_path), mt_goc["raw"])
    assert set(_trang_thai(mt_goc).values()) == {"CONVERTED"}
    # Đăng ký như một đợt gửi bình thường: catalog, raw_submissions, audit
    ds = get_dataset("raw_patient_hospital_c2012", mt_goc["db"])
    assert (ds["row_count"], ds["source_system"], ds["source_format"]) == (30, "challenge2012", "eav_long")
    gui = get_submissions(hospital="c2012", db_path=mt_goc["db"])
    assert len(gui) == 12 and {(g["submitted_by"], g["resubmission"]) for g in gui} == {("pipeline_service", 0)}
    assert {(a["ai"], a["ket_qua"]) for a in get_audit_logs(limit=200, db_path=mt_goc["db"])
            if a["lam_gi"] == "convert:landing"} == {("pipeline_service", "SUCCESS")}


@pytest.mark.skipif(not os.path.isfile(os.path.join(TAI_VE_THAT, "set-a.tar.gz")), reason="chưa tải Challenge 2012")
def test_raw_giong_cach_cu_tren_du_lieu_that(mt_goc, tmp_path):
    mt_goc["bv"] = BenhVienTepGoc(source_of_hospital("c2012"), TAI_VE_THAT)
    assert len(mt_goc["bv"].ids) == 4000
    _gui(mt_goc)
    assert len(_chuyen(mt_goc)["da_chuyen"]) == 3
    _so_raw(_raw_cach_cu(TAI_VE_THAT, tmp_path), mt_goc["raw"])


def test_tep_raw_truy_duoc_ve_tep_goc(mt_goc):
    from governance.tiep_nhan_goc import original_files

    dot = _gui(mt_goc)
    _chuyen(mt_goc)
    gui = {(g["batch"], os.path.basename(g["file_path"])): g for g in get_submissions(hospital="c2012", db_path=mt_goc["db"])}
    goc = {(d["batch"], d["file_type"]): d for d in get_source_submissions(db_path=mt_goc["db"])}
    truy = original_files([(g["file_path"], g["checksum"]) for g in gui.values()], mt_goc["db"])
    assert len(truy) == 12
    for (d, ten), g in gui.items():
        # Nhãn tử vong lấy từ tệp Outcomes nên patient.csv có hai tệp gốc, các tệp khác chỉ từ tar
        loai = ["records", "outcomes"] if ten == "patient.csv" else ["records"]
        assert {(t["file_path"], t["checksum"]) for t in truy[(g["file_path"], g["checksum"])]} == {
            (goc[d, x]["file_path"], goc[d, x]["checksum"]) for x in loai}
    # Tệp raw bị sửa sau khi chuyển (checksum khác) không được nhận vơ là sinh ra từ tệp gốc
    assert original_files([(gui[dot[0], "lab.csv"]["file_path"], "0" * 64)], mt_goc["db"]) == {}


def test_khong_chuyen_lai_va_gui_lai_thi_chuyen_lai(mt_goc):
    dot = _gui(mt_goc)
    _chuyen(mt_goc)
    gio = {t: os.stat(os.path.join(_thu_muc(mt_goc["raw"], dot[0]), t)).st_mtime_ns for t in TEP_RAW}
    assert _chuyen(mt_goc) == {"da_chuyen": [], "loi": [], "cho_lai": []}
    # Gửi lại đúng nội dung cũ: vẫn không chuyển lại
    cu = mt_goc["bv"].dot(0, 10)
    assert gui_tep_goc("c2012", dot[0], cu, mt_goc["landing"], gui_lai=True, db_path=mt_goc["db"])["so_tep"] == 0
    assert _chuyen(mt_goc)["da_chuyen"] == []
    assert gio == {t: os.stat(os.path.join(_thu_muc(mt_goc["raw"], dot[0]), t)).st_mtime_ns for t in TEP_RAW}

    # Gửi lại nội dung khác (chỉ 9 bệnh nhân): chuyển lại đúng đợt đó, raw thay bằng bản mới
    gui_tep_goc("c2012", dot[0], mt_goc["bv"].dot(0, 9), mt_goc["landing"], gui_lai=True, db_path=mt_goc["db"])
    assert _chuyen(mt_goc)["da_chuyen"] == [f"hospital_c2012/{dot[0]}"]
    assert len(pd.read_csv(os.path.join(_thu_muc(mt_goc["raw"], dot[0]), "patient.csv"))) == 9
    assert get_submissions(1, "c2012", mt_goc["db"])[0]["resubmission"] == 1

    # Yêu cầu chuyển lại đích danh
    assert chuyen_doi_nguon.yeu_cau_chuyen_doi_lai("c2012", dot[1], mt_goc["db"]) == 2
    assert _chuyen(mt_goc)["da_chuyen"] == [f"hospital_c2012/{dot[1]}"]
    with pytest.raises(ValueError, match="Không có tệp gốc"):
        chuyen_doi_nguon.yeu_cau_chuyen_doi_lai("c2012", "2000-01-01_00-00-00", mt_goc["db"])


def test_dot_loi_khong_ghi_raw_va_khong_can_dot_khac(mt_goc):
    dot = _gui(mt_goc)
    bv = mt_goc["bv"]
    # Đợt 1 bị cắt cụt, đợt 2 bị ai đó ghi đè trong kho sau khi báo gửi
    gui_tep_goc("c2012", dot[0], bv.cua(bv.ids[:10], "tep_hong"), mt_goc["landing"], gui_lai=True, db_path=mt_goc["db"])
    tep_2 = next(d for d in get_source_submissions(db_path=mt_goc["db"]) if d["batch"] == dot[1])
    with open(tep_2["file_path"], "ab") as f:
        f.write(b"them")
    kq = _chuyen(mt_goc)
    assert kq == {"da_chuyen": [f"hospital_c2012/{dot[2]}"], "loi": [f"hospital_c2012/{d}" for d in (dot[1], dot[0])],
                  "cho_lai": []}
    assert os.listdir(_thu_muc(mt_goc["raw"])) == [dot[2]]
    assert _trang_thai(mt_goc) == {dot[0]: "FAILED", dot[1]: "FAILED", dot[2]: "CONVERTED"}
    ly_do = {d["batch"]: d["details"] for d in reversed(get_source_submissions(db_path=mt_goc["db"]))}
    assert "EOFError" in ly_do[dot[0]] and "SHA-256" in ly_do[dot[1]] and ly_do[dot[2]] == ""
    # Giá trị không phải số: FAILED, nêu tham số sai nhưng không lộ mã bệnh nhân / giá trị đo vào metadata
    gui_tep_goc("c2012", dot[0], bv.cua(bv.ids[:10], "doi_kieu"), mt_goc["landing"], gui_lai=True, db_path=mt_goc["db"])
    _chuyen(mt_goc)
    ly_do = next(d["details"] for d in get_source_submissions(db_path=mt_goc["db"]) if d["batch"] == dot[0])
    assert ly_do.endswith("file thứ 1 trong gói: giá trị không phải số ở tham số Weight") and "2000" not in ly_do


def test_xem_truoc_va_sau_khi_chuyen(mt_goc, capsys):
    from pipeline.xem_chuyen_doi import xem

    dot = _gui(mt_goc)
    assert not xem(200012, db_path=mt_goc["db"], raw_dir=mt_goc["raw"])              # chưa chuyển đổi
    _chuyen(mt_goc)
    capsys.readouterr()
    assert xem(200012, 4, mt_goc["db"], mt_goc["raw"])
    ra = capsys.readouterr().out
    truoc, sau = ra.split("SAU:")
    assert "Time,Parameter,Value" in truoc and "00:00,RecordID,200012" in truoc and "200012,10,3,5,-1,0" in truoc
    assert dot[1] in truoc and dot[1] in sau and all(t in sau for t in TEP_RAW)
    assert "200012" in sau and "200013" not in ra                                     # chỉ in đúng lượt được hỏi
    a = get_audit_logs(limit=1, db_path=mt_goc["db"])[0]
    assert (a["ai"], a["lam_gi"], a["bang_nao"]) == ("pipeline_service", "read:raw", "raw_patient_hospital_c2012")


@pytest.mark.parametrize("loai_loi", [ConnectionError, RuntimeError])
def test_mat_ket_noi_kho_thi_giu_received(mt_goc, monkeypatch, loai_loi):
    """Lỗi kết nối của thư viện S3 (botocore) không phải OSError: loại lỗi nào lúc đọc kho cũng giữ RECEIVED."""
    _gui(mt_goc)

    def _mat_ket_noi(*_a, **_k):
        raise loai_loi("mất kết nối")
    with monkeypatch.context() as m:
        m.setattr(chuyen_doi_nguon.lake, "open", _mat_ket_noi)
        assert len(_chuyen(mt_goc)["cho_lai"]) == 3
    assert set(_trang_thai(mt_goc).values()) == {"RECEIVED"}
    assert len(_chuyen(mt_goc)["da_chuyen"]) == 3


def test_ly_do_can_chay_co_tep_goc_cho(mt_goc):
    run_id = provenance.start_run("pipeline_service", "thử", mt_goc["db"])
    provenance.finish_run(run_id, "SUCCESS", mt_goc["db"])
    assert not any("tệp gốc" in x for x in run_pipeline.ly_do_can_chay(mt_goc["db"], mt_goc["raw"]))
    _gui(mt_goc)
    assert "có tệp gốc chờ chuyển đổi: 3 đợt của viện c2012" in run_pipeline.ly_do_can_chay(mt_goc["db"], mt_goc["raw"])
    _chuyen(mt_goc)
    assert not any("tệp gốc" in x for x in run_pipeline.ly_do_can_chay(mt_goc["db"], mt_goc["raw"]))


# ---------------------------------------------------------------------------
# Cả pipeline (Spark)
# ---------------------------------------------------------------------------

def _bang_ai(ai_dir):
    from deltalake import DeltaTable

    ket_qua = {}
    for ten in ("ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs"):
        df = DeltaTable(os.path.join(ai_dir, ten)).to_pandas()
        ket_qua[ten] = df.sort_values(list(df.columns)).reset_index(drop=True)
    return ket_qua


def test_ba_bang_ai_ready_giong_cach_cu(mt_goc, spark, tmp_path):
    # Cách mới: tệp gốc vào vùng landing, pipeline tự chuyển
    _gui(mt_goc)
    kq = run_pipeline.chay_mot_lan(spark, mt_goc["db"], mt_goc["raw"], mt_goc["std"], mt_goc["ai"])
    assert len(kq["chuyen_doi"]["da_chuyen"]) == 3 and kq["standardize"]["bi_chan"] == []
    moi = _bang_ai(mt_goc["ai"])

    # Truy nguồn gốc phiên bản AI-ready đi tới tệp gốc trong vùng landing; sửa tệp gốc thì phát hiện được
    pb = provenance.get_latest_version("ai_ready_encounters", mt_goc["db"])
    goc = {(d["file_path"], d["checksum"][:12]) for d in get_source_submissions(db_path=mt_goc["db"])}
    dong = [x for x in provenance.format_trace(provenance.trace_version(pb["id"], mt_goc["db"])) if "tệp gốc" in x]
    assert goc == {(p, c) for p, c in goc if any(p in x and c in x for x in dong)} and len(goc) == 6
    kiem = provenance.verify_version(pb["id"], mt_goc["db"])
    assert kiem["ok"], kiem
    with open(sorted(goc)[0][0], "ab") as f:
        f.write(b"x")
    assert ["tệp gốc" in x for x in provenance.verify_version(pb["id"], mt_goc["db"])["van_de"]] == [True]
    # Lineage mức cột từ tham số gốc vẫn như cũ
    from governance.lineage import get_impact_paths
    assert any(p.startswith("nguon_challenge2012.GCS -> raw_apache_hospital_c2012.gcs -> standardized_patients.gcs")
               for p in get_impact_paths("nguon_challenge2012", "GCS", mt_goc["db"]))

    # Cách cũ: chuyển sẵn ra staging cạnh 3 viện mẫu, nạp raw, chạy trên DB và kho riêng
    from catalog_access.init_db import init_database
    from conftest import tao_db_tam

    cu = {k: str(tmp_path / "cu" / k) for k in ("raw", "std", "ai")}
    (tmp_path / "cu").mkdir()
    db_cu = tao_db_tam(tmp_path / "cu")
    init_database(db_cu, seed_sample_data=False)
    source_adapters.chuyen_ra_staging(source_of_hospital("c2012"), mt_goc["tai_ve"], str(tmp_path / "staging"))
    ingest_raw.main(db_cu, str(tmp_path / "staging"), cu["raw"])
    run_pipeline.chay_mot_lan(spark, db_cu, cu["raw"], cu["std"], cu["ai"])
    for ten, df in _bang_ai(cu["ai"]).items():
        c2012 = df[df["source_system"] == "challenge2012"] if "source_system" in df else df
        assert len(c2012) >= 30, ten
        pd.testing.assert_frame_equal(moi[ten], df, check_dtype=False)


def test_tep_hong_thi_cac_vien_khac_van_ra_bang(mt_goc, spark):
    bv = mt_goc["bv"]
    gui_tep_goc("c2012", "2026-12-06_09-00-00", bv.cua(bv.ids, "tep_hong"), mt_goc["landing"], db_path=mt_goc["db"])
    kq = run_pipeline.chay(mt_goc["db"], mt_goc["raw"], mt_goc["std"], mt_goc["ai"], spark)
    assert kq["trang_thai"] == "SUCCESS" and kq["ai_ready_encounters"] == 95                # 3 viện csv_wide
    assert kq["chuyen_doi"]["loi"] == ["hospital_c2012/2026-12-06_09-00-00"]
    assert _trang_thai(mt_goc) == {"2026-12-06_09-00-00": "FAILED"}
    # Không còn việc: đợt FAILED không làm bộ lập lịch chạy mãi
    assert run_pipeline.chay(mt_goc["db"], mt_goc["raw"], mt_goc["std"], mt_goc["ai"], spark, chi_khi_co_moi=True) is None

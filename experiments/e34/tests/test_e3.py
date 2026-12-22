import contextlib
import json
import types

import pytest

from experiments.chung.khung import them_dong
from experiments.e34 import bang_lau, chay_e3, phan_tich_e3, so_canh


class MtGia:
    """Môi trường giả trên đĩa local: đủ cho các phần không cần Spark."""

    def __init__(self, goc):
        self.thu_muc = str(goc)
        self.raw, self.std, self.ai = (str(goc / t) for t in ("raw", "standardized", "ai_ready"))
        self.lan_chay, self.lan_kp = [], 0

    def im_lang(self):
        return contextlib.nullcontext()

    def khoi_phuc(self, tat_ca=False):
        self.lan_kp += 1
        return ["146"] if tat_ca else []

    def chay(self, ghi_chu):
        self.lan_chay.append(ghi_chu)


@pytest.fixture
def mt_nho(tmp_path):
    """Raw một viện + mỗi tầng một bảng Delta, đều đăng ký trong DB mặc định của phiên test."""
    import pyarrow as pa
    from deltalake import write_deltalake

    from catalog_access import init_db
    from governance_client.catalog import register_dataset

    init_db.init_database(init_db.DEFAULT_DB_PATH, seed_sample_data=False)
    mt = MtGia(tmp_path)
    d = tmp_path / "raw" / "hospital_t77" / "2026-01-05_20-00-00"
    d.mkdir(parents=True)
    for loai, tep in (("patient", "patient.csv"), ("lab", "lab.csv"), ("vital", "vitalPeriodic.csv")):
        (d / tep).write_text("patientunitstayid,x\n1,2\n")
        register_dataset(f"raw_{loai}_hospital_t77", "x", "raw", "x", file_path=str(tmp_path / "raw/hospital_t77/*" / tep))
    for tang, ten in ((mt.std, "standardized_patients"), (mt.ai, "ai_ready_encounters")):
        write_deltalake(f"{tang}/{ten}", pa.table({"a": [1]}))
        register_dataset(ten, "x", ten.rsplit("_", 1)[0], "x", file_path=f"{tang}/{ten}")
    return mt


def test_catalog_bang_lau(mt_nho, tmp_path):
    kq = chay_e3.do_catalog(mt_nho)
    d = {x["ma"]: x for x in kq["E3_catalog.csv"]}
    assert sum(x["nhom"] == "chinh" for x in d.values()) == 5
    # Mọi mục không khớp catalog đều bị báo, kể cả Parquet không phải Delta, tên bắt đầu bằng "_" và tệp raw sai tên mẫu
    assert all(x["phat_hien"] for x in d.values()) and len(d) == 7
    assert d["raw_ten_tep_la"]["bang_bi_bao"] == "hospital_lau9999b"
    assert all(x["co_vi_pham"] == x["phat_hien"] for x in d.values())
    dc = kq["E3_catalog_doi_chung.csv"][0]
    assert (dc["bao_truoc_khi_tao"], dc["bao_oan_luc_co_bang_lau"], dc["bao_sau_khi_don"]) == (0, "", 0)
    assert not [p for p in tmp_path.rglob("*lau*")]


def test_don_bang_lau_sau_khi_bi_kill(mt_nho):
    tang = chay_e3._tang(mt_nho)
    bang_lau.tao(tang)
    da_xoa = bang_lau.don(tang)
    assert len(da_xoa) == len(bang_lau.CAC_MUC) and bang_lau.don(tang) == []
    import lake

    assert lake.listdir(mt_nho.raw) == ["hospital_t77"] and lake.listdir(mt_nho.std) == ["standardized_patients"]


def test_co_hong_con_thi_chay_lai_pipeline(mt_nho):
    co = chay_e3.CoHong(mt_nho)
    co.dat("std_sua_1_o_42")
    viec = chay_e3.CoHong(mt_nho).khoi_phuc()                        # tiến trình mới sau khi bị kill
    assert len(mt_nho.lan_chay) == 1 and "std_sua_1_o_42" in viec[-1]
    co.khoi_phuc()
    assert len(mt_nho.lan_chay) == 1


def test_restore_tra_lai_dung_checksum(tmp_path):
    """Cơ sở của cách khôi phục: ghi đè cùng nội dung vẫn đổi checksum; RESTORE trả lại đúng checksum cũ."""
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake

    from governance_client.kho import delta_version, path_checksum

    t, bang = str(tmp_path / "b"), pa.table({"source_hospital": ["1", "2"], "x": [1.0, 2.0]})
    write_deltalake(t, bang, partition_by=["source_hospital"])
    goc = path_checksum(t)
    write_deltalake(t, bang, mode="overwrite")
    assert path_checksum(t) != goc
    DeltaTable(t).restore(0)
    assert path_checksum(t) == goc and delta_version(t) == 2


def test_chon_can_thiep_tat_dinh():
    vien = {b: ["1", "2", "c2012"] for b in chay_e3.BANG_STD}
    ds = [chay_e3.chon_can_thiep(k, s, vien) for k in chay_e3.KIEU_GHI for s in chay_e3.SEEDS]
    assert ds == [chay_e3.chon_can_thiep(k, s, vien) for k in chay_e3.KIEU_GHI for s in chay_e3.SEEDS]
    assert {d["bang"] for d in ds} == set(chay_e3.BANG_STD) and all(0 <= d["vi_tri"] < 1 for d in ds)
    assert {d["bien_the"] for d in ds} == {"", "noi_dung_y_het", "doi_gia_tri"}


def test_chon_tep_raw_moi_vien_mot_tep():
    co = {str(v): {"patient", "vital", "lab", "apache"} for v in range(9)} | {"x": {"patient"}}
    chon = chay_e3.chon_tep_raw(co, 5)
    assert len({v for v, _ in chon}) == 5 and {loai for _, loai in chon} == set(chay_e3.TEP)
    assert len(chay_e3.chon_tep_raw({"1": {"lab"}, "2": {"patient", "lab"}}, 5)) == 2


def test_truy_vet_va_do_phu(mt_nho, tmp_path):
    from governance_client import provenance

    tep = f"{mt_nho.raw}/hospital_t77/2026-01-05_20-00-00/patient.csv"
    with provenance.pipeline_run("pipeline_service", "thử") as run:
        lo = [provenance.record_batch(f"raw_{x}_hospital_t77", "t77", "hospital_t77/d3", tep, 1, tt)
              for x, tt in (("patient", "ACCEPTED"), ("vital", "ACCEPTED"), ("lab", "BLOCKED"))]
        std = provenance.record_dataset_version("standardized_patients", "standardized", f"{mt_nho.std}/standardized_patients", 1,
                                                [("batch", lo[0]), ("batch", lo[1])])
        for bang in chay_e3.BANG_AI:                                  # ai_ready_vitals không khai đầu vào: không truy được
            provenance.record_dataset_version(bang, "ai_ready", f"{mt_nho.ai}/ai_ready_encounters", 1,
                                              [] if bang == "ai_ready_vitals" else [("dataset_version", std)])
    kq = {d["bang"]: d for d in chay_e3.do_phu_provenance()["E3_phu_provenance.csv"] if d["run_id"] == run}
    assert (kq["ai_ready_encounters"]["truy_duoc"], kq["ai_ready_encounters"]["du_lo"]) == (True, True)
    assert (kq["ai_ready_vitals"]["truy_duoc"], kq["ai_ready_vitals"]["du_lo"]) == (False, False)
    tv = chay_e3.do_truy_vet(3)["E3_truy_vet.csv"]
    assert len(tv) == 3 * 2 * 3 and all(d["ms"] > 0 for d in tv)
    _csv(tmp_path, {"E3_phu_provenance.csv": list(kq.values()), "E3_truy_vet.csv": tv})
    k = phan_tich_e3.phan_tich(str(tmp_path))["provenance"]
    assert k["phien_ban_ai_ready"] == {"tong": 3, "truy_duoc": 2, "xet_du_lo": 3, "du_lo": 2}


def test_do_lineage_doc_canh_he_thong(mt_nho):
    from governance.lineage import record_lineage

    record_lineage("raw_patient_hospital_t77", "standardized_patients", {"age": "age"}, origin="openlineage")
    record_lineage("standardized_patients", "ai_ready_vitals", {"patient_id": "heartrate"}, kind="indirect", origin="openlineage")
    kq = chay_e3.do_lineage()
    canh = so_canh.canh_cua(kq["E3_canh_he_thong.csv"])
    assert canh[("raw_patient_hospital_*", "age", "standardized_patients", "age")] == "truc_tiep"
    assert canh[("standardized_patients", "patient_id", "ai_ready_vitals", "heartrate")] == "gian_tiep"
    assert [d["error_type"] for d in kq["E3_lineage_vi_pham.csv"]][0] == "LINEAGE_FALLBACK"


def _csv(thu_muc, kq):
    for ten, dong in kq.items():
        them_dong(str(thu_muc / ten), [{"don_vi": "x", **d} for d in dong])


def test_phan_tich_tren_csv_gia(tmp_path):
    phan_tich_e3.phan_tich(str(tmp_path))                              # chưa có CSV nào
    chuan = so_canh.doc_chuan()
    bo = ("standardized_patients", "height_cm", "ai_ready_encounters", "bmi")
    he = [{"bang_nguon": a, "cot_nguon": b, "bang_dich": c, "cot_dich": d, "loai": loai, "origin": "openlineage", "so_canh_goc": 1}
          for (a, b, c, d), loai in chuan.items() if (a, b, c, d) != bo]
    he.append({**he[0], "cot_nguon": "canh_thua"})
    c = {"bang": "standardized_labs", "vien": "1", "bien_the": ""}
    kq = types.SimpleNamespace(chan={"run_id": "r", "khong_ro_nguon": ["standardized_labs"], "da_ghi": [], "giay": 1.0},
                               lot={"run_id": "r", "khong_ro_nguon": [], "da_ghi": ["ai_ready_labs"], "giay": 9.0})
    _csv(tmp_path, {
        "E3_canh_he_thong.csv": he,
        "E3_ghi_ngoai.csv": [chay_e3.dong_std("sua_1_o", 42, c, "", kq.chan, "RESTORE"),
                             chay_e3.dong_std("sua_1_o", 43, c, "", kq.lot, "chạy lại pipeline"),
                             chay_e3.dong_std("doi_chung", "", {}, "", kq.lot, "")]})
    k = phan_tich_e3.phan_tich(str(tmp_path), True)
    t = k["lineage"]
    assert (t["L1"]["so_canh_chuan"], t["L1"]["dung"], t["L1"]["thua"], t["L1"]["thieu"]) == (47, 46, 1, 1)
    assert t["L2"]["recall"] == t["L2"]["precision"] == 1 and t["L3"]["dung"] == 6 and t["L4"]["dung"] == 36
    assert t["L4_liet_ke"] == {"so_canh": 48, "so_nguon_co_ghi": 48} and t["L5"]["truy_duoc"] == t["L5"]["chuan_truy_duoc"] == 21
    assert k["provenance"]["ghi_ngoai"]["sua_1_o"] == {"thu": 2, "chan": 1}
    assert k["provenance"]["ghi_ngoai_doi_chung"] == {"thu": 1, "bi_chan_oan": 0}
    json.dumps(k)
    assert "height_cm" in (tmp_path / "BAO_CAO_E3.md").read_text() and (tmp_path / "E3_lineage.png").exists()


def test_sua_raw_khong_bao_gui(tmp_path, monkeypatch):
    """Chạy đúng bộ lọc báo gửi của pipeline (tim_file_gui, không cần Spark) thay cho cả lần chạy."""
    from catalog_access import init_db
    from governance_client import provenance
    from governance_client.tiep_nhan import bao_tep_nen_tang
    from pipeline import inject_errors
    from pipeline.standardize import tim_file_gui

    init_db.init_database(init_db.DEFAULT_DB_PATH, seed_sample_data=False)
    mt = MtGia(tmp_path)
    noi_dung = {"patient": "patientunitstayid,admissionweight\n1,70\n", "vital": "patientunitstayid,heartrate\n1,\n",
                "lab": "patientunitstayid,labname,labresult\n1,glucose,100\n", "apache": "patientunitstayid,gcs\n1,15\n"}
    for v in ("t81", "t82", "t83", "t84"):
        d = tmp_path / "raw" / f"hospital_{v}" / chay_e3.DOT_3
        d.mkdir(parents=True)
        for loai, chu in noi_dung.items():
            (d / chay_e3.TEP[loai]).write_text(chu)
    monkeypatch.setattr(inject_errors, "RAW_DIR", mt.raw)
    monkeypatch.setattr(inject_errors, "BACKUP_DIR", str(tmp_path / "_backup"))
    bao_tep_nen_tang(mt.raw)
    ban = []

    def chay(ghi_chu):
        with provenance.pipeline_run("pipeline_service", ghi_chu) as run:
            lo = [("batch", provenance.record_batch(f.bang, f.vien, f.nhan_lo, f.duong_dan, 1, "ACCEPTED"))
                  for f in tim_file_gui(mt.raw, None, bao_chua_gui=True)]
            (tmp_path / "ai").mkdir(exist_ok=True)
            (tmp_path / "ai" / "x.parquet").write_text("x")
            for b in chay_e3.BANG_AI:
                provenance.record_dataset_version(b, "ai_ready", str(tmp_path / "ai"), 1, lo)
        return {"run_id": run, "giay": 1.0, "ai_gold": {"encounters": 1, "vitals": 1, "labs": 1}}

    def khoi_phuc(tat_ca=False):
        for v in ban:
            inject_errors.sua_lai(v)

    mt.chay, mt.khoi_phuc, mt.danh_dau_hong, mt.trang_thai_run = chay, khoi_phuc, ban.append, lambda r: "SUCCESS"
    chay("nền")
    kq = chay_e3.do_sua_raw(mt, chay_e3.CoHong(mt))
    d = kq["E3_sua_raw.csv"]
    assert len(d) == 4 and {x["loai_bang"] for x in d} == set(chay_e3.TEP)
    assert all(x["bao_unsubmitted"] and x["bi_loai_khoi_lan_chay"] and x["verify_version_chi_ra_tep"] for x in d), d
    assert {(x["so_bao_oan"], x["verify_so_van_de"], x["con_bao_sau_khoi_phuc"]) for x in d} == {(0, 4, 0)}
    assert not (tmp_path / "e3_dang_hong.json").exists()
    _csv(tmp_path, kq)
    assert phan_tich_e3.phan_tich(str(tmp_path))["provenance"]["sua_raw"]["bao_unsubmitted"] == 4

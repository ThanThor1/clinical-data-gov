"""
E4 - Phân quyền (ma trận đầy đủ so với oracle độc lập), sổ kiểm toán (can thiệp trên bản sao), độ trễ hỏi quyền.

Đơn vị: nen -> ma_tran -> so_goc -> so_<kiểu> -> do_tre_<chế độ> -> so_goc_cuoi.
"""

import contextlib
import os
import random
import sqlite3
import time

from experiments.chung.moi_truong import MoiTruong
from experiments.e34 import can_thiep_so, oracle

SEED = 42
LOAI_RAW = ("patient", "vital", "lab", "apache")
BANG_STD = ("standardized_patients", "standardized_vitals", "standardized_labs")
BANG_AI = ("ai_ready_encounters", "ai_ready_vitals", "ai_ready_labs")
HANH_DONG = ("read", "write")
TAI_KHOAN_LA = ("nguoi_la_khong_co_trong_danh_sach", "data_engineer")      # tài khoản thứ hai: gõ tên vai trò thay cho tên người
CAC_VI_TRI = (42, 43, 44, 45, 46)
LAM_NONG = 20
CHE_DO_DO = ("ham", "trong_tien_trinh", "http")


# ---------------------------------------------------------------------------
# Sổ kiểm toán
# ---------------------------------------------------------------------------

def id_cuoi(db: str) -> int:
    with contextlib.closing(sqlite3.connect(db)) as conn:
        return conn.execute("SELECT COALESCE(MAX(id), 0) FROM audit_log").fetchone()[0]


def dong_moi(db: str, sau_id: int) -> list[tuple]:
    """Các dòng (ai, lam_gi, bang_nao, ket_qua) ghi sau dòng `sau_id`."""
    with contextlib.closing(sqlite3.connect(db)) as conn:
        return [tuple(d) for d in conn.execute(
            "SELECT ai, lam_gi, bang_nao, ket_qua FROM audit_log WHERE id > ? ORDER BY id", (sau_id,))]


# ---------------------------------------------------------------------------
# Ma trận phân quyền
# ---------------------------------------------------------------------------

def chon_vien_raw(cac_bang: list[str], so_vien: int) -> list[str]:
    """Các viện có đủ 4 loại bảng raw trong catalog: Challenge 2012 (nếu có) và các viện eICU chọn theo seed cố định."""
    co: dict = {}
    for b in cac_bang:
        loai, _, vien = b[len("raw_"):].partition("_hospital_")
        co.setdefault(vien, set()).add(loai)
    du = sorted(v for v, loai in co.items() if loai >= set(LOAI_RAW))
    khac = [v for v in du if not v.isdigit()]
    return khac + sorted(random.Random(SEED).sample([v for v in du if v.isdigit()], min(so_vien, len(du) - len(khac))), key=int)


def cac_tai_khoan(chinh_sach: dict, cac_vien: list[str]) -> list[str]:
    """Mọi tài khoản có tên, tài khoản của từng viện trong ma trận, tài khoản lạ. Mọi vai trò phải có mặt."""
    ds = [*chinh_sach["users"], *(f"benh_vien_{v}" for v in cac_vien), *TAI_KHOAN_LA]
    thieu = set(chinh_sach["roles"]) - {oracle.vai_tro_cua(t, chinh_sach) for t in ds}
    if thieu:
        raise RuntimeError(f"Vai trò không có tài khoản nào để thử: {sorted(thieu)}")
    return ds


def cot_that(bang: str) -> list[str]:
    """Các cột đang có của bảng, đọc thẳng kho (không qua lớp phân quyền)."""
    import lake
    from governance_client.catalog import get_dataset
    from governance_client.kho import from_catalog_path, is_delta_table

    duong = from_catalog_path(get_dataset(bang)["file_path"])
    if "*" not in duong and is_delta_table(duong):
        return [f.name for f in lake.delta_table(duong).schema().fields]
    cot: dict = {}
    for tep in lake.glob(duong):
        with lake.open(tep, "rb") as f:
            cot.update(dict.fromkeys(c.strip() for c in f.readline().decode("utf-8").split(",")))
    return list(cot)


def thu_mot(db: str, chinh_sach, hop_dong, tai_khoan: str, bang: str, hanh_dong: str, doc_that: bool, cot_co: list[str]) -> dict:
    """Một lần thử quyền: quyết định, cột ẩn, dòng kiểm toán - so với oracle."""
    from governance_client import ket_noi, kho
    from governance_client.loi import AccessDenied

    qd = oracle.quyet_dinh(chinh_sach, hop_dong, tai_khoan, bang, hanh_dong)
    moc, loi, an, cot_nhan = id_cuoi(db), "", [], None
    try:
        if doc_that:
            cot_nhan = list(kho.read_table(tai_khoan, bang).columns)
            an = [c for c in cot_co if c not in cot_nhan]
        else:
            an = ket_noi.goi("access.decide", nguoi_dung=tai_khoan, bang=bang, action=hanh_dong)["an"]
        cho_phep = True
    except AccessDenied:
        cho_phep = False
    except Exception as e:                                       # lỗi khác từ chối quyền: ghi lại, tính là sai
        cho_phep, loi = None, f"{type(e).__name__}: {str(e)[:200]}"
    thuc = [oracle.chuan_dong(d) for d in dong_moi(db, moc)]
    mong = oracle.dong_kiem_toan(tai_khoan, bang, hanh_dong, qd, doc_that, cot_co)
    xet_an = bool(qd["cho_phep"] and cho_phep and hanh_dong == "read")
    mong_an = sorted(set(qd["an"]) & set(cot_co)) if doc_that else sorted(qd["an"])
    return {"tai_khoan": tai_khoan, "vai_tro": qd["vai_tro"], "tang": qd["tang"], "bang": bang, "hanh_dong": hanh_dong,
            "mong_doi": qd["cho_phep"], "thuc_te": "" if cho_phep is None else cho_phep, "dung": cho_phep == qd["cho_phep"],
            "doc_that": bool(doc_that and cho_phep), "xet_an_cot": xet_an, "an_mong_doi": "|".join(mong_an),
            "an_thuc_te": "|".join(sorted(an)), "an_dung": sorted(an) == mong_an if xet_an else "",
            "so_dong_audit_mong_doi": len(mong), "so_dong_audit": len(thuc), "audit_dung": thuc == mong,
            "audit_thuc_te": " ; ".join("/".join(d) for d in thuc), "ly_do_oracle": qd["ly_do"], "loi": loi}


def ma_tran(mt: MoiTruong, so_vien: int) -> dict:
    from governance_client.catalog import list_datasets

    chinh_sach, hop_dong = oracle.doc_chinh_sach(), oracle.doc_hop_dong()
    cac_vien = chon_vien_raw([d["name"] for d in list_datasets(tier="raw")], so_vien)
    cac_bang = [f"raw_{loai}_hospital_{v}" for v in cac_vien for loai in LOAI_RAW] + [*BANG_STD, *BANG_AI]
    cot = {b: cot_that(b) for b in cac_bang}
    dong, da_doc = [], set()
    for tk in cac_tai_khoan(chinh_sach, cac_vien):
        vai_tro = oracle.vai_tro_cua(tk, chinh_sach)
        for bang in cac_bang:
            for hd in HANH_DONG:
                # Đọc thật một lần cho mỗi (vai trò, bảng); tài khoản khác cùng vai trò chỉ hỏi quyền
                that = hd == "read" and (vai_tro, bang) not in da_doc
                d = thu_mot(mt.db, chinh_sach, hop_dong, tk, bang, hd, that, cot[bang])
                if d["doc_that"]:
                    da_doc.add((vai_tro, bang))
                dong.append(d)
    return {"E4_phan_quyen.csv": dong}


# ---------------------------------------------------------------------------
# Toàn vẹn sổ kiểm toán
# ---------------------------------------------------------------------------

def so_goc(mt: MoiTruong, luc: str) -> dict:
    from catalog_access.audit import verify_audit_chain

    kq = verify_audit_chain(mt.db)
    return {"E4_so_goc.csv": [{"luc": luc, "toan_ven": kq["ok"], "so_dong": kq["so_dong"], "ly_do": kq["ly_do"]}]}


def thu_can_thiep(db: str, thu_muc: str, kieu: str, seed: int) -> dict:
    """Một lần can thiệp trên bản sao mới của `db`; bản sao phải toàn vẹn trước khi can thiệp."""
    from catalog_access.audit import verify_audit_chain
    from catalog_access.init_db import backup_database

    ban_sao = os.path.join(thu_muc, "ban_sao_so.db")

    def xoa():
        for duoi in ("", "-wal", "-shm", "-journal"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(ban_sao + duoi)

    xoa()
    try:
        backup_database(ban_sao, db)
        truoc = verify_audit_chain(ban_sao)
        if not truoc["ok"]:
            raise RuntimeError(f"Bản sao không toàn vẹn trước khi can thiệp: {truoc['ly_do']}")
        mo_ta, dung = can_thiep_so.can_thiep(ban_sao, kieu, seed)
        dau = time.perf_counter()
        kq = verify_audit_chain(ban_sao)
        giay = time.perf_counter() - dau
        return {"kieu": kieu, "seed": seed, "so_dong_so": truoc["so_dong"], "mo_ta": mo_ta, **can_thiep_so.cham(kq, dung),
                "giay_kiem_tra": round(giay, 4)}
    finally:
        xoa()


# ---------------------------------------------------------------------------
# Độ trễ hỏi quyền
# ---------------------------------------------------------------------------

def cac_cau_hoi(cac_vien: list[str]) -> list[tuple[str, str, str]]:
    """Trộn cố định câu được phép và câu bị từ chối; mọi câu đều ghi một dòng kiểm toán."""
    v = cac_vien[-1]
    return [("engineer_alice", f"raw_patient_hospital_{v}", "read"), ("engineer_alice", "standardized_patients", "write"),
            ("analyst_dave", "standardized_patients", "read"), ("analyst_dave", f"raw_lab_hospital_{v}", "read"),
            ("researcher_bob", "ai_ready_encounters", "read"), ("researcher_bob", "standardized_labs", "read"),
            (f"benh_vien_{v}", f"raw_vital_hospital_{v}", "write"), ("guest_charlie", "ai_ready_vitals", "read")]


def do_tre(che_do: str, cau_hoi: list[tuple], so_lan: int) -> list[dict]:
    """
    ham              gọi thẳng catalog_access.access.require_access (chi phí của riêng quyết định + ghi sổ)
    trong_tien_trinh qua governance_client, API trong cùng tiến trình (TestClient)
    http             qua governance_client tới tiến trình API riêng trên 127.0.0.1
    """
    from governance_client import ket_noi
    from governance_client.loi import AccessDenied

    if che_do == "ham":
        from catalog_access.access import require_access as hoi
    else:
        def hoi(ai, bang, hd):
            return ket_noi.goi("access.decide", nguoi_dung=ai, bang=bang, action=hd)
    dong = []
    for i in range(-LAM_NONG, so_lan):
        ai, bang, hd = cau_hoi[i % len(cau_hoi)]
        dau = time.perf_counter()
        try:
            hoi(ai, bang, hd)
            cho_phep = True
        except AccessDenied:
            cho_phep = False
        ms = (time.perf_counter() - dau) * 1000
        dong.append({"che_do": che_do, "lan": i, "lam_nong": i < 0, "tai_khoan": ai, "bang": bang, "hanh_dong": hd,
                     "cho_phep": cho_phep, "ms": round(ms, 4)})
    return dong


def do_tre_che_do(mt: MoiTruong, che_do: str, so_lan: int) -> dict:
    from governance_client import ket_noi
    from governance_client.catalog import list_datasets

    cau_hoi = cac_cau_hoi(chon_vien_raw([d["name"] for d in list_datasets(tier="raw")], 1))
    if che_do != "http":
        return {"E4_do_tre.csv": do_tre(che_do, cau_hoi, so_lan)}
    url = mt.khoi_dong_api()
    try:
        return {"E4_do_tre.csv": do_tre(che_do, cau_hoi, so_lan)}
    finally:
        khach = ket_noi._HTTP.pop(url.rstrip("/"), None)         # client giữ theo URL, cổng lần sau khác
        if khach is not None:
            khach.close()
        mt.dong_api()


# ---------------------------------------------------------------------------

def _don_vi_so(kieu: str) -> str:
    return f"so_{kieu}"


def chay(khung, thu_nhanh: bool, **_) -> None:
    mt = MoiTruong("nhanh_e4" if thu_nhanh else "e4", "sqlite", tep_log=khung.duong("chay.log"))

    def khoi_phuc():
        mt.dong_api()
        return mt.khoi_phuc(tat_ca=True)

    khung.khoi_phuc = khoi_phuc
    khung.bo_that_bai("nen")
    khung.dat_ke_hoach(["nen", "ma_tran", "so_goc", *map(_don_vi_so, can_thiep_so.CAC_KIEU),
                        *(f"do_tre_{c}" for c in CHE_DO_DO), "so_goc_cuoi"])

    def nen():
        kq = mt.chay("E4: chạy sạch làm nền")
        so_dong = {k: (None if v is None else len(v) if hasattr(v, "columns") else int(v)) for k, v in kq["ai_gold"].items()}
        if None in so_dong.values():
            raise RuntimeError(f"Lần chạy sạch không ghi đủ 3 bảng AI-ready: {so_dong}")
        return {"E4_nen.csv": [{"run_id": kq["run_id"], "thoi_gian_s": round(kq["giay"], 1),
                                "trang_thai_run": mt.trang_thai_run(kq["run_id"]), **so_dong}]}

    try:
        moi = mt.chuan_bi(mt.vien_thu_nhanh() if thu_nhanh else None)
        khung.nhat_ky(f"Khởi động: khôi phục {', '.join(khoi_phuc()) or 'không viện nào'}")
        if moi and khung.da_xong("nen"):
            khung.nhat_ky("Kho / DB của lần trước không còn: chạy lại một lần sạch làm nền")
            nen()
        if not khung.chay_don_vi("nen", nen):
            raise SystemExit("Không dựng được nền sạch, xem nhat_ky.md / chay.log")
        mt.dung_spark()                                          # phần còn lại không cần Spark, trả RAM
        khung.chay_don_vi("ma_tran", lambda: ma_tran(mt, 2 if thu_nhanh else 3))
        khung.chay_don_vi("so_goc", lambda: so_goc(mt, "trước khi can thiệp"))
        for kieu in can_thiep_so.CAC_KIEU:
            khung.chay_don_vi(_don_vi_so(kieu), lambda kieu=kieu: {
                "E4_so_can_thiep.csv": [thu_can_thiep(mt.db, mt.thu_muc, kieu, s) for s in CAC_VI_TRI]})
        for che_do in CHE_DO_DO:
            khung.chay_don_vi(f"do_tre_{che_do}", lambda c=che_do: do_tre_che_do(mt, c, 100 if thu_nhanh else 1000))
        khung.chay_don_vi("so_goc_cuoi", lambda: so_goc(mt, "cuối thực nghiệm"))
    finally:
        mt.ket_thuc()

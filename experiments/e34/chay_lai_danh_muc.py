"""
Chạy lại CHỈ phần đối chiếu danh mục của E3 sau khi sửa governance/catalog_reconcile.py; kết quả ở ket_qua/E3_sau_sua, không
đụng ket_qua/E3. Dùng lại chay_e3.chay_sach (nền sạch) và chay_e3.do_catalog (thử mục lạ).

    python -m experiments.e34.chay_lai_danh_muc [--thu-nhanh]

Đơn vị: nen -> catalog (7 mục cũ) -> catalog_moi (4 mục mới, viết sau khi đã commit code sửa) -> thoi_gian (code cũ và mới quét
cùng một kho sạch, cùng máy: 1,83 giây của E3 đo trên máy khác).
"""

import os
import subprocess
import sys
import time
import types
from unittest import mock

import pandas as pd

from experiments.chung import duong_dan as dd
from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao
from experiments.chung.khung import Khung
from experiments.chung.moi_truong import DOT_3, MoiTruong, ghi_moi_truong
from experiments.e34 import bang_lau, chay_e3

E3_GOC = "973b7fe:experiments/ket_qua/E3/E3_catalog.csv"               # kết quả trước khi sửa (nhánh exp/e3-e4)
CODE_CU = "584d526:governance/catalog_reconcile.py"
VIEN_CO = "hospital_146"                                               # viện đông bệnh nhân nhất, có cả khi thử nhanh
# Cùng dạng với bang_lau.CAC_MUC; mỗi mục là đúng một tệp
MUC_MOI = [
    ("csv_nam_thang", "moi", "ai_ready", "lau_xuat.csv", "tep", "một tệp CSV nằm thẳng ở tầng AI-ready, không trong thư mục nào"),
    ("raw_ngoai_mau", "moi", "raw", "lau_tai_len", "tep", "thư mục ở raw không theo mẫu hospital_*, tệp bên trong đúng tên mẫu"),
    ("raw_vien_da_dang_ky", "moi", "raw", VIEN_CO, "tep", "tệp CSV sai tên mẫu trong một đợt gửi của viện ĐÃ đăng ký"),
    ("tep_trong_bang", "moi", "ai_ready", "ai_ready_encounters", "tep",
     "tệp Parquet chép vào bên trong thư mục của bảng AI-ready ĐÃ đăng ký"),
]
TEP_MOI = {"csv_nam_thang": "lau_xuat.csv", "raw_ngoai_mau": f"lau_tai_len/{DOT_3}/patient.csv",
           "raw_vien_da_dang_ky": f"{VIEN_CO}/{DOT_3}/lau_ban_sao.csv", "tep_trong_bang": "ai_ready_encounters/lau_chep_tay.parquet"}


def _duong_moi(tang: dict) -> list[str]:
    import lake

    return [lake.join(tang[t], *TEP_MOI[ma].split("/")) for ma, _, t, _, _, _ in MUC_MOI]


def tao_moi(tang: dict) -> None:
    import lake

    df = pd.DataFrame({"patientunitstayid": [1, 2, 3], "gia_tri": [0.5, 1.5, 2.5]})
    for duong in _duong_moi(tang):
        with lake.open(duong, "wb") as f:
            (df.to_parquet if duong.endswith(".parquet") else df.to_csv)(f, index=False)


def don_moi(tang: dict) -> list[str]:
    """Xóa đúng các tệp của MUC_MOI (hai mục nằm trong thư mục có thật nên không xóa theo thư mục)."""
    import lake

    co = [d for d in _duong_moi(tang) if lake.exists(d)]
    for d in co:
        lake.rmtree(d) if lake.is_remote(d) else os.remove(d)
    return co


def do_catalog_moi(mt) -> dict:
    with mock.patch.multiple(bang_lau, CAC_MUC=MUC_MOI, tao=tao_moi, don=don_moi):
        kq = chay_e3.do_catalog(mt)
    return {ten.replace("E3_catalog", "E3_catalog_moi"): dong for ten, dong in kq.items()}


def do_thoi_gian(mt, so_lan: int = 5) -> dict:
    """find_unregistered (chỉ quét, không ghi vi phạm) của code cũ và mới, xen kẽ, trên cùng kho sạch."""
    from governance import catalog_reconcile as moi

    cu = types.ModuleType("catalog_reconcile_cu")
    cu.__file__ = moi.__file__
    exec(subprocess.run(["git", "show", CODE_CU], cwd=dd.ROOT, capture_output=True, text=True, check=True).stdout, cu.__dict__)
    dong = []
    for lan in range(so_lan):
        for ten, md in (("cu", cu), ("moi", moi)):
            dau = time.perf_counter()
            bao = md.find_unregistered(None, mt.raw, mt.std, mt.ai)
            dong.append({"code": ten, "lan": lan, "giay": round(time.perf_counter() - dau, 3), "so_bao": len(bao)})
    return {"E3_catalog_thoi_gian.csv": dong}


def bao_cao(thu_muc: str) -> None:
    import csv
    import io

    truoc = {d["ma"]: d["phat_hien"] for d in csv.DictReader(io.StringIO(subprocess.run(
        ["git", "show", E3_GOC], cwd=dd.ROOT, capture_output=True, text=True, check=True).stdout))}
    chu = {"True": "phát hiện", "False": "SÓT"}
    doan = []
    for ten, tieu_de in (("E3_catalog", "7 mục cũ"), ("E3_catalog_moi", "Nhóm \"moi\": 4 mục mới")):
        c, dc = doc_bang(thu_muc, f"{ten}.csv"), doc_bang(thu_muc, f"{ten}_doi_chung.csv")
        if not len(c):
            continue
        bang = pd.DataFrame({"Mục": c["ma"], "Tầng": c["tang"], "Mô tả": c["mo_ta"],
                             **({"Trước sửa (E3)": [chu[truoc[m]] for m in c["ma"]]} if ten == "E3_catalog" else {}),
                             "Sau sửa": c["phat_hien"].map(chu), "Cảnh báo ở": c["bang_bi_bao"], "Có ghi vi phạm": c["co_vi_pham"]})
        doan += [f"## {tieu_de}: phát hiện {(c['phat_hien'] == 'True').sum()}/{len(c)}", bang_md(bang),
                 "Báo nhầm và thời gian quét (lúc có mục lạ, gồm cả ghi vi phạm):", bang_md(dc.drop(columns="don_vi"))]
    t = doc_bang(thu_muc, "E3_catalog_thoi_gian.csv")
    if len(t):
        t["giay"] = t["giay"].astype(float)
        doan += ["## Thời gian quét, cùng máy, cùng kho sạch (giây)",
                 bang_md(t.groupby("code")["giay"].agg(["count", "median", "min", "max"]).reset_index())]
    doan.append("Mục `raw_ten_tep_la` chấm theo cách mới: đạt khi có cảnh báo chỉ đúng thư mục viện đó. Các mục khác chấm như E3.")
    ghi_bao_cao(thu_muc, "E3_sau_sua", doan)


def main() -> int:
    thu_nhanh = "--thu-nhanh" in sys.argv[1:]
    thu_muc = dd.thu_muc_ket_qua("E3_sau_sua", thu_nhanh)
    khung = Khung("E3_sau_sua", thu_muc)
    dau = time.perf_counter()
    khung.nhat_ky(f"Bắt đầu {'thử nhanh' if thu_nhanh else 'đủ viện'}")
    ghi_moi_truong(thu_muc, "sqlite")
    mt = MoiTruong("nhanh_e3_sau_sua" if thu_nhanh else "e3_sau_sua", "sqlite", tep_log=khung.duong("chay.log"))
    khung.bo_that_bai("nen")
    khung.dat_ke_hoach(["nen", "catalog", "catalog_moi", "thoi_gian"])
    tang = chay_e3._tang(mt)
    khung.khoi_phuc = lambda: bang_lau.don(tang) + don_moi(tang)
    try:
        moi = mt.chuan_bi(mt.vien_thu_nhanh(("c2012",)) if thu_nhanh else None)
        khung.khoi_phuc()
        if moi and khung.da_xong("nen"):
            raise SystemExit("Kho / DB của lần trước không còn: xóa thư mục kết quả rồi chạy lại từ đầu")
        if not khung.chay_don_vi("nen", lambda: {"E3_lan_chay.csv": [chay_e3.chay_sach(mt, "nền sạch")]}):
            raise SystemExit("Không dựng được nền sạch, xem nhat_ky.md / chay.log")
        import lake

        khung.nhat_ky(f"Kho có {len(lake.listdir(mt.raw))} viện, {len(lake.walk_files(mt.raw))} tệp raw")
        khung.chay_don_vi("catalog", lambda: chay_e3.do_catalog(mt))
        khung.chay_don_vi("catalog_moi", lambda: do_catalog_moi(mt))
        khung.chay_don_vi("thoi_gian", lambda: do_thoi_gian(mt))
        khung.nhat_ky(f"Dọn lần cuối: {khung.khoi_phuc() or 'không còn mục lạ nào'}")
    finally:
        mt.ket_thuc()
    t = khung.tom_tat_tien_do()
    khung.nhat_ky(f"Xong sau {(time.perf_counter() - dau) / 60:.1f} phút: {t['xong']}/{t['tong']} phần XONG, {t['that_bai']} THAT_BAI")
    bao_cao(thu_muc)
    return 1 if t["that_bai"] else 0


if __name__ == "__main__":
    raise SystemExit(main())

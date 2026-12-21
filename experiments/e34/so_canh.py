"""So đồ thị lineage chuẩn (lineage_chuan.csv, soạn tay từ code) với cạnh hệ thống thu được. Thuần Python."""

import os
import re

from experiments.chung.khung import doc_csv

TEP_CHUAN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "lineage_chuan.csv")
TRUC_TIEP, GIAN_TIEP = "truc_tiep", "gian_tiep"
LOAI_CUA_KIND = {"direct": TRUC_TIEP, "indirect": GIAN_TIEP}
NGUON_GOC = "challenge2012"
_MAU_RAW = re.compile(r"^(raw_[a-z]+)_hospital_.+$")

# Cạnh = (bảng nguồn, cột nguồn, bảng đích, cột đích)


def doc_chuan(tep: str = TEP_CHUAN) -> dict[tuple, str]:
    """{cạnh: loại}."""
    return {(d["bang_nguon"], d["cot_nguon"], d["bang_dich"], d["cot_dich"]): d["loai"] for d in doc_csv(tep)}


def gop_ten(bang: str) -> str:
    """raw_patient_hospital_146 -> raw_patient_hospital_*; các bảng gốc của Challenge 2012 -> challenge2012."""
    khop = _MAU_RAW.match(bang)
    if khop:
        return f"{khop.group(1)}_hospital_*"
    return NGUON_GOC if bang.startswith(f"nguon_{NGUON_GOC}") else bang


def gop_canh_he_thong(cac_canh: list[dict]) -> list[dict]:
    """
    Cạnh của nền tảng (get_lineage_edges) gộp viện: mỗi cạnh một dòng, kèm nguồn thu, loại và số viện có cạnh. Cùng một cạnh
    mà các viện có loại khác nhau -> trực tiếp (có ít nhất một viện chép giá trị).
    """
    gop: dict = {}
    for c in cac_canh:
        khoa = (gop_ten(c["source_table"]), c["source_column"], gop_ten(c["target_table"]), c["target_column"])
        g = gop.setdefault(khoa, {"origin": set(), "loai": set(), "so_canh_goc": 0})
        g["origin"].add(c["origin"])
        g["loai"].add(LOAI_CUA_KIND[c["kind"]])
        g["so_canh_goc"] += 1
    return [{"bang_nguon": k[0], "cot_nguon": k[1], "bang_dich": k[2], "cot_dich": k[3],
             "loai": TRUC_TIEP if TRUC_TIEP in g["loai"] else GIAN_TIEP, "origin": "|".join(sorted(g["origin"])),
             "so_canh_goc": g["so_canh_goc"]} for k, g in sorted(gop.items())]


def canh_cua(dong: list[dict]) -> dict[tuple, str]:
    return {(d["bang_nguon"], d["cot_nguon"], d["bang_dich"], d["cot_dich"]): d["loai"] for d in dong}


PHEP_DO = {"L1": "cạnh trực tiếp trong pipeline Spark (không gồm _file)", "L2": "cạnh gián tiếp trong pipeline Spark",
           "L3": "_file → source_hospital / source_batch (siêu dữ liệu)", "L4": "Challenge 2012 → raw, cạnh trực tiếp (so với sổ nguồn)"}
LIET_KE = "L4_liet_ke"


def doc_pham_vi(tep: str = TEP_CHUAN) -> dict[tuple, str]:
    """{cạnh chuẩn: L1 | L2 | L3 | L4 | L4_liet_ke}."""
    return {(d["bang_nguon"], d["cot_nguon"], d["bang_dich"], d["cot_dich"]): d["pham_vi"] for d in doc_csv(tep)}


def pham_vi_he_thong(canh: tuple, loai: str) -> str:
    """Phép đo mà một cạnh hệ thống thuộc về, chỉ theo nguồn, cột và loại HỆ THỐNG ghi (không nhìn chuẩn)."""
    if canh[0] == NGUON_GOC:
        return "L4"
    if canh[1] == "_file":
        return "L3"
    return "L1" if loai == TRUC_TIEP else "L2"


def cham(chuan_pv: dict[tuple, str], thu: dict[tuple, str]) -> dict[str, dict]:
    """
    Chấm RIÊNG từng phép đo, không có con số gộp. Mỗi phép: cạnh chuẩn, cạnh hệ thống, đúng, thừa, thiếu, precision, recall và danh sách.
    Sai loại (chuẩn trực tiếp, hệ thống ghi gián tiếp hoặc ngược lại) là thiếu ở phép này và thừa ở phép kia.
    L4: cạnh hệ thống trùng một cạnh gián tiếp chỉ liệt kê của chuẩn không tính đúng cũng không tính thừa (sổ nguồn không ghi loại).
    """
    kq = {}
    liet_ke = {k for k, pv in chuan_pv.items() if pv == LIET_KE}
    for ma in PHEP_DO:
        a = {k for k, pv in chuan_pv.items() if pv == ma}
        b = {k for k, loai in thu.items() if pham_vi_he_thong(k, loai) == ma}
        bo_qua = b & liet_ke
        b -= bo_qua
        kq[ma] = {"so_canh_chuan": len(a), "so_canh_he_thong": len(b), "dung": len(a & b), "precision": len(a & b) / len(b) if b else None,
                  "recall": len(a & b) / len(a) if a else None, "thua": sorted(b - a), "thieu": sorted(a - b), "bo_qua": sorted(bo_qua)}
    return kq


def canh_lech(chuan_pv: dict, thu: dict) -> list[dict]:
    """Danh sách cạnh thừa / thiếu của từng phép đo; ghi chú khi lệch chỉ vì khác loại trực tiếp / gián tiếp."""
    dong = []
    for ma, k in cham(chuan_pv, thu).items():
        for kieu in ("thieu", "thua"):
            for c in k[kieu]:
                ben_kia = c in thu if kieu == "thieu" else c in chuan_pv
                dong.append({"phep_do": ma, "lech": kieu, "bang_nguon": c[0], "cot_nguon": c[1], "bang_dich": c[2], "cot_dich": c[3],
                             "loai_he_thong": thu.get(c, ""), "ghi_chu": "có ở cả hai bên, khác loại" if ben_kia else ""})
    return dong


def l5(canh: dict[tuple, str], cot_ai: list[tuple[str, str]]) -> list[dict]:
    """Mỗi cột AI-ready: các cột nguồn (raw hoặc nguồn gốc) đi ngược tới được CHỈ qua cạnh trực tiếp, không kể _file."""
    tt = [k for k, loai in canh.items() if loai == TRUC_TIEP and k[1] != "_file"]
    return [{"bang": b, "cot": c, "cot_nguon": sorted(f"{t}.{x}" for t, x in nguon_goc(tt, (b, c)) if t.startswith("raw_") or t == NGUON_GOC)}
            for b, c in cot_ai]


def nguon_goc(canh, dich: tuple[str, str]) -> set[tuple[str, str]]:
    """Mọi (bảng, cột) đi ngược được từ `dich` = (bảng, cột), không kể chính nó."""
    vao: dict = {}
    for bn, cn, bd, cd in canh:
        vao.setdefault((bd, cd), set()).add((bn, cn))
    da_qua, cho = set(), [dich]
    while cho:
        for n in vao.get(cho.pop(), ()):
            if n not in da_qua:
                da_qua.add(n)
                cho.append(n)
    return da_qua

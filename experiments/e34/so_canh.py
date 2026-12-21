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


def _dem(chuan: set, thu: set) -> dict:
    dung = len(chuan & thu)
    return {"so_canh_chuan": len(chuan), "so_canh_he_thong": len(thu), "dung": dung, "thua": len(thu - chuan),
            "thieu": len(chuan - thu), "precision": dung / len(thu) if thu else None,
            "recall": dung / len(chuan) if chuan else None}


def so_sanh(chuan: dict, thu: dict) -> dict[str, dict]:
    """
    Ba cách so:
      tat_ca        mọi cạnh, không xét loại
      chi_truc_tiep chỉ cạnh trực tiếp ở cả hai phía
      ca_loai       mọi cạnh, cạnh đúng phải đúng cả loại trực tiếp / gián tiếp
    """
    def truc_tiep(canh):
        return {k for k, loai in canh.items() if loai == TRUC_TIEP}

    return {"tat_ca": _dem(set(chuan), set(thu)), "chi_truc_tiep": _dem(truc_tiep(chuan), truc_tiep(thu)),
            "ca_loai": _dem(set(chuan.items()), set(thu.items()))}


def canh_lech(chuan: dict, thu: dict) -> list[dict]:
    """Danh sách cạnh thừa / thiếu / sai loại."""
    def dong(kieu, k, a, b):
        return {"lech": kieu, "bang_nguon": k[0], "cot_nguon": k[1], "bang_dich": k[2], "cot_dich": k[3],
                "loai_chuan": a, "loai_he_thong": b}

    return ([dong("thieu", k, chuan[k], "") for k in sorted(set(chuan) - set(thu))]
            + [dong("thua", k, "", thu[k]) for k in sorted(set(thu) - set(chuan))]
            + [dong("sai_loai", k, chuan[k], thu[k]) for k in sorted(set(chuan) & set(thu)) if chuan[k] != thu[k]])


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


def tren_duong_toi_ai(canh: dict, cot_ai: list[tuple[str, str]]) -> dict:
    """Các cạnh nằm trên đường tới một cột AI-ready."""
    toi = set(cot_ai)
    for c in cot_ai:
        toi |= nguon_goc(canh, c)
    return {k: loai for k, loai in canh.items() if (k[2], k[3]) in toi}


def truy_ve_raw(chuan: dict, thu: dict, cot_ai: list[tuple[str, str]]) -> list[dict]:
    """
    Mỗi cột AI-ready: đồ thị hệ thống đi ngược được tới cột raw nào, so với chuẩn. truy_duoc = tới ít nhất một cột raw;
    du_goc = tới mọi cột raw mà chuẩn có; dung_goc = đúng bằng tập của chuẩn. chuan_co_goc = False: chính chuẩn cũng không đi được về
    raw (khi chỉ theo cạnh trực tiếp: cột chỉ có cạnh gián tiếp) -> không tính vào mẫu số.
    """
    kq = []
    for bang, cot in cot_ai:
        a, b = ({f"{t}.{c}" for t, c in nguon_goc(d, (bang, cot)) if t.startswith("raw_")} for d in (chuan, thu))
        kq.append({"bang": bang, "cot": cot, "chuan_co_goc": bool(a), "truy_duoc": bool(b), "du_goc": bool(b) and a <= b, "dung_goc": bool(b) and a == b,
                   "goc_thieu": "; ".join(sorted(a - b)), "goc_thua": "; ".join(sorted(b - a))})
    return kq

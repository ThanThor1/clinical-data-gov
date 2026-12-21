"""
Sinh thiết kế E1 (thuần Python, tất định): chọn viện, liệt kê lượt, xếp lượt vào các lần chạy.

Mở rộng (thêm viện / thêm seed) GIỮ NGUYÊN mọi lượt và lần chạy cũ, chỉ nối thêm lần chạy mới.
"""

import random

from experiments.e1.loi import (CUONG_DO, LOI_CAU_TRUC, LOI_CODE, LOI_DON_VI, LOI_GIA_TRI, NHOM_LOI)

SEED_GOC = 42
NHOM_VIEN = ("vua", "nho", "lon")          # thứ tự luân phiên khi chọn viện: 10 viện = 4 vừa + 3 nhỏ + 3 lớn
COT = ["lan_chay", "loai_loi", "nhom_loi", "cuong_do", "seed", "vien", "nhom_vien", "lan_lap"]
# Hai loại này tác động mức cả bảng (gate3 chặn cả bảng / kéo trung vị chung) -> mỗi lần chạy nhiều nhất một lượt mỗi loại
MOT_LUOT_MOI_LAN = set(LOI_DON_VI)


def phan_nhom(so_bn: dict[str, int]) -> dict[str, str]:
    """Viện -> nho / vua / lon theo tam phân vị số bệnh nhân (xếp hạng, hòa thì mã nhỏ trước)."""
    xep = sorted(so_bn, key=lambda v: (so_bn[v], int(v) if v.isdigit() else 0, v))
    n = len(xep)
    return {v: ("nho" if i < n / 3 else "vua" if i < 2 * n / 3 else "lon") for i, v in enumerate(xep)}


def thu_tu_vien(ung_vien: list[str], nhom: dict[str, str]) -> list[str]:
    """
    Thứ tự chọn viện tất định: xáo từng nhóm bằng SEED_GOC rồi lấy luân phiên. N viện = N viện đầu của danh sách này, nên tăng
    N chỉ thêm viện.
    """
    theo_nhom = {}
    for g in NHOM_VIEN:
        ds = sorted(v for v in ung_vien if nhom[v] == g)
        random.Random(f"{SEED_GOC}-{g}").shuffle(ds)
        theo_nhom[g] = ds
    ket_qua = []
    while any(theo_nhom.values()):
        for g in NHOM_VIEN:
            if theo_nhom[g]:
                ket_qua.append(theo_nhom[g].pop(0))
    return ket_qua


def liet_ke_luot(cac_vien: list[str], seeds: list[int], nhom: dict[str, str]) -> list[dict]:
    """Mọi lượt tiêm dữ liệu của thiết kế (chưa xếp lần chạy)."""
    def luot(loai, cd, seed, v):
        return {"loai_loi": loai, "nhom_loi": NHOM_LOI[loai], "cuong_do": cd, "seed": seed, "vien": v,
                "nhom_vien": nhom[v], "lan_lap": ""}

    ds = [luot(loai, "", SEED_GOC, v) for loai in LOI_CAU_TRUC for v in cac_vien]
    ds += [luot(loai, cd, s, v) for loai in LOI_GIA_TRI for cd in CUONG_DO for s in seeds for v in cac_vien]
    ds += [luot(loai, "", SEED_GOC, v) for loai in LOI_DON_VI for v in cac_vien]
    return ds


def _khoa(d: dict) -> tuple:
    return d["loai_loi"], d["cuong_do"], int(d["seed"]), str(d["vien"])


def xep_lan_chay(luot: list[dict], moi_lan: int, truoc: set[str], ke_nhau_khac_vien: bool = True) -> list[list[dict]]:
    """
    Xếp lượt vào các lần chạy: nhiều nhất `moi_lan` lượt, mỗi lượt một viện khác nhau, hai lần liền nhau không chung viện,
    nhiều nhất một lượt mỗi loại trong MOT_LUOT_MOI_LAN. Tham lam: ưu tiên viện còn nhiều lượt nhất, hòa thì ngẫu nhiên SEED_GOC.
    """
    rng = random.Random(SEED_GOC)
    con = list(luot)
    rng.shuffle(con)
    ket_qua, vien_truoc = [], set(truoc)
    while con:
        dem = {}
        for d in con:
            dem[d["vien"]] = dem.get(d["vien"], 0) + 1
        # lượt "một mình một lần" đi trước để không dồn cục về cuối
        thu_tu = sorted(range(len(con)), key=lambda i: (-dem[con[i]["vien"]], con[i]["loai_loi"] not in MOT_LUOT_MOI_LAN, i))
        chon, vien, loai = [], set(), set()
        for i in thu_tu:
            d = con[i]
            if len(chon) == moi_lan:
                break
            if d["vien"] in vien or (ke_nhau_khac_vien and d["vien"] in vien_truoc):
                continue
            if d["loai_loi"] in MOT_LUOT_MOI_LAN and d["loai_loi"] in loai:
                continue
            chon.append(i)
            vien.add(d["vien"])
            loai.add(d["loai_loi"])
        ket_qua.append([con[i] for i in chon])          # rỗng = chỉ còn viện của lần trước: chèn một lần chạy sạch
        bo = set(chon)
        con = [d for i, d in enumerate(con) if i not in bo]
        vien_truoc = vien
    return ket_qua


def sinh(cac_vien: list[str], seeds: list[int], nhom: dict[str, str], cu: list[dict] | None = None, moi_lan: int = 5,
         so_lap_code: int = 1, ke_nhau_khac_vien: bool = True) -> list[dict]:
    """
    Thiết kế đầy đủ (một dòng mỗi lượt, cột COT). `cu`: thiết kế đã có (đọc từ thiet_ke.csv) -> giữ nguyên, nối thêm lượt mới
    vào các lần chạy mới. Lần chạy tiêm dữ liệu: T001...; lỗi code: C01... (xem luot_code).
    """
    cu = [dict(d) for d in (cu or [])]
    da_co = {_khoa(d) for d in cu if d["nhom_loi"] != "code"}
    moi = [d for d in liet_ke_luot(cac_vien, seeds, nhom) if _khoa(d) not in da_co]
    cac_t = [d["lan_chay"] for d in cu if d["lan_chay"].startswith("T")]
    so_cuoi = max((int(t[1:]) for t in cac_t), default=0)
    truoc = {str(d["vien"]) for d in cu if d["lan_chay"] == f"T{so_cuoi:03d}"}
    dong = list(cu)
    for i, nhom_luot in enumerate(xep_lan_chay(moi, moi_lan, truoc, ke_nhau_khac_vien), so_cuoi + 1):
        ma = f"T{i:03d}"
        if not nhom_luot:
            dong.append({**dict.fromkeys(COT, ""), "lan_chay": ma, "loai_loi": "chay_sach", "nhom_loi": "sach"})
        dong += [{"lan_chay": ma, **d} for d in nhom_luot]
    if not any(d["nhom_loi"] == "code" for d in cu):
        dong += luot_code(cac_vien, nhom, so_lap_code)
    return [{c: d.get(c, "") for c in COT} for d in dong]


def luot_code(cac_vien: list[str], nhom: dict[str, str], so_lap_code: int = 1) -> list[dict]:
    """
    Lượt lỗi code C01...: mỗi (loại lỗi x điều kiện) so_lap_code lần, thứ tự loại -> chi_code -> code_va_du_lieu. Mặc định 1 lần:
    lỗi giả lập là tất định, lặp lại cùng code trên cùng dữ liệu không cho thêm thông tin (thiet_ke.md, "Lỗi code").
    """
    dong, so = [], 0
    for loai in LOI_CODE:
        for dieu_kien in ("chi_code", "code_va_du_lieu"):
            for lap in range(1, so_lap_code + 1):
                v = cac_vien[so % len(cac_vien)] if dieu_kien == "code_va_du_lieu" else ""
                so += 1
                dong.append({"lan_chay": f"C{so:02d}", "loai_loi": loai, "nhom_loi": "code", "cuong_do": dieu_kien,
                             "seed": SEED_GOC + lap - 1, "vien": v, "nhom_vien": nhom.get(v, ""), "lan_lap": lap})
    return [{c: d.get(c, "") for c in COT} for d in dong]


def theo_lan_chay(thiet_ke: list[dict]) -> dict[str, list[dict]]:
    ket_qua: dict[str, list[dict]] = {}
    for d in thiet_ke:
        ket_qua.setdefault(d["lan_chay"], []).append(d)
    return ket_qua

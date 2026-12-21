"""E1 - Phát hiện và chặn lô lỗi: hiệu chỉnh -> thiết kế -> tiêm lỗi (T...) -> lỗi code (C...) -> E1b đủ điều kiện gate3 (G...)."""

import time

from experiments.chung import danh_gia as dg
from experiments.chung.khung import doc_csv, doc_json, ghi_csv, ghi_json
from experiments.chung.moi_truong import DOT_3, MoiTruong, json_gon
from experiments.e1 import e1b, loi, thiet_ke

GIOI_HAN_GIO = 6
SO_VIEN = 10
SEEDS = [42, 43]
COT_LUOT = ["lan_chay", "run_id", "loai_loi", "nhom_loi", "cuong_do", "seed", "vien", "nhom_vien", "bang_bi_tiem", "lo",
            "so_dong_lo", "so_o_sua", "ket_qua", "cong_bat", "cac_cong", "error_type", "dung_lo", "bang_ai_bi_anh_huong",
            "anh_huong_dung", "so_dong_lot_ai", "da_resolved", "thoi_gian_chay_s", "mo_ta", "chi_tiet_vi_pham"]
# Cột / biến mà vi phạm do lượt tiêm gây ra có thể mang tên (raw và standardized); vi phạm mới ở cột khác không tính là phát hiện
COT_LIEN_QUAN = {"doi_ten": {"admissionweight", "weight"}, "doi_kieu": {"admissionweight"}, "xoa_cot": {"gender"},
                 "thieu_can_nang": {"admissionweight", "weight_kg"}, "nhip_tim_500": {"heartrate"},
                 "glucose_mmol": {"labresult", "glucose"}, "can_nang_pound_nguon": {"admissionweight", "weight_kg"}}
COT_LAN = ["lan_chay", "run_id", "loai", "so_luot_tiem", "so_lo_sach_da_kiem", "so_lo_sach_bi_chan",
           "so_lo_sach_bi_canh_bao", "so_lo_bi_keo_theo", "thoi_gian_s", "trang_thai_run", "ai_ready"]


def _gold(kq: dict) -> str:
    g = kq.get("ai_gold") or {}
    return json_gon({k: (None if v is None else len(v) if hasattr(v, "columns") else int(v)) for k, v in g.items()})


def dong_lan_chay(ma, kq, loai, so_luot, dem, trang_thai) -> dict:
    d = {"lan_chay": ma, "run_id": kq["run_id"], "loai": loai, "so_luot_tiem": so_luot, **dem,
         "thoi_gian_s": round(kq["giay"], 1), "trang_thai_run": trang_thai, "ai_ready": _gold(kq)}
    return {c: d[c] for c in COT_LAN}


def nguong_can_nang() -> dict:
    """Ngưỡng thật đang áp dụng: hợp đồng raw_patient và luật 1% của gate2."""
    from governance.contracts import MIN_DONG_LOI_MAC_DINH
    from governance.gates import NGUONG_TY_LE_DONG
    from governance_client.hop_dong import find_contract

    hd = find_contract("raw_patient_hospital_x")
    return {"ty_le_dong_pct": float(NGUONG_TY_LE_DONG), "toi_thieu": int(hd.get("min_bad_rows", MIN_DONG_LOI_MAC_DINH)),
            "max_null_pct": float(hd["columns"]["admissionweight"]["max_null_pct"])}


def do_lan_chay(mt: MoiTruong, kq: dict) -> dict:
    """Vi phạm (theo lô), lô, trạng thái của lần chạy `kq`."""
    from governance_client import provenance
    from governance_client.vi_pham import get_violations

    vp = get_violations(run_id=kq["run_id"])
    return {"vi_pham": vp, "theo_lo": dg.vi_pham_theo_lo(vp), "cac_lo": provenance.get_batches(kq["run_id"]),
            "trang_thai": mt.trang_thai_run(kq["run_id"])}


def _cat(chu, n=400):
    return " ".join(str(chu).split())[:n]


# ---------------------------------------------------------------------------
# Hiệu chỉnh
# ---------------------------------------------------------------------------

def chay_tham_chieu(mt: MoiTruong, ma: str = "HC_day_du") -> dict:
    """
    Lần chạy sạch đầu tiên: mọi lô bị chặn / cảnh báo ở đây là lỗi tự nhiên của dữ liệu thật. DB đã có lần chạy nào (lần trước
    bị ngắt / lỗi giữa chừng) thì xóa đầu ra + DB trước: tham chiếu và t_day_du phải là của một lần chạy ĐẦY ĐỦ lần đầu.
    """
    import json

    from governance_client import provenance

    if provenance.get_runs(limit=1):
        mt.dung_spark()
        mt.lam_moi_dau_ra()
    kq = mt.chay(f"{mt.ten} {ma}: chạy sạch, đầy đủ")
    do = do_lan_chay(mt, kq)
    lo = [{"loai_bang": dg.loai_cua(b["table_name"]), "lo": b["batch"], "bang": b["table_name"], "so_dong": b["row_count"],
           "trang_thai": b["status"], "checksum": b["checksum"]} for b in do["cac_lo"]]
    tu_nhien = dg.lo_bat_thuong(do["cac_lo"], do["theo_lo"])
    vp = [{"run_id": kq["run_id"], "error_type": v["error_type"], "severity": v["severity"], "bang": v["affected_table"],
           "lo": v["batch"], "bang_ai": v["affected_ai_table"], "details": _cat(v["details"])} for v in do["vi_pham"]]
    dong = dong_lan_chay(ma, kq, "tham_chieu", 0,
                         {"so_lo_sach_da_kiem": len(lo) - len(tu_nhien), "so_lo_sach_bi_chan": 0,
                          "so_lo_sach_bi_canh_bao": 0, "so_lo_bi_keo_theo": 0}, do["trang_thai"])
    if any(v is None for v in json.loads(dong["ai_ready"]).values()):
        raise RuntimeError(f"Lần chạy sạch không ghi đủ 3 bảng AI-ready: {dong['ai_ready']}")
    return {"dong": dong, "lo": lo, "tu_nhien": tu_nhien, "vi_pham": vp}


def hieu_chinh(mt, khung, thu_nhanh: bool) -> None:
    def day_du():
        tc = chay_tham_chieu(mt)
        return {"E1_hieu_chinh.csv": [tc["dong"]], "lo_tham_chieu.csv": tc["lo"],
                "lo_loi_tu_nhien.csv": tc["tu_nhien"], "vi_pham_tham_chieu.csv": tc["vi_pham"]}

    if khung.da_xong("HC_day_du") and not doc_csv(khung.duong("lo_tham_chieu.csv")):
        # Lần trước THAT_BAI: không có tham chiếu thì không làm tiếp được gì, nên thử lại thay vì bỏ qua
        khung.bo_that_bai("HC_day_du")
    khung.chay_don_vi("HC_day_du", day_du)
    if not doc_csv(khung.duong("lo_tham_chieu.csv")):
        raise SystemExit("Hiệu chỉnh thất bại: không có lần chạy sạch tham chiếu, xem nhat_ky.md / chay.log")
    from pipeline import inject_errors

    xep = [v for v in inject_errors.xep_hang_vien() if inject_errors.get_batch_3_dir(v)]
    vien = xep[len(xep) // 2]
    for lan in range(1, (1 if thu_nhanh else 3) + 1):
        def tang_dan(lan=lan):
            mt.khoi_phuc()
            mt.gui_lai_hop_le(vien, 1000 + lan)
            kq = mt.chay(f"E1 HC_tang_dan_{lan}: chỉ viện {vien} đổi đợt 3 (hợp lệ)")
            do = do_lan_chay(mt, kq)
            tu_nhien = _khoa_tu_nhien(khung)
            dem = dg.dem_lo_sach(do["cac_lo"], do["theo_lo"], set(), tu_nhien)
            bao_oan = _dong_bao_oan(f"HC_tang_dan_{lan}", kq, dem)
            return {"E1_hieu_chinh.csv": [dong_lan_chay(f"HC_tang_dan_{lan}", kq, "tang_dan", 0, dem, do["trang_thai"])],
                    "E1_lo_sach_bi_bao.csv": bao_oan}
        khung.chay_don_vi(f"HC_tang_dan_{lan}", tang_dan)


def _dong_bao_oan(ma: str, kq: dict, dem: dict) -> list[dict]:
    """Lấy (và bỏ khỏi `dem`) chi tiết các vi phạm trên lô sạch của một lần chạy."""
    return [{"lan_chay": ma, "run_id": kq["run_id"], **{**x, "details": _cat(x["details"])}} for x in dem.pop("_chi_tiet")]


def _khoa_tu_nhien(khung) -> set:
    return {(d["loai_bang"], d["lo"]) for d in doc_csv(khung.duong("lo_loi_tu_nhien.csv"))}


def thoi_gian_hieu_chinh(khung) -> dict:
    d = doc_csv(khung.duong("E1_hieu_chinh.csv"))
    day_du = [float(x["thoi_gian_s"]) for x in d if x["loai"] == "tham_chieu"]
    tang = [float(x["thoi_gian_s"]) for x in d if x["loai"] == "tang_dan"]
    return {"t_day_du": day_du[0] if day_du else None, "t_tang_dan": sum(tang) / len(tang) if tang else None}


# ---------------------------------------------------------------------------
# Chọn viện + thiết kế
# ---------------------------------------------------------------------------

def ung_vien_tiem(khung) -> tuple[list[str], dict[str, str], str]:
    """
    (viện đủ điều kiện, nhóm cỡ, mức điều kiện đã dùng). Điều kiện: eICU, đủ 3 đợt, không có lô bất thường tự nhiên ở bảng
    patient / vital / lab của đợt 3, đợt 3 có dữ liệu để tiêm (cân nặng, nhịp tim, glucose).
    """
    import lake
    from governance_client.hop_dong import is_default_source
    from pipeline import inject_errors

    lo = doc_csv(khung.duong("lo_tham_chieu.csv"))
    so_bn, dot, dong = {}, {}, {}
    for d in lo:
        v = d["lo"].split("/")[0][len("hospital_"):]
        if d["loai_bang"] == "patient":
            so_bn[v] = so_bn.get(v, 0) + int(d["so_dong"])
            dot.setdefault(v, set()).add(d["lo"])
        dong[(d["loai_bang"], d["lo"])] = int(d["so_dong"])
    du_dot = {v for v in dot if len(dot[v]) == 3 and is_default_source(v)}
    nhom = thiet_ke.phan_nhom({v: so_bn[v] for v in du_dot})
    ban = {(d["loai_bang"], d["lo"]) for d in doc_csv(khung.duong("lo_loi_tu_nhien.csv"))}

    def tiem_duoc(v):
        thu_muc = inject_errors.get_batch_3_dir(v)
        bn = inject_errors.doc_csv(lake.join(thu_muc, "patient.csv"), usecols=["admissionweight", "gender"])
        sh = inject_errors.doc_csv(lake.join(thu_muc, "vitalPeriodic.csv"), usecols=["heartrate"])
        xn = inject_errors.doc_csv(lake.join(thu_muc, "lab.csv"), usecols=["labname"])
        return (bn["admissionweight"].notna().sum() >= 2 and sh["heartrate"].notna().any()
                and xn["labname"].astype(str).str.strip().str.lower().isin(inject_errors.TEN_GLUCOSE).any())

    sach = sorted((v for v in du_dot if not any((loai, f"hospital_{v}/{DOT_3}") in ban for loai in ("patient", "vital", "lab"))
                   and tiem_duoc(v)), key=int)
    return sach, nhom, "không lô nào của đợt 3 (patient, vital, lab) bị chặn / cảnh báo tự nhiên"


def lap_thiet_ke(khung, thu_nhanh: bool, so_vien: int | None, seeds: list[int] | None) -> list[dict]:
    tep = khung.duong("thiet_ke.csv")
    cu = doi_loi_code(khung, doc_csv(tep))
    mo_rong = so_vien is not None or seeds is not None
    if cu and not mo_rong:
        return cu
    ung_vien, nhom, dieu_kien = ung_vien_tiem(khung)
    thu_tu = thiet_ke.thu_tu_vien(ung_vien, nhom)
    # Thiết kế cũ có thể tạo khi danh sách ứng viên khác: viện cũ luôn đứng đầu
    vien_cu = list(dict.fromkeys(d["vien"] for d in cu if d["vien"]))
    thu_tu = vien_cu + [v for v in thu_tu if v not in vien_cu]
    tham_so = doc_json(khung.duong("tham_so_thiet_ke.json"), {}) or {}
    if thu_nhanh:
        chon, cac_seed = thu_tu[:3], [42]
    else:
        cac_seed = sorted({*(seeds or []), *(tham_so.get("seeds") or (seeds and [42]) or SEEDS)})
        n = so_vien or tham_so.get("so_vien") or SO_VIEN
        n = max(n, len(vien_cu))
        if not cu:
            tg = thoi_gian_hieu_chinh(khung)
            tg = {**tg, "t_tang_dan": tg["t_tang_dan"] or tg["t_day_du"]}       # mọi lần tăng dần THAT_BAI: ước tính dư
            uoc = lambda k: _uoc_giay(k, cac_seed, nhom, thu_tu, tg)                        # noqa: E731
            khung.nhat_ky(f"Ước tính với {n} viện: {uoc(n) / 3600:.1f} giờ (t_day_du {tg['t_day_du']:.0f}s, "
                          f"t_tang_dan {tg['t_tang_dan']:.0f}s)")
            if uoc(n) > GIOI_HAN_GIO * 3600 and so_vien is None and n > 6:
                n = 6
                khung.nhat_ky(f"Vượt {GIOI_HAN_GIO} giờ -> tự giảm còn 6 viện, ước tính {uoc(6) / 3600:.1f} giờ")
        if len(thu_tu) < n:
            khung.nhat_ky(f"Chỉ có {len(thu_tu)} viện đủ điều kiện, ít hơn {n} viện yêu cầu")
        chon = thu_tu[:n]
    if len(chon) < 2:
        raise SystemExit(f"Không đủ viện để tiêm lỗi (có {len(chon)})")
    # Thử nhanh: 3 viện không thể tránh trùng viện giữa hai lần liền nhau
    moi_lan = 5 if len(chon) >= 10 else max(1, min(5, len(chon) // 2))
    if thu_nhanh:
        nhanh = [d for d in thiet_ke.liet_ke_luot(chon, cac_seed, nhom)]
        giu, thay = [], set()
        for i, d in enumerate(nhanh):                          # 1 lượt mỗi loại / mức, xoay vòng viện
            k = (d["loai_loi"], d["cuong_do"])
            if k not in thay and d["vien"] == chon[len(thay) % len(chon)]:
                giu.append(d)
                thay.add(k)
        lan = thiet_ke.xep_lan_chay(giu, len(chon), set(), ke_nhau_khac_vien=False)
        dong = [{"lan_chay": f"T{i:03d}", **d} for i, ds in enumerate(lan, 1) for d in ds]
        moi = thiet_ke.sinh([], [], nhom, dong, so_lap_code=0)
        for i, (loai, dk) in enumerate((x, y) for x in loi.LOI_CODE for y in ("chi_code", "code_va_du_lieu")):
            v = chon[i % len(chon)] if dk == "code_va_du_lieu" else ""
            moi.append({"lan_chay": f"C{i + 1:02d}", "loai_loi": loai, "nhom_loi": "code", "cuong_do": dk, "seed": 42,
                        "vien": v, "nhom_vien": nhom.get(v, ""), "lan_lap": 1})
    else:
        moi = thiet_ke.sinh(chon, cac_seed, nhom, cu, moi_lan)
    # Tham số ghi TRƯỚC: bị kill giữa hai lệnh thì lần sau vẫn thấy chưa có thiet_ke.csv và lập lại y hệt
    ghi_json(khung.duong("tham_so_thiet_ke.json"),
             {"so_vien": len(chon), "seeds": cac_seed, "cac_vien": chon, "dieu_kien_chon_vien": dieu_kien,
              "so_vien_du_dieu_kien": len(ung_vien), "nguong": nguong_can_nang(),
              "nhom_cua_vien": {v: nhom[v] for v in chon}})
    ghi_csv(tep, moi, thiet_ke.COT)
    khung.nhat_ky(f"Thiết kế: {len(moi)} lượt, {len(thiet_ke.theo_lan_chay(moi))} đơn vị, viện {', '.join(chon)}, "
                  f"seed {cac_seed}" + (f" (giữ nguyên {len(cu)} lượt cũ)" if cu else ""))
    return moi


def doi_loi_code(khung, cu: list[dict]) -> list[dict]:
    """
    Thiết kế lập trước 2026-12-21 có 3 lần lặp mỗi (lỗi code x điều kiện) = 12 đơn vị C. Đổi sang 1 lần (4 đơn vị, thiet_ke.md mục
    "Lỗi code") CHỈ KHI chưa đơn vị C nào bắt đầu: không có trạng thái trong tien_do.json và không có dòng nào trong CSV kết quả.
    Đã có thì giữ nguyên thiết kế cũ. Bản cũ giữ ở thiet_ke_truoc_doi_loi_code.csv. Các đơn vị T, E1b không đổi.
    """
    code = [d for d in cu if d["nhom_loi"] == "code"]
    if not any(str(d.get("lan_lap", "")) not in ("", "1") for d in code):
        return cu
    cac_c = {d["lan_chay"] for d in code}
    co_dong = {d["lan_chay"].rstrip("ns") for t in ("E1_luot_thu.csv", "E1_lan_chay.csv") for d in doc_csv(khung.duong(t))}
    da_bat_dau = sorted(m for m in cac_c if khung.trang_thai(m) is not None or m in co_dong)
    if da_bat_dau:
        khung.nhat_ky(f"Không đổi thiết kế lỗi code: {', '.join(da_bat_dau)} đã chạy, giữ {len(code)} đơn vị C cũ")
        return cu
    tham_so = doc_json(khung.duong("tham_so_thiet_ke.json"), {}) or {}
    moi_code = thiet_ke.luot_code(tham_so["cac_vien"], tham_so.get("nhom_cua_vien") or {})
    moi = [d for d in cu if d["nhom_loi"] != "code"] + moi_code
    ghi_csv(khung.duong("thiet_ke_truoc_doi_loi_code.csv"), cu, thiet_ke.COT)
    ly_do = ("lỗi giả lập là tất định: lặp lại cùng code trên cùng dữ liệu không cho thêm thông tin; bớt số lần dựng lại toàn bộ")
    ghi_json(khung.duong("tham_so_thiet_ke.json"), {**tham_so, "doi_loi_code": {
        "thoi_diem": time.strftime("%Y-%m-%d %H:%M:%S"), "truoc": len(code), "sau": len(moi_code), "ly_do": ly_do,
        "quy_tac": "chạy code đã sửa khi bảng sai được ghi (lọt), ở đơn vị cuối của mỗi loại lỗi, hoặc khi có viện gửi lại"}})
    ghi_csv(khung.duong("thiet_ke.csv"), moi, thiet_ke.COT)
    giu = {d["lan_chay"] for d in moi_code}
    khung.tien_do["ke_hoach"] = [m for m in khung.tien_do["ke_hoach"] if not (m in cac_c and m not in giu)]
    khung.luu_tien_do()
    khung.nhat_ky(f"Đổi thiết kế lỗi code TRƯỚC khi đơn vị C nào chạy: {len(code)} -> {len(moi_code)} đơn vị "
                  f"({', '.join(f'{d['lan_chay']} {d['loai_loi']}/{d['cuong_do']}' + (f' viện {d['vien']}' if d['vien'] else '') for d in moi_code)}). "
                  f"Lý do: {ly_do}. Bản cũ: thiet_ke_truoc_doi_loi_code.csv")
    return doc_csv(khung.duong("thiet_ke.csv"))                # cùng dạng (chuỗi) như khi chạy tiếp đọc lại


def _uoc_giay(n, seeds, nhom, thu_tu, tg) -> float:
    tk = thiet_ke.theo_lan_chay(thiet_ke.sinh(thu_tu[:n], seeds, nhom, moi_lan=5 if n >= 10 else max(1, n // 2)))
    so_t = sum(k.startswith("T") for k in tk)
    so_c = len(tk) - so_t
    # Mỗi lỗi code, trường hợp xấu nhất: chạy lỗi + chạy code đã sửa (code đổi -> dựng lại toàn bộ). Một lần chạy sạch làm nền
    # (tăng dần: chỉ các viện vừa khôi phục) trước đơn vị C đầu tiên.
    return so_t * 1.3 * tg["t_tang_dan"] + so_c * 2 * tg["t_day_du"] + (tg["t_tang_dan"] if so_c else 0)


# ---------------------------------------------------------------------------
# Một lần chạy có tiêm lỗi dữ liệu
# ---------------------------------------------------------------------------

def _phan_loai(vp: list[dict]) -> tuple[str, str, str, str]:
    """(ket_qua, cong_bat, cac_cong, error_type) từ các vi phạm gắn đúng lô."""
    thu_tu = ["gate1", "gate2", "provenance", "drift", "gate3", "none"]
    nang = [v for v in vp if v["severity"] in dg.NANG]
    xet = nang or vp
    if not xet:
        return "LOT", "none", "", ""
    cong = sorted({v["cong"] for v in xet}, key=thu_tu.index)
    return ("CHAN" if nang else "CANH_BAO", cong[0], "|".join(cong),
            "|".join(sorted({v["error_type"] for v in xet if v["cong"] == cong[0]})))


def vi_pham_cua_luot(loai_loi: str, vp_lo: list[dict], tu_nhien: str) -> tuple[list[dict], list[dict]]:
    """
    Vi phạm của ĐÚNG lô bị tiêm -> (tính cho lượt tiêm, mới nhưng không liên quan). Tính khi: chưa có ở lần tham chiếu
    (`tu_nhien`: cột vi_pham của lo_loi_tu_nhien.csv, dạng 'LOẠI/MỨC(cột) | ...') và đúng cột bị tiêm.
    """
    cu = set(tu_nhien.split(" | "))
    moi = [v for v in vp_lo if f"{v['error_type']}/{v['severity']}({v['cot']})" not in cu]
    cot = COT_LIEN_QUAN[loai_loi]
    return [v for v in moi if v["cot"] in cot], [v for v in moi if v["cot"] not in cot]


def _khoa_vi_pham(v: dict) -> tuple:
    """Khóa so vi phạm giữa hai lần chạy: loại, mức, bảng, lô, cột (không so số liệu trong nội dung)."""
    lo = dg.quy_ve_lo(v)
    cot = lo[2] if lo else (dg._MAU_COT.match(v["details"] or "") or [None, ""])[1]
    return v["error_type"], v["severity"], v["affected_table"], lo[1] if lo else v["batch"], cot


def vi_pham_cua_loi_code(vi_pham: list[dict], tham_chieu: list[dict], bang_sai: str) -> list[dict]:
    """
    Vi phạm do lỗi code: trên bảng bị sửa code hoặc ai_ready_encounters, do bộ so lệch / gate3 / provenance ghi, KHÔNG có ở lần
    tham chiếu sạch. Lỗi code không gắn với lô nào nên cột 'cot' chỉ để phân biệt vi phạm.
    """
    cu = {_khoa_vi_pham(v) for v in tham_chieu}
    kq = []
    for v in vi_pham:
        cong = dg.cong_cua(v["error_type"])
        if (v["affected_table"] in (bang_sai, "ai_ready_encounters") and v["severity"] in (*dg.NANG, "WARNING")
                and cong in ("drift", "gate3", "provenance") and v["error_type"] not in dg.KHONG_TINH
                and _khoa_vi_pham(v) not in cu):
            kq.append({**v, "cong": cong, "cot": _khoa_vi_pham(v)[4]})
    return kq


def chay_tiem(mt, khung, ma: str, cac_luot: list[dict]) -> dict:
    tu_nhien = _khoa_tu_nhien(khung)
    ky_hieu_tu_nhien = {(d["loai_bang"], d["lo"]): d["vi_pham"] for d in doc_csv(khung.duong("lo_loi_tu_nhien.csv"))}
    ng = doc_json(khung.duong("tham_so_thiet_ke.json"))["nguong"]
    mt.khoi_phuc()                                              # sửa lại loạt trước rồi mới tiêm loạt này
    luot = [d for d in cac_luot if d["nhom_loi"] != "sach"]
    tt = {}
    for d in luot:
        def sua(tep, d=d):
            t = loi.tiem(tep, d["loai_loi"], d["cuong_do"], int(d["seed"]), ng)
            return [t["tep"]], t
        tt[d["vien"]] = mt.ghi_de_dot3(d["vien"], sua)
    kq = mt.chay(f"E1 {ma}: " + ", ".join(f"{d['loai_loi']}{'/' + d['cuong_do'] if d['cuong_do'] else ''}@{d['vien']}"
                                          for d in luot))
    do = do_lan_chay(mt, kq)
    lot = dg.DemDongLot(mt, kq["run_id"])
    dong, tiem_vao, bang_chung = [], set(), []
    for d in luot:
        t = tt[d["vien"]]
        loai = loi.LOAI_BANG[t["tep"]]
        lo = f"hospital_{d['vien']}/{DOT_3}"
        tiem_vao.add((loai, lo))
        vp, la = vi_pham_cua_luot(d["loai_loi"], do["theo_lo"].get((loai, lo), []), ky_hieu_tu_nhien.get((loai, lo), ""))
        if la:
            khung.nhat_ky(f"{ma}: lô {lo} ({loai}) có vi phạm mới nhưng ở cột khác cột bị tiêm {d['loai_loi']}, KHÔNG tính "
                          "là phát hiện: " + "; ".join(f"{v['error_type']}/{v['severity']}({v['cot']})" for v in la))
        ket_qua, cong, cac_cong, error_type = _phan_loai(vp)
        bang_ai = sorted({b for v in vp for b in v["affected_ai_table"].split(",") if b})
        dong.append({
            "lan_chay": ma, "run_id": kq["run_id"], **{k: d[k] for k in ("loai_loi", "nhom_loi", "cuong_do", "seed", "vien",
                                                                         "nhom_vien")},
            "bang_bi_tiem": f"raw_{loai}_hospital_{d['vien']}", "lo": lo, "so_dong_lo": t["so_dong_lo"],
            "so_o_sua": t["so_o_sua"], "ket_qua": ket_qua, "cong_bat": cong, "cac_cong": cac_cong,
            "error_type": error_type, "dung_lo": bool(vp), "bang_ai_bi_anh_huong": "|".join(bang_ai),
            "anh_huong_dung": loi.BANG_AI[loai] in bang_ai, "so_dong_lot_ai": lot.dem(loai, d["vien"], DOT_3),
            "da_resolved": "", "thoi_gian_chay_s": round(kq["giay"], 1), "mo_ta": t["mo_ta"],
            "chi_tiet_vi_pham": _cat(" || ".join(v["details"] for v in vp))})
        bang_chung += [{"lan_chay": ma, "run_id": kq["run_id"], "id": v["id"], "error_type": v["error_type"],
                        "severity": v["severity"], "bang": v["affected_table"], "lo": lo,
                        "bang_ai": v["affected_ai_table"], "action": v["action"], "details": _cat(v["details"])} for v in vp]
    dem = dg.dem_lo_sach(do["cac_lo"], do["theo_lo"], tiem_vao, tu_nhien)
    bao_oan = _dong_bao_oan(ma, kq, dem)
    return {"E1_luot_thu.csv": dong, "E1_lan_chay.csv": [dong_lan_chay(ma, kq, "tiem", len(luot), dem, do["trang_thai"])],
            "E1_vi_pham.csv": bang_chung, "E1_lo_sach_bi_bao.csv": bao_oan}


# ---------------------------------------------------------------------------
# Lỗi code
# ---------------------------------------------------------------------------

def _bang_ai_ghi_boi(run_id: str, bang: str) -> int:
    """Số dòng bảng AI-ready `bang` do lần chạy này ghi (0 nếu không ghi: bị chặn, hoặc còn phiên bản cũ)."""
    from governance_client import provenance

    pb = provenance.get_latest_version(bang)
    return int(pb["row_count"]) if pb and pb["run_id"] == run_id else 0


def chay_loi_code(mt, khung, ma: str, d: dict, nen: dict, cuoi_loai: bool = True) -> dict:
    """
    Một đơn vị lỗi code (thiet_ke.md, "Lỗi code"):
      1. nen["sach"] chưa đúng (vừa xong loạt tiêm, vừa khởi động lại) -> chạy sạch làm nền: đầu ra dựng từ raw gốc bằng code đúng,
         nếu không bảng standardized còn lô bị tiêm của loạt trước và "chỉ code đổi" không còn đúng nghĩa.
      2. code_va_du_lieu: viện gửi lại đợt 3 hợp lệ (khác checksum). Chạy với code lỗi.
      3. Viện gửi lại (nếu có) được khôi phục raw ngay.
      4. Chạy "code đã sửa" khi: bảng sai ĐƯỢC GHI phiên bản mới (lọt -> đưa về sạch ngay), hoặc là đơn vị cuối của loại lỗi này
         (kiểm vòng đời vi phạm của cả loại), hoặc có viện gửi lại (đầu ra phải khớp raw đã khôi phục). Bị chặn, không phải đơn vị
         cuối, không gửi lại -> bỏ qua: đầu ra vẫn dựng từ phiên bản cũ đúng, trạng thái vẫn sạch.
    E1_loi_code.csv ghi đơn vị nào có / không chạy code đã sửa, vì sao, và (đơn vị cuối) vi phạm của cả loại có RESOLVED không.
    """
    from governance_client.vi_pham import get_violations
    from pipeline import inject_errors

    tu_nhien = _khoa_tu_nhien(khung)
    bang_sai = inject_errors.LOI_PIPELINE[d["loai_loi"]][0]
    lan, oan = [], []

    def ghi_lan(m, k, o, loai):
        dem = dg.dem_lo_sach(o["cac_lo"], o["theo_lo"], set(), tu_nhien)
        oan.extend(_dong_bao_oan(m, k, dem))
        lan.append(dong_lan_chay(m, k, loai, int(loai == "loi_code"), dem, o["trang_thai"]))

    da_sach, nen["sach"] = nen.get("sach", False), False
    mt.khoi_phuc()
    if not da_sach:
        kq0 = mt.chay(f"E1 {ma}n: chạy sạch làm nền")
        ghi_lan(ma + "n", kq0, do_lan_chay(mt, kq0), "nen_sach")
    co_du_lieu = d["cuong_do"] == "code_va_du_lieu"
    if co_du_lieu:
        mt.gui_lai_hop_le(d["vien"], 2000 + int(d["seed"]))
    with inject_errors.gay_loi_pipeline(d["loai_loi"]):
        kq = mt.chay(f"E1 {ma}: lỗi code {d['loai_loi']}, {d['cuong_do']}")
    do = do_lan_chay(mt, kq)
    vp = vi_pham_cua_loi_code(do["vi_pham"], _vi_pham_tham_chieu(khung), bang_sai)
    ket_qua, cong, cac_cong, error_type = _phan_loai(vp)
    bang_sai_ghi = _bang_ai_ghi_boi(kq["run_id"], bang_sai)
    so_lot = _bang_ai_ghi_boi(kq["run_id"], "ai_ready_encounters")
    if bang_sai == "standardized_patients" and bang_sai_ghi == 0:
        so_lot = 0                                              # bảng std sai không được ghi -> AI dựng từ phiên bản cũ đúng
    # Vi phạm mức lô do chính lỗi code gây ra không phải báo oan của lô đó
    ma_vp = {v["id"] for v in vp}
    ghi_lan(ma, kq, {**do, "theo_lo": {k: con for k, ds in do["theo_lo"].items()
                                       if (con := [v for v in ds if v["id"] not in ma_vp])}}, "loi_code")
    if co_du_lieu:
        mt.khoi_phuc()                                          # viện gửi lại về raw gốc trước mọi lần chạy kế tiếp

    ly_do = [x for dk, x in ((bang_sai_ghi > 0, f"{bang_sai} được ghi phiên bản mới (lọt): đưa về sạch ngay"),
                             (cuoi_loai, "đơn vị cuối của loại lỗi: kiểm vòng đời vi phạm"),
                             (co_du_lieu, f"viện {d['vien']} gửi lại đã khôi phục: đầu ra phải khớp raw gốc")) if dk]
    run_sua, trang_thai = "", {}
    if ly_do:
        kq2 = mt.chay(f"E1 {ma}s: code đã sửa sau {d['loai_loi']}")
        ghi_lan(ma + "s", kq2, do_lan_chay(mt, kq2), "code_da_sua")
        run_sua = kq2["run_id"]
        trang_thai = {v["id"]: v["status"] for v in get_violations(run_id=kq["run_id"]) if v["id"] in ma_vp}
    nen["sach"] = True                                          # đã chạy code đúng trên raw gốc, hoặc bị chặn nên đầu ra không đổi
    # Bỏ qua chạy sửa: chưa kiểm ở đơn vị này (kiểm cho cả loại ở đơn vị cuối). Lọt mà không có vi phạm: không có gì để đóng.
    da_resolved = (all(s == "RESOLVED" for s in trang_thai.values()) if trang_thai else "") if run_sua else ""
    bang_ai = sorted({b for v in vp for b in v["affected_ai_table"].split(",") if b})
    dong = {"lan_chay": ma, "run_id": kq["run_id"], **{k: d[k] for k in ("loai_loi", "nhom_loi", "cuong_do", "seed", "vien",
                                                                        "nhom_vien")},
            "bang_bi_tiem": bang_sai, "lo": "", "so_dong_lo": _so_dong_enc(khung), "so_o_sua": "", "ket_qua": ket_qua,
            "cong_bat": cong, "cac_cong": cac_cong, "error_type": error_type,
            "dung_lo": any(v["affected_table"] == bang_sai for v in vp), "bang_ai_bi_anh_huong": "|".join(bang_ai),
            "anh_huong_dung": "ai_ready_encounters" in bang_ai, "so_dong_lot_ai": so_lot, "da_resolved": da_resolved,
            "thoi_gian_chay_s": round(kq["giay"], 1), "mo_ta": inject_errors.LOI_PIPELINE[d["loai_loi"]][1],
            "chi_tiet_vi_pham": _cat(" || ".join(v["details"] for v in vp))}
    loai_vp = _vong_doi_loai(khung, d["loai_loi"], kq["run_id"], ma_vp) if cuoi_loai and run_sua else {}
    sua = {"lan_chay": ma, "loai_loi": d["loai_loi"], "cuong_do": d["cuong_do"], "vien": d["vien"], "bang_sai": bang_sai,
           "run_id_loi": kq["run_id"], "ket_qua": ket_qua, "so_vi_pham": len(vp), "bang_sai_duoc_ghi": bang_sai_ghi > 0,
           "so_dong_bang_sai_ghi": bang_sai_ghi, "khoi_phuc_vien": d["vien"] if co_du_lieu else "",
           "chay_code_da_sua": bool(run_sua), "ly_do": "; ".join(ly_do) or "bị chặn (bảng sai không được ghi), không phải đơn vị "
           "cuối, không có viện gửi lại: trạng thái vẫn sạch", "run_id_sua": run_sua, "cuoi_loai": cuoi_loai,
           "trang_thai_vi_pham_don_vi": json_gon(_dem(trang_thai.values())) if run_sua else "",
           "so_vi_pham_loai": loai_vp.get("so", ""), "trang_thai_vi_pham_loai": json_gon(loai_vp["dem"]) if loai_vp else "",
           "con_open_loai": loai_vp.get("con_open", ""), "da_resolved_loai": loai_vp.get("da_resolved", "")}
    return {"E1_luot_thu.csv": [dong], "E1_lan_chay.csv": lan, "E1_lo_sach_bi_bao.csv": oan, "E1_loi_code.csv": [sua],
            "E1_vi_pham.csv": [{"lan_chay": ma, "run_id": kq["run_id"], "id": v["id"], "error_type": v["error_type"],
                                "severity": v["severity"], "bang": v["affected_table"], "lo": v["batch"],
                                "bang_ai": v["affected_ai_table"], "action": v["action"],
                                "details": _cat(v["details"]) + (f" [sau khi sửa code: {trang_thai.get(v['id'])}]" if run_sua
                                                                 else " [chưa chạy code đã sửa ở đơn vị này]")} for v in vp]}


def _dem(cac: object) -> dict:
    kq: dict = {}
    for x in cac:
        kq[x] = kq.get(x, 0) + 1
    return kq


def _vong_doi_loai(khung, loai_loi: str, run_id_nay: str, ma_vp_nay: set) -> dict:
    """
    Sau lần chạy code đã sửa ở đơn vị cuối của một loại lỗi: trạng thái MỌI vi phạm do lỗi đó gây ra ở mọi đơn vị C của loại.
    Vi phạm của đơn vị trước có thể SUPERSEDED (lần lỗi sau ghi lại đúng lỗi đó) - vẫn là đã đóng. da_resolved_loai: các vi phạm của
    lần lỗi cuối đều RESOLVED và không còn vi phạm nào OPEN. Không có vi phạm nào (lọt hết): "".
    """
    from governance_client.vi_pham import get_violations

    truoc = [x for x in doc_csv(khung.duong("E1_luot_thu.csv")) if x["loai_loi"] == loai_loi and x["nhom_loi"] == "code"]
    ma_truoc = {x["lan_chay"] for x in truoc}
    can = {run_id_nay: set(ma_vp_nay)}
    for x in doc_csv(khung.duong("E1_vi_pham.csv")):
        if x["lan_chay"] in ma_truoc:
            can.setdefault(x["run_id"], set()).add(int(x["id"]))
    trang_thai = {v["id"]: v["status"] for r, ids in can.items() for v in get_violations(run_id=r) if v["id"] in ids}
    if not trang_thai:
        return {"so": 0, "dem": {}, "con_open": 0, "da_resolved": ""}
    con_open = sum(s == "OPEN" for s in trang_thai.values())
    nay = [trang_thai.get(i) for i in ma_vp_nay]
    return {"so": len(trang_thai), "dem": _dem(trang_thai.values()), "con_open": con_open,
            "da_resolved": con_open == 0 and all(s == "RESOLVED" for s in nay)}


def _vi_pham_tham_chieu(khung) -> list[dict]:
    return [{"error_type": d["error_type"], "severity": d["severity"], "affected_table": d["bang"], "batch": d["lo"],
             "details": d["details"]} for d in doc_csv(khung.duong("vi_pham_tham_chieu.csv"))]


def _so_dong_enc(khung) -> int:
    import json

    d = [x for x in doc_csv(khung.duong("E1_hieu_chinh.csv")) if x["loai"] == "tham_chieu"]
    return json.loads(d[0]["ai_ready"])["encounters"]


# ---------------------------------------------------------------------------

def chay(khung, thu_nhanh: bool, so_vien=None, seeds=None, **_) -> None:
    ten = "nhanh_e1" if thu_nhanh else "e1"
    mt = MoiTruong(ten, "sqlite", tep_log=khung.duong("chay.log"))
    khung.khoi_phuc = lambda: mt.khoi_phuc(tat_ca=True)
    khung.dat_ke_hoach(["HC_day_du"] + [f"HC_tang_dan_{i}" for i in range(1, 2 if thu_nhanh else 4)])
    try:
        moi = mt.chuan_bi(mt.vien_thu_nhanh() if thu_nhanh else None)
        khung.nhat_ky("Dựng môi trường mới (raw + metadata DB sạch)" if moi else "Dùng tiếp môi trường của lần trước")
        khung.nhat_ky(f"Khởi động: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}; tắt lỗi code giả lập")
        if moi and khung.da_xong("HC_day_du"):
            # Kho bị xóa giữa chừng nhưng CSV còn: cần một lần chạy sạch làm nền, không làm lại hiệu chỉnh
            khung.nhat_ky("Kho / DB của lần trước không còn: chạy một lần sạch làm nền, giữ nguyên hiệu chỉnh cũ")
            mt.chay("E1: chạy sạch dựng lại nền")
        hieu_chinh(mt, khung, thu_nhanh)
        tk = thiet_ke.theo_lan_chay(lap_thiet_ke(khung, thu_nhanh, so_vien, seeds))
        khung.dat_ke_hoach([*tk, "PHAN_BO_DOT3"])
        nen = {"sach": False}
        cuoi = {luot[0]["loai_loi"]: ma for ma, luot in tk.items() if ma.startswith("C")}     # đơn vị C cuối của mỗi loại
        for ma, luot in tk.items():
            if ma.startswith("C"):
                khung.chay_don_vi(ma, lambda ma=ma, luot=luot: chay_loi_code(mt, khung, ma, luot[0], nen,
                                                                           cuoi[luot[0]["loai_loi"]] == ma))
            else:
                nen["sach"] = nen["sach"] and khung.da_xong(ma)
                khung.chay_don_vi(ma, lambda ma=ma, luot=luot: chay_tiem(mt, khung, ma, luot))
        e1b.chay(mt, khung, chay_tiem)
        khung.nhat_ky(f"Kết thúc: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}")
    finally:
        mt.ket_thuc()

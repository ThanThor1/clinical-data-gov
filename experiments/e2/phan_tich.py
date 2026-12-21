"""
E2 - bảng so sánh B0 | GX | bỏ gate3 | bỏ bộ so lệch | đầy đủ. Chỉ đọc CSV của E1 và E2.

"Bỏ gate3" / "bỏ bộ so lệch" SUY TỪ LOG E1: bỏ các vi phạm của cổng đó rồi phân loại lại; lượt có cổng khác cũng bắt vẫn là bắt. Suy từ
log là CẬN DƯỚI của khả năng còn lại: cổng đứng sau có thể đã bắt được nhưng chưa có dịp chạy vì cổng bị bỏ đã chặn trước. Riêng lỗi code khi
tắt bộ so lệch được đo thật (E2_loi_code.csv).
"""

import os

import pandas as pd

from experiments.chung import danh_gia as dg
from experiments.chung.bao_cao import bang_md, ghi_bao_cao
from experiments.chung.thong_ke import phan_vi, wilson, wilson_chu
from experiments.e1.loi import LOI_CODE, LOI_DON_VI
from experiments.e1.phan_tich import TEN_NHOM, _so, doc_xong, tong_hop

DAY_DU, BO_G3, BO_SL = "Đầy đủ", "Bỏ gate3", "Bỏ bộ so lệch"
B0, GX_HD, GX_PP = "B0 không quản trị", "GX (chỉ hợp đồng)", "GX (hợp đồng + phân phối)"


def ket_qua_bo_cong(luot: dict, vi_pham: list[dict], bo: str) -> str:
    """
    Kết quả của một lượt E1 khi không có cổng `bo` (gate3 | drift). vi_pham: các dòng E1_vi_pham.csv của đúng lượt đó; không có dòng nào mà
    lượt vẫn được bắt (CSV thiếu) thì dùng cột cac_cong.
    """
    if not bo or luot["ket_qua"] == "LOT":
        return luot["ket_qua"]
    if not vi_pham:
        return luot["ket_qua"] if set(luot["cac_cong"].split("|")) - {bo, ""} else "LOT"
    con = [v for v in vi_pham if dg.cong_cua(v["error_type"]) != bo]
    return "CHAN" if any(v["severity"] in dg.NANG for v in con) else "CANH_BAO" if con else "LOT"


def vi_pham_theo_luot(vi_pham: pd.DataFrame) -> dict[tuple[str, str], list[dict]]:
    """{(lần chạy, lô)}: mỗi lần chạy tiêm một viện nhiều nhất một lượt; lỗi code có lô rỗng."""
    kq: dict = {}
    for v in vi_pham.to_dict("records"):
        kq.setdefault((v["lan_chay"], v["lo"]), []).append(v)
    return kq


def ablation(luot: list[dict], vi_pham: pd.DataFrame, bo: str) -> list[dict]:
    theo = vi_pham_theo_luot(vi_pham)
    return [{**d, "ket_qua": ket_qua_bo_cong(d, theo.get((d["lan_chay"], d["lo"]), []), bo)} for d in luot]


def ket_qua_gx(luot: list[dict], gx_luot: pd.DataFrame, gx_bang: pd.DataFrame, cot: str) -> list[dict]:
    """
    Kết quả GX của các lượt E1 đã được kiểm (cot: ket_qua | ket_qua_hop_dong). Lỗi code: mọi lượt cùng loại dùng một phép đo; suite chỉ được
    tính là phát hiện khi có kỳ vọng trượt mà bảng SẠCH không trượt.
    """
    cua_lo = {(d["lan_chay"], d["lo"]): d[cot] for d in gx_luot.to_dict("records")}
    code = gx_code(gx_bang)
    kq = []
    for d in luot:
        k = code.get(d["loai_loi"], {}).get(cot) if d["nhom_loi"] == "code" else cua_lo.get((d["lan_chay"], d["lo"]))
        if k is not None:
            kq.append({**d, "ket_qua": "LOT" if k == "DAT" else k})
    return kq


def _tap_truot(chu: str, ke_phan_phoi: bool) -> set:
    from experiments.e2.gx_suite import PHAN_PHOI

    return {x for x in chu.split("|") if x and (ke_phan_phoi or not x.startswith(PHAN_PHOI))}


def gx_code(gx_bang: pd.DataFrame) -> dict[str, dict]:
    """{loại lỗi code: {ket_qua, ket_qua_hop_dong, truot_moi}} so với kiểm định bảng sạch."""
    if gx_bang.empty:
        return {}
    sach = {d["bang"]: d for d in gx_bang.to_dict("records") if not d["loai_loi"]}
    kq: dict = {}
    for d in gx_bang.to_dict("records"):
        if not d["loai_loi"]:
            continue
        o = kq.setdefault(d["loai_loi"], {"ket_qua": "DAT", "ket_qua_hop_dong": "DAT", "truot_moi": []})
        goc = sach.get(d["bang"], {}).get("truot", "")
        for cot, pp in (("ket_qua", True), ("ket_qua_hop_dong", False)):
            moi = _tap_truot(d["truot"], pp) - _tap_truot(goc, pp)
            if moi:
                o[cot] = "CHAN"
                if pp:
                    o["truot_moi"] += [f"{d['bang']}: {x}" for x in sorted(moi)]
    return kq


def _fpr(k: int, n: int) -> dict:
    p, a, b = wilson(k, n)
    return {"so": k, "tren": n, "fpr": p, "ktc_duoi": a, "ktc_tren": b}


def lo_sach_bi_chan(bao_oan: pd.DataFrame, bo: str = "") -> set:
    """Lô sạch bị báo mức nặng ở ít nhất một lần chạy E1, bỏ vi phạm của cổng `bo`."""
    return {(d["loai_bang"], d["lo"]) for d in bao_oan.to_dict("records")
            if d["severity"] in dg.NANG and dg.cong_cua(d["error_type"]) != bo}


def dong_he_thong(ten: str, luot: list[dict], fpr: dict | None, contam_do_that: int | None, chi_lo: str) -> dict:
    """Một dòng của bảng so sánh, từ các lượt đã phân loại. Contam quy theo lượt = tổng số dòng của mọi lượt không bị chặn."""
    nhom = {}
    for g in TEN_NHOM:
        ds = [d for d in luot if d["nhom_loi"] == g]
        nhom[g] = {"n": len(ds), "chan": sum(d["ket_qua"] == "CHAN" for d in ds),
                   "canh_bao": sum(d["ket_qua"] == "CANH_BAO" for d in ds)}
    return {"he_thong": ten, "n": len(luot), "nhom": nhom, "chan": sum(d["ket_qua"] == "CHAN" for d in luot),
            "canh_bao": sum(d["ket_qua"] == "CANH_BAO" for d in luot), "fpr": fpr, "contam_do_that": contam_do_that,
            "contam_theo_luot": sum(_so(d["so_dong_lo"]) for d in luot if d["ket_qua"] != "CHAN"), "chi_ra_lo": chi_lo,
            "loi_code": f"{nhom['code']['chan'] + nhom['code']['canh_bao']}/{nhom['code']['n']}"}


def _chi_lo(luot: list[dict]) -> str:
    bat = [d for d in luot if d["nhom_loi"] != "code" and d["ket_qua"] != "LOT"]
    return f"có, {sum(d['dung_lo'] == 'True' for d in bat)}/{len(bat)} lượt dữ liệu bắt được" if bat else "không có lượt nào bắt được"


def _o_nhom(d: dict) -> str:
    return "-" if not d["n"] else wilson_chu(d["chan"], d["n"]) + (f" (+{d['canh_bao']} cảnh báo)" if d["canh_bao"] else "")


def so_sanh_e1b(thu_muc: str, thu_muc_e1: str, cac_fpr: dict) -> tuple[list[str], list[dict] | None]:
    """Hệ thống so với GX trên nhóm E1b, tách khỏi bảng chính. FPR là số đo của từng hệ trên các lô sạch (không phụ thuộc nhóm lượt)."""
    luot = doc_xong(thu_muc_e1, "E1b_luot_thu.csv").to_dict("records")
    if not luot:
        return [], None
    vp, gx = doc_xong(thu_muc_e1, "E1b_vi_pham.csv"), doc_xong(thu_muc, "E2_gx_luot_e1b.csv")
    rong = pd.DataFrame()
    he = [(B0, [{**d, "ket_qua": "LOT"} for d in luot]), (GX_HD, ket_qua_gx(luot, gx, rong, "ket_qua_hop_dong")),
          (GX_PP, ket_qua_gx(luot, gx, rong, "ket_qua")), (BO_G3, ablation(luot, vp, "gate3")), (DAY_DU, luot)]
    kq = []
    for ten, ds in he:
        o = {"he_thong": ten, "fpr": cac_fpr.get(ten), "contam_theo_luot": sum(_so(d["so_dong_lo"]) for d in ds if d["ket_qua"] != "CHAN")}
        for loai in LOI_DON_VI:
            c = [d for d in ds if d["loai_loi"] == loai]
            o[loai] = {"n": len(c), "chan": sum(d["ket_qua"] == "CHAN" for d in c), "canh_bao": sum(d["ket_qua"] == "CANH_BAO" for d in c)}
        kq.append(o)
    n = {loai: sum(d["loai_loi"] == loai for d in luot) for loai in LOI_DON_VI}
    return (["## E1b: chỉ các lô đủ điều kiện gate3 (tách riêng)\n\n" + bang_md(pd.DataFrame([{
        "hệ thống": o["he_thong"], **{f"recall {loai}": _o_nhom(o[loai]) for loai in LOI_DON_VI},
        "FPR (theo lô, mức chặn)": "-" if not o["fpr"] else wilson_chu(o["fpr"]["so"], o["fpr"]["tren"]),
        "Contam quy theo lượt": o["contam_theo_luot"]} for o in kq]))
        + f"\n\nn = {', '.join(f'{k}: {v}' for k, v in n.items())} (mọi viện đủ điều kiện, nhiều nhất 10 mỗi lỗi). Không gộp vào bảng trên. FPR là "
          "cùng số đo như bảng trên, đặt cạnh để thấy cái giá của mỗi cách phát hiện."], kq)


def phan_tich(thu_muc: str, thu_nhanh: bool) -> dict:
    thu_muc_e1 = os.path.join(os.path.dirname(os.path.normpath(thu_muc)), "E1")
    t = tong_hop(thu_muc_e1)
    if not len(t["luot"]):
        raise SystemExit(f"Không có lượt E1 nào XONG trong {thu_muc_e1}")
    luot, vp = t["luot"].to_dict("records"), doc_xong(thu_muc_e1, "E1_vi_pham.csv")
    gx_luot, gx_sach = doc_xong(thu_muc, "E2_gx_luot.csv"), doc_xong(thu_muc, "E2_gx_lo_sach.csv")
    gx_bang, code = doc_xong(thu_muc, "E2_gx_bang.csv"), doc_xong(thu_muc, "E2_loi_code.csv")
    doi_chieu = doc_xong(thu_muc, "E2_doi_chieu_lo.csv")
    n_lo = t["fpr"]["theo_lo_chan"]["tren"]
    he = [dong_he_thong(B0, [{**d, "ket_qua": "LOT"} for d in luot], _fpr(0, n_lo), None, "không")]
    for ten, cot in ((GX_HD, "ket_qua_hop_dong"), (GX_PP, "ket_qua")):
        f = _fpr(int((gx_sach[cot] == "CHAN").sum()), len(gx_sach)) if len(gx_sach) else None
        he.append(dong_he_thong(ten, ket_qua_gx(luot, gx_luot, gx_bang, cot) if len(gx_luot) or len(gx_bang) else [], f, None,
                                "có (mỗi lô kiểm riêng); lỗi code thì chỉ ra bảng và cột"))
    for ten, bo in ((BO_G3, "gate3"), (BO_SL, "drift")):
        ds = ablation(luot, vp, bo)
        he.append(dong_he_thong(ten, ds, _fpr(len(lo_sach_bi_chan(t["bao_oan"], bo)) if len(t["bao_oan"]) else 0, n_lo), None, _chi_lo(ds)))
    he.append(dong_he_thong(DAY_DU, luot, _fpr(t["fpr"]["theo_lo_chan"]["so"], n_lo), t["contam"]["tong"], _chi_lo(luot)))

    doan = []
    if thu_nhanh:
        doan.append("**Kết quả THỬ NHANH**: chỉ để kiểm tra harness, không dùng làm số liệu.")
    if len(doi_chieu):
        d = doi_chieu.iloc[0]
        doan.append(f"Đối chiếu lô với E1: {d['so_khop']}/{d['so_lo']} lô trùng tên và checksum"
                    + ("." if d["so_khop"] == d["so_lo"] else f"; **{d['so_thieu']} thiếu, {d['so_lech']} lệch** ({d['vi_du']}), kết quả GX "
                                                              "không so trực tiếp được với E1."))
    khong_khop = int((gx_luot["khop_e1"] != "True").sum()) if len(gx_luot) else 0
    so_du_lieu = sum(d["nhom_loi"] != "code" for d in luot)
    doan.append(f"GX đã kiểm {len(gx_luot)}/{so_du_lieu} lượt dữ liệu của E1 (tiêm lại trên bộ nhớ, {khong_khop} lượt có số dòng / số ô sửa khác E1) và "
                f"{len(gx_sach)}/{n_lo} lô sạch.")
    doan.append("## So sánh\n\n" + bang_md(pd.DataFrame([{
        "hệ thống": h["he_thong"], "lượt đã đo": f"{h['n']}/{len(luot)}", **{f"recall {TEN_NHOM[g]}": _o_nhom(h["nhom"][g]) for g in TEN_NHOM},
        "FPR (theo lô, mức chặn)": "-" if h["fpr"] is None else wilson_chu(h["fpr"]["so"], h["fpr"]["tren"]),
        "Contam đo thật": h["contam_do_that"], "Contam quy theo lượt": h["contam_theo_luot"] if h["n"] else None,
        "chỉ ra lô gây lỗi": h["chi_ra_lo"], "phát hiện lỗi code": h["loi_code"] if h["nhom"]["code"]["n"] else "chưa đo"} for h in he]))
        + "\n\nrecall = tỷ lệ lượt bị CHẶN [KTC 95% Wilson]; số lượt chỉ cảnh báo ghi trong ngoặc. Lượt kiểm tra là tất định nên các lần lặp "
          "không độc lập (xem E1)."
        "\n\n- **B0** không đo: suy ra theo định nghĩa. Không có cổng nào thì mọi dòng của mọi lô bị tiêm và mọi dòng bảng AI-ready bị lỗi code "
        "đều lên AI-ready, và không lô sạch nào bị chặn."
        "\n- **Contam quy theo lượt** = tổng số dòng các lượt không bị chặn, cùng cách tính cho mọi hệ. **Contam đo thật** (chỉ có ở E1) có thể nhỏ "
        "hơn vì gate3 chặn cả bảng khi một lượt khác cùng lần chạy sai."
        "\n- **GX**: kỳ vọng mức warning trượt tính là cảnh báo, còn lại là chặn. Khoảng phân phối lấy từ [p1, p99] của chính các lô sạch đợt 1-2, nên "
        "theo cách dựng đã có khoảng 2% lô nằm ngoài ở mỗi cột."
        "\n- **Bỏ gate3 / bỏ bộ so lệch** suy từ log E1, là cận dưới (cổng đứng sau có thể bắt được nhưng chưa có dịp chạy).")

    chinh = {"so_sanh": he, "so_luot_khong_khop_e1": khong_khop}
    doan_e1b, chinh["so_sanh_e1b"] = so_sanh_e1b(thu_muc, thu_muc_e1, {h["he_thong"]: h["fpr"] for h in he})
    doan += doan_e1b
    if len(gx_sach):
        dot3 = gx_sach["lo"].str.endswith("20-00-00")
        hang = []
        for ten, ds in (("đợt 1-2 (dùng để lấy khoảng phân phối)", gx_sach[~dot3]), ("đợt 3 (chưa thấy)", gx_sach[dot3])):
            hang.append({"lô sạch": ten, **{k: wilson_chu(int((ds[c] == "CHAN").sum()), len(ds))
                                           for k, c in ((GX_HD, "ket_qua_hop_dong"), (GX_PP, "ket_qua"))}})
        doan.append("## GX trên lô sạch\n\n" + bang_md(pd.DataFrame(hang)))
        tn = doc_xong(thu_muc, "E2_gx_lo_tu_nhien.csv")
        if len(tn):
            tn_bang = [{"mức của hệ thống ở lần tham chiếu": m, "số lô": len(ds), **{ten: int((ds[c] == "CHAN").sum()) for ten, c in (
                (f"{GX_HD} chặn", "ket_qua_hop_dong"), (f"{GX_PP} chặn", "ket_qua"))}} for m, ds in tn.groupby("muc_e1")]
            chinh["gx_lo_tu_nhien"] = tn_bang
            doan.append("**Lưu ý khi đọc FPR của GX.** Lô bất thường tự nhiên bị loại khỏi mẫu âm theo kết luận của CHÍNH hệ thống đang so, nên suite "
                        "sinh từ cùng hợp đồng gần như không thể báo oan trên phần còn lại. Trên các lô bị loại, GX có thể chặn cả lô mà hệ thống chỉ "
                        "cảnh báo (GX không có luật ít nhất 5 dòng lỗi):\n\n" + bang_md(pd.DataFrame(tn_bang)))
        o = gx_sach.assign(truot=gx_sach["truot"].str.split("|")).explode("truot")
        o = o[o["truot"] != ""]
        if len(o):
            doan.append("Kỳ vọng làm trượt lô sạch:\n\n" + bang_md(o.groupby(["loai_bang", "truot"]).size().reset_index(name="số lô")
                                                                  .sort_values("số lô", ascending=False).rename(columns={"loai_bang": "bảng", "truot": "kỳ vọng"})))
        giay = {b: ds["giay"].astype(float).tolist() for b, ds in gx_sach.groupby("loai_bang")}
        chinh["gx_giay_moi_lo"] = {b: {"trung_vi": phan_vi(g, 0.5), "p95": phan_vi(g, 0.95), "tong": sum(g)} for b, g in giay.items()}
        doan.append("Thời gian GX mỗi lô (giây, chỉ phần kiểm định, không tính đọc tệp):\n\n" + bang_md(pd.DataFrame(
            [{"bảng": b, "số lô": len(giay[b]), "trung vị": g["trung_vi"], "p95": g["p95"], "tổng": g["tong"]}
             for b, g in chinh["gx_giay_moi_lo"].items()])))
    if len(code):
        gx = gx_code(gx_bang)
        log = {d["loai_loi"]: d["ket_qua"] for d in ablation(luot, vp, "drift") if d["nhom_loi"] == "code"}
        that = {d["loai_loi"]: d["ket_qua"] for d in luot if d["nhom_loi"] == "code"}
        bang = [{"lỗi code": d["loai_loi"], "đầy đủ (E1)": that.get(d["loai_loi"]), "bỏ so lệch, suy từ log": log.get(d["loai_loi"]),
                 "bỏ so lệch, ĐO THẬT": f"{d['ket_qua']} ({d['cong_bat']})", "AI-ready bị ghi": d["ai_duoc_ghi"] == "True",
                 "dòng AI-ready sai": f"{d['so_dong_ai_sai']}/{d['so_dong_ai_sach']}",
                 "GX kỳ vọng trượt mới": "; ".join(gx.get(d["loai_loi"], {}).get("truot_moi", [])) or "không có",
                 "sửa code thì sạch lại": d["khoi_phuc_dung"] == "True"} for d in code.to_dict("records")]
        chinh["loi_code_tat_so_lech"] = bang
        khac = [b["lỗi code"] for b in bang if b["bỏ so lệch, suy từ log"] not in (None, b["bỏ so lệch, ĐO THẬT"].split(" ")[0])]
        doan.append("## Lỗi code khi tắt bộ so lệch (đo thật)\n\n" + bang_md(pd.DataFrame(bang)) + "\n\nCột \"suy từ log\" là cận dưới. "
                    + (f"Số đo thật KHÁC số suy từ log ở: {', '.join(khac)}." if khac else "Ở đây số đo thật trùng với số suy từ log."
                       if any(b["bỏ so lệch, suy từ log"] for b in bang) else "E1 chưa có lượt lỗi code nào XONG để so."))
        khong_ghi = [d["loai_loi"] for d in code.to_dict("records") if d["ai_duoc_ghi"] != "True"]
        if khong_ghi:
            doan.append(f"Với {', '.join(khong_ghi)}, tắt bộ so lệch rồi gate3 VẪN chặn nên bảng AI-ready sai không được ghi; GX kiểm bảng sai "
                        "dựng trong bộ nhớ bằng đúng hàm build_encounters.")
        thieu = [x for x in LOI_CODE if x not in set(code["loai_loi"])]
        if thieu:
            doan.append(f"Chưa đo: {', '.join(thieu)}.")
    if len(gx_bang):
        s = gx_bang[gx_bang["loai_loi"] == ""]
        if (s["ket_qua"] != "DAT").any():
            doan.append("Suite GX trượt sẵn trên bảng SẠCH (không tính là phát hiện lỗi code): " + "; ".join(
                f"{d['bang']}: {d['truot']}" for d in s.to_dict("records") if d["truot"]) + ".")
    ghi_bao_cao(thu_muc, "E2", doan)
    return chinh

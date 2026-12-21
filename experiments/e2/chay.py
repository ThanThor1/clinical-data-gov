"""
E2 - So với các cách khác, trên ĐÚNG các lượt của E1:
    B0 không quản trị, B1 Great Expectations, bỏ gate3, bỏ bộ so lệch, đầy đủ (E1).
"Bỏ gate3" / "bỏ bộ so lệch" suy từ log E1 (phan_tich.py). Ở đây chạy phần phải đo: GX trên từng lô (pandas, không chạy pipeline) và
lỗi code khi TẮT bộ so lệch (pipeline thật). Chạy SAU E1; chạy lại sau khi E1 mở rộng thì chỉ làm phần mới.
"""

from experiments.chung import duong_dan as dd
from experiments.chung.khung import doc_csv, doc_json
from experiments.chung.moi_truong import DOT_3, MoiTruong
from experiments.e1 import chay as e1
from experiments.e1 import loi

TEP_E1 = ("thiet_ke.csv", "tham_so_thiet_ke.json", "E1_luot_thu.csv", "E1_lan_chay.csv", "lo_tham_chieu.csv",
          "lo_loi_tu_nhien.csv")
VIEN_MOI_KHOI = 10
ENC, STD_BN = "ai_ready_encounters", "standardized_patients"
COT_SAI = {"can_nang_pound": "weight_kg", "dao_nhan_ra_vien": "hospitaldischargestatus"}


def doc_e1(thu_muc: str) -> dict:
    """Kết quả E1 cần cho E2; thiếu -> SystemExit nói rõ thiếu gì và lệnh phải chạy."""
    import os

    # lo_loi_tu_nhien.csv không tồn tại khi dữ liệu không có lô bất thường nào: chấp nhận được
    thieu = [t for t in TEP_E1 if t != "lo_loi_tu_nhien.csv" and not os.path.exists(os.path.join(thu_muc, t))]
    nhanh = " --thu-nhanh" if "_thu_nhanh" in thu_muc else ""
    if thieu:
        raise SystemExit(f"E2 dùng lại các lượt của E1 nhưng {thu_muc} thiếu {', '.join(thieu)}. "
                         f"Chạy trước: python -m experiments.chay --tn E1{nhanh}")
    xong = {k for k, v in (doc_json(os.path.join(thu_muc, "tien_do.json")) or {}).get("don_vi", {}).items()
            if v["trang_thai"] == "XONG"}
    luot = [d for d in doc_csv(os.path.join(thu_muc, "E1_luot_thu.csv")) if d["don_vi"] in xong]
    tu_nhien = {(d["loai_bang"], d["lo"]): d["muc"] for d in doc_csv(os.path.join(thu_muc, "lo_loi_tu_nhien.csv"))}
    if not luot:
        raise SystemExit(f"E1 ({thu_muc}) chưa có lượt nào XONG: chạy python -m experiments.chay --tn E1{nhanh}")
    # E1b (đủ điều kiện gate3) đi riêng từ đầu tới cuối
    luot_e1b = [d for d in doc_csv(os.path.join(thu_muc, "E1b_luot_thu.csv")) if d["don_vi"] in xong]
    tk_e1b = {d["lan_chay"] for d in doc_csv(os.path.join(thu_muc, "thiet_ke_e1b.csv"))}
    return {"luot": luot, "luot_e1b": luot_e1b, "lo": doc_csv(os.path.join(thu_muc, "lo_tham_chieu.csv")),
            "tu_nhien": tu_nhien,                                       # {(loại, lô): mức ở lần tham chiếu của E1}
            "nguong": doc_json(os.path.join(thu_muc, "tham_so_thiet_ke.json"))["nguong"],
            "con_thieu": sorted(({d["lan_chay"] for d in doc_csv(os.path.join(thu_muc, "thiet_ke.csv"))} | tk_e1b) - xong)}


def _duong_lo(mt, loai: str, lo: str) -> str:
    import lake
    from pipeline.ingest_raw import FILE_THEO_LOAI

    return lake.join(mt.raw, lo, FILE_THEO_LOAI[loai])


def _doc_lo(mt, loai: str, lo: str):
    from pipeline.inject_errors import doc_csv as doc

    return doc(_duong_lo(mt, loai, lo))


def doi_chieu_lo(mt, cac_lo: list[dict]) -> dict:
    """Lô của E2 có trùng tên và checksum với lo_tham_chieu.csv của E1 không."""
    import lake
    from governance_client.provenance import file_checksum

    thieu, lech = [], []
    for d in cac_lo:
        duong_dan = _duong_lo(mt, d["loai_bang"], d["lo"])
        if not lake.exists(duong_dan):
            thieu.append(f"{d['loai_bang']}@{d['lo']}")
        elif file_checksum(duong_dan) != d["checksum"]:
            lech.append(f"{d['loai_bang']}@{d['lo']}")
    return {"so_lo": len(cac_lo), "so_khop": len(cac_lo) - len(thieu) - len(lech), "so_thieu": len(thieu), "so_lech": len(lech),
            "vi_du": " | ".join((thieu + lech)[:10])}


def lo_sach_theo_khoi(e1_kq: dict, moi_khoi: int = VIEN_MOI_KHOI) -> dict[str, list[tuple[str, str]]]:
    """{mã đơn vị: [(loại, lô)]}: mọi lô không bất thường tự nhiên, chia khối theo viện (thứ tự cố định)."""
    vien = lambda lo: lo.split("/")[0]                                                          # noqa: E731
    cac_vien = sorted({vien(d["lo"]) for d in e1_kq["lo"]})
    khoi = {v: f"GX_sach_{i // moi_khoi + 1:02d}" for i, v in enumerate(cac_vien)}
    kq: dict = {}
    for d in e1_kq["lo"]:
        khoa = (d["loai_bang"], d["lo"])
        if khoa not in e1_kq["tu_nhien"]:
            kq.setdefault(khoi[vien(d["lo"])], []).append(khoa)
    return dict(sorted(kq.items()))


def _hop_dong(loai_hoac_bang: str) -> dict:
    from governance_client.hop_dong import find_contract

    return find_contract(loai_hoac_bang if loai_hoac_bang in (STD_BN, ENC) else f"raw_{loai_hoac_bang}_hospital_x")


# ---------------------------------------------------------------------------
# Các đơn vị chạy
# ---------------------------------------------------------------------------

def nen_sach(mt, khung, e1_kq: dict) -> dict:
    dc = doi_chieu_lo(mt, e1_kq["lo"])
    if dc["so_khop"] != dc["so_lo"]:
        khung.nhat_ky(f"CẢNH BÁO: {dc['so_lo'] - dc['so_khop']}/{dc['so_lo']} lô của E2 KHÁC lô của E1 ({dc['vi_du']}): "
                      "kết quả GX không so trực tiếp được với E1")
    kq = mt.chay("E2 NEN: chạy sạch, đầy đủ")
    return {"E2_doi_chieu_lo.csv": [dc], "E2_lan_chay.csv": [_dong_chay(mt, "NEN", kq, "nen_sach")]}


def _dong_chay(mt, ma: str, kq: dict, loai: str) -> dict:
    return {"lan_chay": ma, "run_id": kq["run_id"], "loai": loai, "thoi_gian_s": round(kq["giay"], 1),
            "trang_thai_run": mt.trang_thai_run(kq["run_id"]), "ai_ready": e1._gold(kq)}


def _doc_delta(mt, bang: str):
    import lake

    return lake.delta_table(lake.join(mt.ai if bang == ENC else mt.std, bang)).to_pandas()


def khoang_nen(mt, gx, e1_kq: dict) -> dict:
    """
    Khoảng [p1, p99] của trung bình các lô sạch đợt 1-2: từng loại bảng raw, và bảng standardized_patients / ai_ready_encounters
    (tính trên standardized_patients vì bảng AI-ready không giữ mã lô; cột bmi chỉ có ở AI-ready nên không có khoảng). Kèm kiểm
    định hai bảng sạch, để biết suite có trượt sẵn trên dữ liệu đúng không.
    """
    from experiments.e2 import gx_suite

    tb: dict = {}
    for loai, lo in ((d["loai_bang"], d["lo"]) for d in e1_kq["lo"]):
        if (loai, lo) not in e1_kq["tu_nhien"] and not lo.endswith(DOT_3):
            tb.setdefault(loai, []).append(gx_suite.trung_binh_cot(_doc_lo(mt, loai, lo),
                                                                   gx_suite.cot_so_can_so(_hop_dong(loai))))
    bn = _doc_delta(mt, STD_BN)
    ban = {lo for loai, lo in e1_kq["tu_nhien"] if loai == "patient"}
    for bang in (STD_BN, ENC):
        cot = gx_suite.cot_so_can_so(_hop_dong(bang))
        tb[bang] = [gx_suite.trung_binh_cot(g, cot) for lo, g in bn.groupby("source_batch")
                    if lo not in ban and not str(lo).endswith(DOT_3)]
    dong = [{"bang": bang, "cot": c, "p1": a, "p99": b, "so_lo": n}
            for bang, ds in tb.items() for c, (a, b, n) in gx_suite.khoang_phan_phoi(ds).items()]
    khoang = _khoang(dong)
    kiem = [{"loai_loi": "", "bang": bang, "nguon": "bảng sạch", "so_dong": len(df),
             **gx.kiem(bang, _hop_dong(bang), df, khoang.get(bang))} for bang, df in ((STD_BN, bn), (ENC, _doc_delta(mt, ENC)))]
    return {"khoang_phan_phoi.csv": dong, "E2_gx_bang.csv": kiem}


def _khoang(dong: list[dict]) -> dict:
    kq: dict = {}
    for d in dong:
        kq.setdefault(d["bang"], {})[d["cot"]] = (float(d["p1"]), float(d["p99"]))
    return kq


def gx_lo_sach(mt, gx, khoang: dict, cac_lo: list[tuple[str, str]]) -> dict:
    dong = []
    for loai, lo in cac_lo:
        df = _doc_lo(mt, loai, lo)
        dong.append({"loai_bang": loai, "lo": lo, "so_dong": len(df), **gx.kiem(loai, _hop_dong(loai), df, khoang.get(loai))})
    return {"E2_gx_lo_sach.csv": dong}


def gx_lo_tu_nhien(mt, gx, khoang: dict, tu_nhien: dict) -> dict:
    """
    GX trên các lô bất thường tự nhiên. KHÔNG vào FPR (loại như E1), nhưng phải đo: các lô này bị loại theo chính kết luận của hệ thống
    đang so, nên FPR của suite sinh từ cùng hợp đồng gần 0 một phần là do cách loại.
    """
    dong = gx_lo_sach(mt, gx, khoang, sorted(tu_nhien))["E2_gx_lo_sach.csv"]
    return {"E2_gx_lo_tu_nhien.csv": [{**d, "muc_e1": tu_nhien[(d["loai_bang"], d["lo"])]} for d in dong]}


def gx_luot_tiem(mt, gx, khoang: dict, nguong: dict, cac_luot: list[dict], tep: str = "E2_gx_luot.csv") -> dict:
    """Tiêm lại trên bộ nhớ đúng các lượt của một lần chạy E1 (cùng hàm, cùng tham số), kiểm định lô bị tiêm."""
    from experiments.e2.gx_suite import doc_lai_csv

    ten_csv, dong = tep, []
    for d in cac_luot:
        loai = loi.LOAI_BANG[loi.TEP[d["loai_loi"]]]
        tep = {loi.TEP[d["loai_loi"]]: _doc_lo(mt, loai, d["lo"])}
        t = loi.tiem(tep, d["loai_loi"], d["cuong_do"], int(d["seed"]), nguong)
        khop = str(t["so_dong_lo"]) == d["so_dong_lo"] and str(t["so_o_sua"]) == d["so_o_sua"]
        dong.append({**{k: d[k] for k in ("lan_chay", "loai_loi", "nhom_loi", "cuong_do", "seed", "vien", "nhom_vien", "lo")},
                     "loai_bang": loai, "so_dong_lo": t["so_dong_lo"], "so_o_sua": t["so_o_sua"], "khop_e1": khop,
                     **gx.kiem(loai, _hop_dong(loai), doc_lai_csv(tep[t["tep"]]), khoang.get(loai))})
    return {ten_csv: dong}


def so_dong_sai(sach, sau, cot: str) -> int:
    """Số lượt nằm ICU (patient_hash) có giá trị `cot` khác bản sạch."""
    chung = sach[["patient_hash", cot]].merge(sau[["patient_hash", cot]], on="patient_hash", suffixes=("_a", "_b"))
    a, b = chung[f"{cot}_a"], chung[f"{cot}_b"]
    return int((~((a == b) | (a.isna() & b.isna()))).sum())


def loi_code_khong_so_lech(mt, gx, khoang: dict, loai: str) -> dict:
    """
    Lỗi code khi bộ so lệch TẮT: đo cổng nào còn bắt, bảng AI-ready có bị ghi sai không, và GX (suite từ hợp đồng của chính tầng đó)
    có thấy không. gate3 vẫn chặn được thì AI-ready sai không được ghi -> ghi sự thật đó, và dựng bảng sai trong bộ nhớ cho GX kiểm.
    """
    import lake
    from governance import pipeline_drift
    from governance_client.vi_pham import get_violations
    from pipeline import build_ai_ready, inject_errors

    kq0 = mt.chay(f"E2 {loai}n: chạy sạch làm nền")
    nen = [v for v in get_violations(run_id=kq0["run_id"])]
    sach = _doc_delta(mt, ENC)
    bang_sai = inject_errors.LOI_PIPELINE[loai][0]
    pipeline_drift.BAT_KIEM_TRA = False
    try:
        with inject_errors.gay_loi_pipeline(loai):
            kq = mt.chay(f"E2 {loai}: lỗi code, bộ so lệch TẮT")
    finally:
        pipeline_drift.BAT_KIEM_TRA = True
    vp = e1.vi_pham_cua_loi_code(get_violations(run_id=kq["run_id"]), nen, bang_sai)
    ket_qua, cong, cac_cong, error_type = e1._phan_loai(vp)
    ghi = {b: e1._bang_ai_ghi_boi(kq["run_id"], b) for b in (STD_BN, ENC)}

    kiem = []
    if bang_sai == STD_BN and ghi[STD_BN]:
        kiem.append((STD_BN, "bảng đã ghi", _doc_delta(mt, STD_BN)))
    if ghi[ENC]:
        sau = _doc_delta(mt, ENC)
        kiem.append((ENC, "bảng đã ghi", sau))
        so_sai = so_dong_sai(sach, sau, COT_SAI[loai])
    else:
        so_sai = 0
        with inject_errors.gay_loi_pipeline(loai):
            std = mt.spark().read.format("delta").load(lake.spark_uri(lake.join(mt.std, STD_BN)))
            kiem.append((ENC, "dựng trong bộ nhớ (gate3 chặn, không được ghi)", build_ai_ready.build_encounters(std).toPandas()))
    dong_gx = [{"loai_loi": loai, "bang": b, "nguon": nguon, "so_dong": len(df),
                **gx.kiem(b, _hop_dong(b), df, khoang.get(b))} for b, nguon, df in kiem]

    kq2 = mt.chay(f"E2 {loai}s: code đã sửa")
    dong = {"loai_loi": loai, "bang_sai": bang_sai, "run_id": kq["run_id"], "ket_qua": ket_qua, "cong_bat": cong,
            "cac_cong": cac_cong, "error_type": error_type, "std_duoc_ghi": bool(ghi[STD_BN]), "ai_duoc_ghi": bool(ghi[ENC]),
            "so_dong_ai": ghi[ENC], "so_dong_ai_sai": so_sai, "so_dong_ai_sach": len(sach),
            "khoi_phuc_dung": so_dong_sai(sach, _doc_delta(mt, ENC), COT_SAI[loai]) == 0,
            "chi_tiet_vi_pham": e1._cat(" || ".join(v["details"] for v in vp))}
    return {"E2_loi_code.csv": [dong], "E2_gx_bang.csv": dong_gx,
            "E2_lan_chay.csv": [_dong_chay(mt, m, k, t) for m, k, t in ((loai + "n", kq0, "nen_sach"),
                                                                       (loai, kq, "loi_code_tat_so_lech"),
                                                                       (loai + "s", kq2, "code_da_sua"))]}


# ---------------------------------------------------------------------------

def chay(khung, thu_nhanh: bool, **_) -> None:
    e1_kq = doc_e1(dd.thu_muc_ket_qua("E1", thu_nhanh))
    if e1_kq["con_thieu"]:
        khung.nhat_ky(f"E1 còn {len(e1_kq['con_thieu'])} lần chạy chưa xong / THAT_BAI ({', '.join(e1_kq['con_thieu'][:8])}): "
                      "E2 chỉ dùng các lượt đã XONG, chạy lại E2 sau khi E1 xong thì làm tiếp phần mới")
    mt = MoiTruong("nhanh_e2" if thu_nhanh else "e2", "sqlite", tep_log=khung.duong("chay.log"))
    khung.khoi_phuc = lambda: mt.khoi_phuc(tat_ca=True)
    khoi = lo_sach_theo_khoi(e1_kq)
    theo_lan: dict = {}
    for d in e1_kq["luot"]:
        if d["nhom_loi"] != "code":
            theo_lan.setdefault(d["lan_chay"], []).append(d)
    khung.bo_that_bai("NEN", "GX_nen")
    khung.dat_ke_hoach(["NEN", "GX_nen", *khoi, "GX_tu_nhien", *(f"GX_{ma}" for ma in theo_lan),
                        *(f"GX_{d['lan_chay']}" for d in e1_kq["luot_e1b"]), *(f"CODE_{x}" for x in loi.LOI_CODE)])
    try:
        moi = mt.chuan_bi(mt.vien_thu_nhanh() if thu_nhanh else None)
        khung.nhat_ky("Dựng môi trường mới (raw + metadata DB sạch)" if moi else "Dùng tiếp môi trường của lần trước")
        khung.nhat_ky(f"Khởi động: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}; tắt lỗi code giả lập")
        if moi and khung.da_xong("NEN"):
            khung.nhat_ky("Kho / DB của lần trước không còn: chạy một lần sạch làm nền")
            mt.chay("E2: chạy sạch dựng lại nền")
        khung.chay_don_vi("NEN", lambda: nen_sach(mt, khung, e1_kq))
        from experiments.e2.gx_suite import KiemDinh

        gx = KiemDinh(float(e1_kq["nguong"]["ty_le_dong_pct"]))
        khung.chay_don_vi("GX_nen", lambda: khoang_nen(mt, gx, e1_kq))
        khoang = _khoang(doc_csv(khung.duong("khoang_phan_phoi.csv")))
        if not khoang:
            raise SystemExit("Không có khoảng phân phối tham chiếu (đơn vị GX_nen THAT_BAI), xem nhat_ky.md / chay.log")
        for ma, cac_lo in khoi.items():
            khung.chay_don_vi(ma, lambda cac_lo=cac_lo: gx_lo_sach(mt, gx, khoang, cac_lo))
        khung.chay_don_vi("GX_tu_nhien", lambda: gx_lo_tu_nhien(mt, gx, khoang, e1_kq["tu_nhien"]))
        for ma, luot in theo_lan.items():
            khung.chay_don_vi(f"GX_{ma}", lambda luot=luot: gx_luot_tiem(mt, gx, khoang, e1_kq["nguong"], luot))
        for d in e1_kq["luot_e1b"]:
            khung.chay_don_vi(f"GX_{d['lan_chay']}", lambda d=d: gx_luot_tiem(mt, gx, khoang, e1_kq["nguong"], [d], "E2_gx_luot_e1b.csv"))
        for loai in loi.LOI_CODE:
            khung.chay_don_vi(f"CODE_{loai}", lambda loai=loai: loi_code_khong_so_lech(mt, gx, khoang, loai))
        khung.nhat_ky(f"Kết thúc: khôi phục {', '.join(mt.khoi_phuc(tat_ca=True)) or 'không viện nào'}")
    finally:
        mt.ket_thuc()

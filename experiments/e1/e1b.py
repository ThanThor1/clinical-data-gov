"""
E1b - nhóm "đủ điều kiện gate3", TÁCH RIÊNG khỏi 170 lượt chính (quyết định trước khi có số thật, xem thiet_ke.md).

Hai lỗi sai đơn vị tiêm vào đợt 3 của các viện có ít nhất MIN_BN_LO bệnh nhân CÓ biến đó: gate3 (B1) chỉ xét các lô như vậy, nên 170
lượt chính không nói được gate3 có hoạt động khi đủ điều kiện hay không. Mỗi lần chạy MỘT lượt (gate3 chặn cả bảng), chạy sau mọi lượt
chính để không đổi gì ở nhóm chính. Kết quả ghi vào tệp riêng E1b_*.csv.
"""

import random

from experiments.chung.khung import doc_csv, doc_json, ghi_csv, ghi_json
from experiments.chung.moi_truong import DOT_3
from experiments.e1.loi import LOI_DON_VI
from experiments.e1.thiet_ke import COT, SEED_GOC

TOI_DA = 10
COT_BN = {"glucose_mmol": "so_bn_co_glucose", "can_nang_pound_nguon": "so_bn_co_can_nang"}
BANG = {"glucose_mmol": "lab", "can_nang_pound_nguon": "patient"}


def nguong_bn() -> int:
    from governance.readiness import MIN_BN_LO

    return int(MIN_BN_LO)


def dem_benh_nhan(bn, xn, luat_can_nang: dict) -> dict:
    """Số bệnh nhân của một đợt; số người có cân nặng / glucose dùng được, đếm như gate3 (cân nặng ngoài khoảng hợp đồng -> trống)."""
    import pandas as pd

    from pipeline.inject_errors import TEN_GLUCOSE

    w = pd.to_numeric(bn["admissionweight"], errors="coerce")
    w = w.where(w.between(luat_can_nang["min"], luat_can_nang["max"]))
    ma = set(bn["patientunitstayid"])
    la = xn["labname"].astype(str).str.strip().str.lower().isin(TEN_GLUCOSE)
    co = la & pd.to_numeric(xn["labresult"], errors="coerce").notna() & xn["patientunitstayid"].isin(ma)
    return {"so_bn": len(ma), "so_bn_co_can_nang": int(bn.loc[w.notna(), "patientunitstayid"].nunique()),
            "so_bn_co_glucose": int(xn.loc[co, "patientunitstayid"].nunique())}


def phan_bo_dot3(khung) -> dict:
    """Một dòng mỗi viện có đợt 3 (raw gốc, đã khôi phục): số bệnh nhân, trạng thái lô ở lần chạy tham chiếu."""
    import lake
    from governance_client.hop_dong import find_contract, source_of_hospital
    from pipeline import inject_errors

    luat = find_contract("raw_patient_hospital_x")["columns"]["admissionweight"]
    tt = {(d["loai_bang"], d["lo"]): d["trang_thai"] for d in doc_csv(khung.duong("lo_tham_chieu.csv"))}
    dong = []
    for loai, lo in sorted(tt):
        if loai != "patient" or not lo.endswith(DOT_3):
            continue
        v = lo.split("/")[0][len("hospital_"):]
        thu_muc = inject_errors.get_batch_3_dir(v)
        bn = inject_errors.doc_csv(lake.join(thu_muc, "patient.csv"), usecols=["patientunitstayid", "admissionweight"])
        xn = inject_errors.doc_csv(lake.join(thu_muc, "lab.csv"), usecols=["patientunitstayid", "labname", "labresult"])
        dong.append({"vien": v, "nguon": source_of_hospital(v)["name"], **dem_benh_nhan(bn, xn, luat),
                     "lo_patient": tt[(loai, lo)], "lo_lab": tt.get(("lab", lo), "")})
    return {"phan_bo_dot3.csv": dong}


def chon_luot(phan_bo: list[dict], nguong: int, nhom: dict[str, str] | None = None) -> tuple[list[dict], dict]:
    """
    (thiết kế E1b, {loại: {du_dieu_kien, chon}}). Đủ điều kiện: >= `nguong` bệnh nhân có biến, và lô được NHẬN ở lần tham chiếu (lô
    bị chặn / bỏ qua sẵn thì không tới gate3). Quá TOI_DA viện thì chọn bằng SEED_GOC. Lô chỉ có cảnh báo tự nhiên vẫn lấy.
    """
    dong, tt = [], {}
    for loai in LOI_DON_VI:
        du = sorted(d["vien"] for d in phan_bo if int(d[COT_BN[loai]]) >= nguong and d["lo_patient"] == "ACCEPTED"
                    and d[f"lo_{BANG[loai]}"] == "ACCEPTED")
        chon = sorted(random.Random(f"{SEED_GOC}-E1b-{loai}").sample(du, min(TOI_DA, len(du))))
        tt[loai] = {"du_dieu_kien": du, "chon": chon, "n": len(chon)}
        dong += [{**dict.fromkeys(COT, ""), "loai_loi": loai, "nhom_loi": "don_vi", "seed": SEED_GOC, "vien": v,
                  "nhom_vien": (nhom or {}).get(v, "")} for v in chon]
    return [{**d, "lan_chay": f"G{i:03d}"} for i, d in enumerate(dong, 1)], tt


def lap_thiet_ke(khung) -> list[dict]:
    """thiet_ke_e1b.csv: lập một lần, chạy tiếp thì đọc lại."""
    tep = khung.duong("thiet_ke_e1b.csv")
    if doc_json(khung.duong("tham_so_e1b.json")) is not None:
        return doc_csv(tep)
    ng = nguong_bn()
    tk, tt = chon_luot(doc_csv(khung.duong("phan_bo_dot3.csv")), ng)
    ghi_csv(tep, tk, COT)
    ghi_json(khung.duong("tham_so_e1b.json"), {"min_bn_lo": ng, "toi_da": TOI_DA, "seed": SEED_GOC, "theo_loai": tt})
    khung.nhat_ky("E1b (đủ điều kiện gate3, >= " + f"{ng} bệnh nhân có biến ở đợt 3): "
                  + "; ".join(f"{k} n = {v['n']} ({', '.join(v['chon']) or 'không viện nào'})" for k, v in tt.items()))
    return tk


def chay(mt, khung, chay_tiem) -> None:
    """Gọi sau khi nhóm chính xong. `chay_tiem` = experiments.e1.chay.chay_tiem (cùng cách tiêm, cùng cách quy vi phạm)."""
    def dem():
        mt.khoi_phuc()
        return phan_bo_dot3(khung)

    if not khung.chay_don_vi("PHAN_BO_DOT3", dem):
        khung.nhat_ky("E1b: không đếm được bệnh nhân đợt 3, bỏ qua nhóm này")
        return
    tk = lap_thiet_ke(khung)
    khung.dat_ke_hoach([d["lan_chay"] for d in tk])
    for d in tk:
        khung.chay_don_vi(d["lan_chay"], lambda d=d: {
            ten.replace("E1_", "E1b_", 1): dong for ten, dong in chay_tiem(mt, khung, d["lan_chay"], [d]).items()})

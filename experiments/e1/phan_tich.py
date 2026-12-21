"""
E1 - phân tích: chỉ đọc CSV trong thư mục kết quả, chạy lại bao nhiêu lần cũng được, kể cả khi thực nghiệm mới xong một phần.

Hai cách đếm "bắt được", luôn báo cả hai:
    chặn       ket_qua = CHAN: dữ liệu lỗi không lên AI-ready (số chính)
    phát hiện  ket_qua = CHAN hoặc CANH_BAO: có vi phạm đúng lô, nhưng cảnh báo thì dữ liệu lỗi VẪN lên AI-ready
Định nghĩa đầy đủ: experiments/e1/thiet_ke.md.
"""

import re

import pandas as pd

from experiments.chung import danh_gia as dg
from experiments.chung.bao_cao import bang_md, doc_bang, ghi_bao_cao, hinh
from experiments.chung.khung import THAT_BAI, XONG, doc_json, ghi_csv
from experiments.chung.thong_ke import chi_so, phan_vi, pt, wilson, wilson_chu
from experiments.e1.loi import CUONG_DO, LOI_CAU_TRUC, LOI_CODE, LOI_DON_VI, LOI_GIA_TRI

THU_TU_LOAI = (*LOI_CAU_TRUC, *LOI_GIA_TRI, *LOI_DON_VI, *LOI_CODE)
TEN_NHOM = {"cau_truc": "cấu trúc", "gia_tri": "giá trị", "don_vi": "sai đơn vị", "code": "lỗi code"}
TEN_CUONG_DO = {"duoi": "dưới ngưỡng", "vua": "vừa vượt", "xa": "vượt xa", "": "-", "chi_code": "chỉ code đổi",
                "code_va_du_lieu": "code đổi + 1 viện gửi lại"}
TEN_NHOM_VIEN = {"nho": "nhỏ", "vua": "vừa", "lon": "lớn"}
MIN_BN_LO, MIN_MAU_NHAN = 10, 200                # governance/readiness.py: MIN_BN_LO, MIN_MAU_NHAN
MAU, MAU_2, MUC_CHU, MUC_PHU, LUOI = "#257de0", "#f47230", "#191919", "#666666", "#e4e4e4"


# ---------------------------------------------------------------------------
# Đọc
# ---------------------------------------------------------------------------

def don_vi_xong(thu_muc: str) -> tuple[set, set]:
    """(đơn vị XONG, đơn vị THAT_BAI) theo tien_do.json."""
    dv = (doc_json(f"{thu_muc}/tien_do.json") or {}).get("don_vi", {})
    return ({k for k, v in dv.items() if v["trang_thai"] == XONG}, {k for k, v in dv.items() if v["trang_thai"] == THAT_BAI})


def doc_xong(thu_muc: str, ten: str) -> pd.DataFrame:
    """Bảng CSV, chỉ các dòng của đơn vị XONG (bỏ đơn vị THAT_BAI và đơn vị đang dở)."""
    df = doc_bang(thu_muc, ten)
    return df if df.empty else df[df["don_vi"].isin(don_vi_xong(thu_muc)[0])].reset_index(drop=True)


def _so(chu, mac_dinh=0) -> int:
    try:
        return int(float(chu))
    except (TypeError, ValueError):
        return mac_dinh


# ---------------------------------------------------------------------------
# Tổng hợp
# ---------------------------------------------------------------------------

def dem_ket_qua(ds: pd.DataFrame) -> dict:
    """n, số chặn / cảnh báo / lọt và hai recall kèm KTC 95% Wilson của một tập lượt."""
    n = len(ds)
    chan = int((ds["ket_qua"] == "CHAN").sum()) if n else 0
    canh = int((ds["ket_qua"] == "CANH_BAO").sum()) if n else 0
    r, a, b = wilson(chan, n)
    r2, a2, b2 = wilson(chan + canh, n)
    return {"n": n, "chan": chan, "canh_bao": canh, "lot": n - chan - canh, "recall": r, "ktc_duoi": a, "ktc_tren": b,
            "recall_ke_canh_bao": r2, "ktc_duoi_ke_canh_bao": a2, "ktc_tren_ke_canh_bao": b2}


def cong_chinh(ds: pd.DataFrame) -> str:
    """Các cổng bắt được, nhiều nhất trước, ví dụ 'gate2 (18), gate3 (2)'."""
    dem = ds.loc[ds["ket_qua"] != "LOT", "cong_bat"].value_counts() if len(ds) else {}
    return ", ".join(f"{k} ({v})" for k, v in sorted(dem.items(), key=lambda x: (-x[1], x[0]))) or "-"


def theo_cot(luot: pd.DataFrame, cot: str, thu_tu) -> list[dict]:
    kq = []
    for g in thu_tu:
        ds = luot[luot[cot] == g]
        if len(ds):
            kq.append({cot: g, **dem_ket_qua(ds), "cong_bat_chinh": cong_chinh(ds),
                       "so_dong_lot_ai": int(ds["so_dong_lot_ai"].map(_so).sum())})
    return kq


def fpr(lan: pd.DataFrame, bao_oan: pd.DataFrame, lo_tham_chieu: pd.DataFrame, tu_nhien: pd.DataFrame) -> dict:
    """
    FPR theo hai mẫu số. lan_x_lo: mỗi lô sạch đếm lại ở mỗi lần chạy. theo_lo: mỗi lô sạch đếm MỘT lần, tính là báo oan nếu bị
    ở ít nhất một lần chạy. Phép kiểm tất định nên các lần lặp của một lô không độc lập: khoảng tin cậy đáng tin là theo_lo.
    """
    kiem = lan[lan["loai"] != "tham_chieu"] if len(lan) else lan
    tong = lambda c: int(kiem[c].map(_so).sum()) if len(kiem) else 0                            # noqa: E731
    n, chan, canh = tong("so_lo_sach_da_kiem"), tong("so_lo_sach_bi_chan"), tong("so_lo_sach_bi_canh_bao")
    ban = set(zip(tu_nhien["loai_bang"], tu_nhien["lo"])) if len(tu_nhien) else set()
    sach = {k for k in zip(lo_tham_chieu["loai_bang"], lo_tham_chieu["lo"]) if k not in ban} if len(lo_tham_chieu) else set()
    lo_chan, lo_canh = set(), set()
    if len(bao_oan):
        for r in bao_oan.itertuples():
            (lo_chan if r.severity in dg.NANG else lo_canh).add((r.loai_bang, r.lo))
    def muc(k, m):
        p, a, b = wilson(k, m) if m else (None, None, None)
        return {"so": k, "tren": m, "fpr": p, "ktc_duoi": a, "ktc_tren": b}
    n_lo = len(sach) if len(kiem) else 0
    return {"so_lan_chay": len(kiem), "lan_x_lo_chan": muc(chan, n), "lan_x_lo_chan_hoac_canh_bao": muc(chan + canh, n),
            "theo_lo_chan": muc(len(lo_chan & sach), n_lo), "theo_lo_chan_hoac_canh_bao": muc(len((lo_chan | lo_canh) & sach), n_lo),
            "lo_bi_keo_theo": tong("so_lo_bi_keo_theo")}


def toan_cuc(luot: pd.DataFrame, f: dict) -> dict:
    """precision / recall / F1 / FPR; FP đếm theo (lần chạy x lô), cùng đơn vị với lượt tiêm (một lô trong một lần chạy)."""
    kq = {}
    for ten, ds in (("du_lieu", luot[luot["nhom_loi"] != "code"]), ("du_lieu_va_code", luot)):
        d = dem_ket_qua(ds)
        for muc, tp, x in (("chan", d["chan"], f["lan_x_lo_chan"]),
                           ("chan_hoac_canh_bao", d["chan"] + d["canh_bao"], f["lan_x_lo_chan_hoac_canh_bao"])):
            c = chi_so(tp, x["so"], d["n"] - tp, x["tren"] - x["so"])
            for ten_so, k, m in (("recall", tp, d["n"]), ("precision", tp, tp + x["so"]), ("fpr", x["so"], x["tren"])):
                c[f"{ten_so}_ktc95"] = list(wilson(k, m)[1:])
            kq[f"{ten}__{muc}"] = c
    return kq


# ---------------------------------------------------------------------------
# Nguyên nhân lọt / chỉ cảnh báo, suy từ dữ liệu của chính lượt đó
# ---------------------------------------------------------------------------

def nguyen_nhan(d: dict, nguong: dict, so_bn_lo: int | None = None) -> str:
    """
    Vì sao lượt `d` (một dòng E1_luot_thu.csv) không bị chặn. so_bn_lo: số dòng bảng patient cùng đợt (chặn trên của số bệnh nhân
    có biến, dùng khi mo_ta không ghi số bệnh nhân). Không giải thích được bằng luật đã biết -> nói thẳng là chưa rõ.
    """
    n, so, loai = _so(d["so_dong_lo"]), _so(d["so_o_sua"]), d["loai_loi"]
    toi_thieu = int(nguong.get("toi_thieu", 5))
    if loai in LOI_GIA_TRI:
        nguong_pct = float(nguong.get("ty_le_dong_pct", 1) if loai == "nhip_tim_500" else nguong.get("max_null_pct", 40))
        ten = "dòng nhịp tim 500" if loai == "nhip_tim_500" else "ô cân nặng trống"
        if loai == "thieu_can_nang" and (khop := re.search(r"tổng trống (\d+)/(\d+)", d["mo_ta"])):
            so, n = int(khop.group(1)), int(khop.group(2))
        ty_le = so / n * 100 if n else 0
        chu = f"{so}/{n} {ten} = {ty_le:.1f}%"
        if ty_le <= nguong_pct:
            return f"dưới ngưỡng %: {chu}, luật chặn khi > {nguong_pct:g}%"
        if so < toi_thieu:
            return f"chưa đủ {toi_thieu} dòng lỗi: {chu}, vượt {nguong_pct:g}% nhưng luật cần ít nhất {toi_thieu} dòng"
        return f"CHƯA RÕ: {chu} đủ điều kiện chặn mà không bị chặn"
    if loai in LOI_DON_VI:
        bien = "glucose" if loai == "glucose_mmol" else "weight_kg"
        lech = re.search(rf"trung vị '{bien}'.*?lệch ([\d.]+) lần", d["chi_tiet_vi_pham"])
        if lech:
            return f"lệch < 3 lần: trung vị {bien} của lô lệch {lech.group(1)} lần so với toàn hệ thống, gate3 chỉ chặn từ 3 lần"
        khop = re.search(r"\((\d+) bệnh nhân\)", d["mo_ta"])
        so_bn = int(khop.group(1)) if khop else so if loai == "can_nang_pound_nguon" else so_bn_lo
        if so_bn is not None and so_bn < MIN_BN_LO:
            return f"lô dưới {MIN_BN_LO} bệnh nhân: {so_bn} bệnh nhân có {bien}, gate3 không so phân phối của lô nhỏ hơn {MIN_BN_LO}"
        if so_bn is None:
            return "không rõ số bệnh nhân của lô"
        # Đủ bệnh nhân mà không có vi phạm: trung vị lệch dưới ngưỡng cảnh báo 2 lần (viện vốn nhẹ cân / cách đo khác)
        return f"lệch < 2 lần: lô có {so_bn} bệnh nhân có {bien}, đủ để so nhưng trung vị lệch chưa tới 2 lần"
    if loai in LOI_CODE:
        if d["ket_qua"] == "CANH_BAO":
            return "không tách được nguyên nhân: bộ so lệch thấy đầu ra lệch nhưng đầu vào cũng đổi nên chỉ cảnh báo"
        if loai == "dao_nhan_ra_vien":
            chu = ("bộ so lệch chỉ so số dòng, kiểu, % trống và trung bình cột SỐ: đảo hai giá trị của một cột phân loại không làm "
                   "đổi số nào")
            return chu + (f"; gate3 cần từ {MIN_MAU_NHAN} dòng để xét tỷ lệ nhãn, bảng chỉ có {n}" if n < MIN_MAU_NHAN else
                          "; CHƯA RÕ vì sao gate3 không thấy tỷ lệ nhãn bất thường")
        return "CHƯA RÕ: không cổng nào ghi vi phạm mới"
    return "CHƯA RÕ: lỗi cấu trúc trên cột bắt buộc mà không bị chặn"


def cac_ca_khong_chan(luot: pd.DataFrame, nguong: dict, lo_tham_chieu: pd.DataFrame) -> list[dict]:
    so_bn = {r.lo: _so(r.so_dong) for r in lo_tham_chieu.itertuples() if r.loai_bang == "patient"} if len(lo_tham_chieu) else {}
    kq = []
    for d in luot[luot["ket_qua"] != "CHAN"].to_dict("records"):
        kq.append({"lan_chay": d["lan_chay"], "loai_loi": d["loai_loi"], "cuong_do": d["cuong_do"], "seed": d["seed"],
                   "vien": d["vien"], "nhom_vien": d["nhom_vien"], "ket_qua": d["ket_qua"], "cong_bat": d["cong_bat"],
                   "so_dong_lo": d["so_dong_lo"], "so_o_sua": d["so_o_sua"], "so_dong_lot_ai": _so(d["so_dong_lot_ai"]),
                   "nguyen_nhan": nguyen_nhan(d, nguong, so_bn.get(d["lo"]))})
    return sorted(kq, key=lambda d: (THU_TU_LOAI.index(d["loai_loi"]), d["cuong_do"], d["lan_chay"]))


# ---------------------------------------------------------------------------
# Hình
# ---------------------------------------------------------------------------

def _truc_sach(ax) -> None:
    for canh in ("top", "right", "left"):
        ax.spines[canh].set_visible(False)
    ax.spines["bottom"].set_color(LUOI)
    ax.tick_params(colors=MUC_PHU, length=0)
    ax.set_axisbelow(True)


def ve_recall_ngang(ax, nhan: list[str], cac_gia_tri: list[tuple]) -> None:
    """Điểm + khoảng tin cậy 95% nằm ngang, một hàng mỗi nhãn. cac_gia_tri: (recall, cận dưới, cận trên)."""
    for i, (p, a, b) in enumerate(cac_gia_tri):
        ax.plot([a * 100, b * 100], [i, i], color=MAU, lw=2, solid_capstyle="round", alpha=0.45)
        ax.plot(p * 100, i, "o", ms=9, color=MAU, mec="white", mew=2)
        ax.annotate(f"{p * 100:.0f}%", (p * 100, i), xytext=(0, 7), textcoords="offset points", ha="center", fontsize=8,
                    color=MUC_CHU)
    ax.set_yticks(range(len(nhan)), nhan, color=MUC_CHU)
    ax.set_ylim(len(nhan) - 0.4, -0.8)
    ax.set_xlim(-4, 104)
    ax.set_xticks(range(0, 101, 25), [f"{x}%" for x in range(0, 101, 25)])
    ax.xaxis.grid(True, color=LUOI, lw=0.8)
    ax.set_xlabel("Tỷ lệ lượt bị chặn (khoảng tin cậy 95% Wilson)", color=MUC_PHU)
    _truc_sach(ax)


def ve_recall_cuong_do(ax, bang: list[dict]) -> None:
    """Hai lỗi giá trị theo ba cường độ, điểm + khoảng tin cậy, hai loại lệch nhau một chút theo trục ngang."""
    for loai, mau, lech in ((LOI_GIA_TRI[0], MAU, -0.09), (LOI_GIA_TRI[1], MAU_2, 0.09)):
        for d in (x for x in bang if x["loai_loi"] == loai):
            x = CUONG_DO.index(d["cuong_do"]) + lech
            ax.plot([x, x], [d["ktc_duoi"] * 100, d["ktc_tren"] * 100], color=mau, lw=2, alpha=0.45)
            ax.plot(x, d["recall"] * 100, "o", ms=9, color=mau, mec="white", mew=2)
            ax.annotate(f"{d['recall'] * 100:.0f}%", (x, d["recall"] * 100), xytext=(9 if lech > 0 else -9, 0),
                        textcoords="offset points", ha="left" if lech > 0 else "right", va="center", fontsize=8, color=MUC_CHU)
        ax.plot([], [], "o", color=mau, ms=8, label=loai)
    ax.set_xticks(range(3), [TEN_CUONG_DO[c] for c in CUONG_DO], color=MUC_CHU)
    ax.set_xlim(-0.6, 2.6)
    ax.set_ylim(-4, 104)
    ax.set_yticks(range(0, 101, 25), [f"{x}%" for x in range(0, 101, 25)])
    ax.yaxis.grid(True, color=LUOI, lw=0.8)
    ax.set_ylabel("Tỷ lệ lượt bị chặn", color=MUC_PHU)
    ax.legend(frameon=False, loc="lower center", bbox_to_anchor=(0.5, 1), ncol=2, labelcolor=MUC_CHU)
    _truc_sach(ax)


# ---------------------------------------------------------------------------
# Báo cáo
# ---------------------------------------------------------------------------

def _bang_recall(kq: list[dict], cot: str, ten_cot: str, ten=lambda x: x) -> str:
    return bang_md(pd.DataFrame([{
        ten_cot: ten(d[cot]), "n": d["n"], "chặn": d["chan"], "cảnh báo": d["canh_bao"], "lọt": d["lot"],
        "recall (chặn) [KTC 95%]": wilson_chu(d["chan"], d["n"]),
        "recall (chặn + cảnh báo) [KTC 95%]": wilson_chu(d["chan"] + d["canh_bao"], d["n"]),
        "cổng bắt": d["cong_bat_chinh"], "dòng lọt AI-ready": d["so_dong_lot_ai"]} for d in kq]))


def _chu_fpr(d: dict) -> str:
    return wilson_chu(d["so"], d["tren"])


def tong_hop(thu_muc: str) -> dict:
    """Mọi số của E1 từ CSV (E2 dùng lại)."""
    luot, lan = doc_xong(thu_muc, "E1_luot_thu.csv"), doc_xong(thu_muc, "E1_lan_chay.csv")
    hc = doc_xong(thu_muc, "E1_hieu_chinh.csv")
    lan_tat_ca = pd.concat([hc, lan], ignore_index=True) if len(lan) or len(hc) else lan
    lo, tu_nhien = doc_xong(thu_muc, "lo_tham_chieu.csv"), doc_xong(thu_muc, "lo_loi_tu_nhien.csv")
    tk, oan = doc_bang(thu_muc, "thiet_ke.csv"), doc_xong(thu_muc, "E1_lo_sach_bi_bao.csv")
    tham_so = doc_json(f"{thu_muc}/tham_so_thiet_ke.json") or {}
    xong, hong = don_vi_xong(thu_muc)
    hong = {m for m in hong if not m.startswith("G") and m != "PHAN_BO_DOT3"}            # E1b đếm riêng (bao_cao_e1b)
    tk = tk[tk["nhom_loi"] != "sach"] if len(tk) else tk
    dem_tk = {"thiet_ke": len(tk), "bi_loai_that_bai": int(tk["lan_chay"].isin(hong).sum()) if len(tk) else 0,
              "chua_chay": int((~tk["lan_chay"].isin(hong | xong)).sum()) if len(tk) else 0,
              "lan_that_bai": sorted(hong)}
    kq = {"so_luot": dem_tk, "tham_so": tham_so, "lan": lan_tat_ca, "luot": luot, "tu_nhien": tu_nhien, "bao_oan": oan,
          "fpr": fpr(lan_tat_ca, oan, lo, tu_nhien), "lo": lo}
    if not len(luot):
        return kq
    gia_tri = luot[luot["nhom_loi"] == "gia_tri"]
    khong_duoi = luot[luot["cuong_do"] != "duoi"]
    du_lieu = luot[luot["nhom_loi"] != "code"]
    khong_chan = luot[luot["ket_qua"] != "CHAN"]
    kq.update({
        "theo_loai": theo_cot(luot, "loai_loi", THU_TU_LOAI), "theo_nhom": theo_cot(luot, "nhom_loi", TEN_NHOM),
        "theo_cuong_do": [{"loai_loi": loai, **d} for loai in LOI_GIA_TRI
                          for d in theo_cot(gia_tri[gia_tri["loai_loi"] == loai], "cuong_do", CUONG_DO)],
        "theo_nhom_vien": theo_cot(du_lieu, "nhom_vien", TEN_NHOM_VIEN),
        "code_theo_dieu_kien": [{"loai_loi": loai, **d} for loai in LOI_CODE for d in theo_cot(
            luot[luot["loai_loi"] == loai], "cuong_do", ("chi_code", "code_va_du_lieu"))],
        "khong_ke_duoi": {"du_lieu": dem_ket_qua(khong_duoi[khong_duoi["nhom_loi"] != "code"]),
                          "du_lieu_va_code": dem_ket_qua(khong_duoi), "gia_tri": dem_ket_qua(
                              khong_duoi[khong_duoi["nhom_loi"] == "gia_tri"])},
        "toan_cuc": toan_cuc(luot, kq["fpr"]),
        "contam": {"tong": int(luot["so_dong_lot_ai"].map(_so).sum()),
                   "du_lieu": int(du_lieu["so_dong_lot_ai"].map(_so).sum()),
                   "luot_khong_chan": len(khong_chan),
                   # không bị chặn riêng nhưng cũng không lên AI-ready: cả bảng bị chặn vì một lượt KHÁC trong cùng lần chạy
                   "luot_khong_chan_nhung_0_dong": int((khong_chan["so_dong_lot_ai"].map(_so) == 0).sum())},
        "khong_chan": cac_ca_khong_chan(luot, tham_so.get("nguong") or {}, lo)})
    return kq


def _ve_phan_bo(ax, so_bn: list[int], nguong: int) -> None:
    """Số viện eICU theo số bệnh nhân của đợt 3."""
    from collections import Counter

    dem = Counter(so_bn)
    ax.bar(list(dem), list(dem.values()), width=0.8, color=MAU)
    ax.axvline(nguong - 0.5, color=MAU_2, lw=2)
    ax.annotate(f"gate3 xét từ {nguong}", (nguong - 0.5, 0.95), xycoords=("data", "axes fraction"), xytext=(6, 0),
                textcoords="offset points", color=MUC_CHU, fontsize=9)
    ax.yaxis.grid(True, color=LUOI, lw=0.8)
    ax.set_xlim(0, max([*so_bn, nguong + 5]) + 1)
    ax.set_xlabel("Số bệnh nhân của đợt 3", color=MUC_PHU)
    ax.set_ylabel("Số viện eICU", color=MUC_PHU)
    _truc_sach(ax)


def bao_cao_phan_bo(thu_muc: str) -> tuple[list[str], dict | None]:
    """Phân bố số bệnh nhân đợt 3 theo viện, tỷ lệ lô dưới ngưỡng gate3: vì sao gate3 không xét được phần lớn lô."""
    pb = doc_xong(thu_muc, "phan_bo_dot3.csv")
    if not len(pb):
        return [], None
    ng = int((doc_json(f"{thu_muc}/tham_so_e1b.json") or {}).get("min_bn_lo", MIN_BN_LO))
    chinh = set((doc_json(f"{thu_muc}/tham_so_thiet_ke.json") or {}).get("cac_vien", []))
    nhom = [("mọi viện", pb), *((f"nguồn {n}", ds) for n, ds in pb.groupby("nguon")),
            ("các viện được tiêm ở nhóm chính", pb[pb["vien"].isin(chinh)])]
    bang = []
    for ten, ds in nhom:
        for cot, bien in (("so_bn", "bệnh nhân"), ("so_bn_co_can_nang", "có cân nặng"), ("so_bn_co_glucose", "có glucose")):
            so = ds[cot].astype(int).tolist()
            if so:
                duoi = sum(x < ng for x in so)
                bang.append({"nhom": ten, "dem": bien, "so_vien": len(so), "min": min(so), "p25": phan_vi(so, 0.25),
                             "trung_vi": phan_vi(so, 0.5), "p75": phan_vi(so, 0.75), "max": max(so), "duoi_nguong": duoi,
                             "ty_le_duoi_nguong": duoi / len(so)})
    ten_cot = {"nhom": "nhóm viện", "dem": "số người đếm theo", "so_vien": "số viện", "p25": "p25", "trung_vi": "trung vị",
               "p75": "p75", "duoi_nguong": f"lô dưới {ng} người", "ty_le_duoi_nguong": "tỷ lệ"}
    eicu = [int(x) for x, v in zip(pb["so_bn"], pb["vien"]) if v.isdigit()]
    return ([f"## Cỡ lô đợt 3 và ngưỡng {ng} bệnh nhân của gate3\n\n" + bang_md(pd.DataFrame(
        [{**d, "ty_le_duoi_nguong": pt(d["ty_le_duoi_nguong"])} for d in bang]).rename(columns=ten_cot))
        + f"\n\ngate3 (B1) chỉ so phân phối của lô có ít nhất {ng} bệnh nhân CÓ biến đó. Lô dưới ngưỡng thì sai đơn vị không có cơ hội bị "
          "gate3 thấy, dù lệch bao nhiêu lần: đó là giới hạn của luật với cỡ lô này, không phải lỗi ngẫu nhiên."
        + ("\n\n" + hinh(thu_muc, "E1_phan_bo_dot3", lambda ax: _ve_phan_bo(ax, eicu, ng), 7, 3.2) if eicu else "")],
        {"min_bn_lo": ng, "bang": bang})


def bao_cao_e1b(thu_muc: str) -> tuple[list[str], dict | None]:
    """Nhóm E1b, KHÔNG gộp vào bất kỳ con số nào của nhóm chính."""
    ts = doc_json(f"{thu_muc}/tham_so_e1b.json")
    if ts is None:
        return [], None
    luot, (_, hong) = doc_xong(thu_muc, "E1b_luot_thu.csv"), don_vi_xong(thu_muc)
    pb = {d["vien"]: d for d in doc_xong(thu_muc, "phan_bo_dot3.csv").to_dict("records")}
    cot = {"glucose_mmol": "so_bn_co_glucose", "can_nang_pound_nguon": "so_bn_co_can_nang"}
    theo = {loai: {"n_du_dieu_kien": len(ts["theo_loai"][loai]["du_dieu_kien"]), "n_chon": ts["theo_loai"][loai]["n"],
                   **dem_ket_qua(luot[luot["loai_loi"] == loai] if len(luot) else luot)} for loai in LOI_DON_VI}
    doan = [f"## E1b: nhóm đủ điều kiện gate3 (tách riêng)\n\nTiêm vào đợt 3 của mọi viện có ít nhất {ts['min_bn_lo']} bệnh nhân có biến đó "
            f"(nhiều nhất {ts['toi_da']} viện mỗi lỗi, seed {ts['seed']}). Mỗi lần chạy một lượt. **Không gộp** vào recall, precision, FPR hay "
            "Contam của nhóm chính. Lý do và thời điểm quyết định: `experiments/e1/thiet_ke.md`.\n\n" + bang_md(pd.DataFrame([{
                "loại lỗi": k, "viện đủ điều kiện": d["n_du_dieu_kien"], "đã đo (n)": d["n"], "chặn": d["chan"], "cảnh báo": d["canh_bao"],
                "lọt": d["lot"], "recall (chặn) [KTC 95%]": wilson_chu(d["chan"], d["n"]),
                "recall (chặn + cảnh báo) [KTC 95%]": wilson_chu(d["chan"] + d["canh_bao"], d["n"])} for k, d in theo.items()]))]
    it = [f"{k} n = {d['n_chon']}" for k, d in theo.items() if d["n_chon"] < 10]
    if it:
        doan.append(f"**Cỡ mẫu nhỏ: {', '.join(it)}.** Đó là toàn bộ viện đủ điều kiện của bộ dữ liệu, không phải mẫu rút ra. Kết quả chỉ cho biết "
                    "gate3 CÓ hoạt động ở các lô này hay không, không ước lượng được tỷ lệ phát hiện.")
    if len(luot):
        doan.append(bang_md(pd.DataFrame([{
            "lần chạy": d["lan_chay"], "loại lỗi": d["loai_loi"], "viện": d["vien"],
            "bệnh nhân có biến": pb.get(d["vien"], {}).get(cot[d["loai_loi"]]), "kết quả": d["ket_qua"], "cổng": d["cac_cong"] or "-",
            "chỉ đúng bảng AI-ready": d["anh_huong_dung"], "dòng lọt AI-ready": _so(d["so_dong_lot_ai"]),
            "nguyên nhân / nội dung": d["chi_tiet_vi_pham"][:220] if d["ket_qua"] == "CHAN" else nguyen_nhan(d, {})}
            for d in luot.to_dict("records")])))
    mat = sorted(m for m in hong if m.startswith("G"))
    if mat:
        doan.append(f"E1b bị loại vì THAT_BAI: {', '.join(mat)}.")
    return doan, {"theo_loai": theo, "min_bn_lo": ts["min_bn_lo"], "that_bai": mat}


def _doan_loi_code(thu_muc: str, code: pd.DataFrame) -> str:
    """Đơn vị nào có / không chạy code đã sửa và vì sao; vòng đời vi phạm theo loại (E1_loi_code.csv)."""
    lc = doc_xong(thu_muc, "E1_loi_code.csv")
    if lc.empty:                                    # kết quả chạy theo thiết kế cũ (mỗi đơn vị đều chạy code đã sửa)
        return (f"Sau khi chạy lại bằng code đã sửa, vi phạm chuyển RESOLVED: {(code['da_resolved'] == 'True').sum()}/"
                f"{len(code)} lượt có vi phạm.")
    bang = lc[["lan_chay", "loai_loi", "cuong_do", "vien", "ket_qua", "so_vi_pham", "bang_sai_duoc_ghi", "chay_code_da_sua",
               "ly_do"]].rename(columns={"lan_chay": "đơn vị", "loai_loi": "lỗi", "cuong_do": "điều kiện", "vien": "viện gửi lại",
                                         "ket_qua": "kết quả", "so_vi_pham": "số vi phạm", "bang_sai_duoc_ghi": "bảng sai được ghi",
                                         "chay_code_da_sua": "chạy code đã sửa", "ly_do": "lý do"})
    cuoi = lc[lc["cuoi_loai"] == "True"]
    vd = "\n".join(f"- {r.loai_loi} (sau {r.lan_chay}): {r.so_vi_pham_loai or 0} vi phạm, trạng thái {r.trang_thai_vi_pham_loai or '{}'}, "
                   f"còn OPEN {r.con_open_loai or 0}; "
                   + ("không có vi phạm nào để đóng (lọt)" if r.da_resolved_loai == "" else
                      "đã đóng hết (RESOLVED / SUPERSEDED)" if r.da_resolved_loai == "True" else "**CHƯA đóng hết**")
                   for r in cuoi.itertuples())
    return ("Mỗi (lỗi x điều kiện) chạy một lần: lỗi giả lập là tất định. Code đã sửa chỉ chạy khi bảng sai được ghi (lọt), ở đơn vị "
            "cuối của mỗi loại lỗi, hoặc khi có viện gửi lại (thiet_ke.md, \"Lỗi code\").\n\n" + bang_md(bang)
            + "\n\nVòng đời vi phạm, kiểm sau lần chạy code đã sửa ở đơn vị cuối của mỗi loại (vi phạm của đơn vị trước có thể "
              "SUPERSEDED vì lần lỗi sau ghi lại đúng lỗi đó):\n\n" + (vd or "- chưa có đơn vị cuối nào chạy xong"))


def phan_tich(thu_muc: str, thu_nhanh: bool) -> dict:
    t = tong_hop(thu_muc)
    luot, f, so = t["luot"], t["fpr"], t["so_luot"]
    doan = []
    if thu_nhanh:
        doan.append("**Kết quả THỬ NHANH** (vài viện, một lượt mỗi loại): chỉ để kiểm tra harness, không dùng làm số liệu.")
    doan.append(f"Lượt trong thiết kế: {so['thiet_ke']}; đã đo {len(luot)}; bị loại vì lần chạy THAT_BAI: {so['bi_loai_that_bai']}"
                + (f" ({', '.join(so['lan_that_bai'])})" if so["lan_that_bai"] else "") + f"; chưa chạy: {so['chua_chay']}.")
    if len(t["lan"]):
        tc = t["lan"][t["lan"]["loai"] == "tham_chieu"]
        td = t["lan"][t["lan"]["loai"] == "tang_dan"]["thoi_gian_s"].astype(float)
        doan.append("## Hiệu chỉnh\n\n" + (f"Chạy đầy đủ (tham chiếu): {float(tc['thoi_gian_s'].iloc[0]):.1f} s. " if len(tc) else "")
                    + (f"Tăng dần, 1 viện đổi: trung bình {td.mean():.1f} s ({len(td)} lần). " if len(td) else "")
                    + f"Lô bất thường tự nhiên của dữ liệu thật: {len(t['tu_nhien'])}/{len(t['lo'])} (không bị tiêm, không là mẫu âm)"
                    + (": " + ", ".join(f"{k} {v}" for k, v in t["tu_nhien"]["muc"].value_counts().items()) if len(t["tu_nhien"])
                       else "") + ".")
    chinh = {"so_luot": so, "tham_so": t["tham_so"], "fpr": f, "so_lo_tu_nhien": len(t["tu_nhien"]),
             "so_lo": len(t["lo"])}
    doan_pb, chinh["phan_bo_dot3"] = bao_cao_phan_bo(thu_muc)
    doan_e1b, chinh["e1b"] = bao_cao_e1b(thu_muc)
    if not len(luot):
        doan += ["Chưa có lượt tiêm nào xong."] + doan_pb + doan_e1b
        ghi_bao_cao(thu_muc, "E1", doan)
        return chinh

    hinh_loai = hinh(thu_muc, "E1_recall_theo_loai", lambda ax: ve_recall_ngang(
        ax, [f"{d['loai_loi']} (n={d['n']})" for d in t["theo_loai"]],
        [(d["recall"], d["ktc_duoi"], d["ktc_tren"]) for d in t["theo_loai"]]), 7.5, 0.5 * len(t["theo_loai"]) + 1.2)
    doan += ["## Phát hiện theo loại lỗi\n\n" + _bang_recall(t["theo_loai"], "loai_loi", "loại lỗi") + "\n\n" + hinh_loai,
             "## Theo nhóm lỗi\n\n" + _bang_recall(t["theo_nhom"], "nhom_loi", "nhóm", TEN_NHOM.get)]
    k = t["khong_ke_duoi"]
    if t["theo_cuong_do"]:
        cd = [{**d, "khoa": f"{d['loai_loi']} / {TEN_CUONG_DO[d['cuong_do']]}"} for d in t["theo_cuong_do"]]
        doan.append("## Theo cường độ (lỗi giá trị)\n\n" + _bang_recall(cd, "khoa", "loại / cường độ") + "\n\n"
                    + hinh(thu_muc, "E1_recall_theo_cuong_do", lambda ax: ve_recall_cuong_do(ax, t["theo_cuong_do"]), 6.5, 4))
    doan.append("Không kể cường độ \"dưới ngưỡng\" (đúng luật thì KHÔNG bị chặn): lỗi giá trị "
                f"{wilson_chu(k['gia_tri']['chan'], k['gia_tri']['n'])}; mọi lỗi dữ liệu "
                f"{wilson_chu(k['du_lieu']['chan'], k['du_lieu']['n'])}; kể cả lỗi code "
                f"{wilson_chu(k['du_lieu_va_code']['chan'], k['du_lieu_va_code']['n'])}.")
    if t["theo_nhom_vien"]:
        doan.append("## Theo nhóm viện (lỗi dữ liệu)\n\n" + _bang_recall(t["theo_nhom_vien"], "nhom_vien", "nhóm viện",
                                                                    TEN_NHOM_VIEN.get))
    if t["code_theo_dieu_kien"]:
        cd = [{**d, "khoa": f"{d['loai_loi']} / {TEN_CUONG_DO[d['cuong_do']]}"} for d in t["code_theo_dieu_kien"]]
        code = luot[(luot["nhom_loi"] == "code") & (luot["ket_qua"] != "LOT")]
        doan.append("## Lỗi code\n\n" + _bang_recall(cd, "khoa", "lỗi / điều kiện") + "\n\n" + _doan_loi_code(thu_muc, code))

    ten_tc = {"du_lieu__chan": "lỗi dữ liệu, bắt = chặn", "du_lieu__chan_hoac_canh_bao": "lỗi dữ liệu, bắt = chặn hoặc cảnh báo",
              "du_lieu_va_code__chan": "mọi lỗi, bắt = chặn",
              "du_lieu_va_code__chan_hoac_canh_bao": "mọi lỗi, bắt = chặn hoặc cảnh báo"}
    doan.append("## Toàn cục\n\n" + bang_md(pd.DataFrame([{
        "cách tính": ten_tc[x], "TP": c["tp"], "FN": c["fn"], "FP": c["fp"], "TN": c["tn"],
        "precision": wilson_chu(c["tp"], c["tp"] + c["fp"]), "recall": wilson_chu(c["tp"], c["tp"] + c["fn"]), "F1": pt(c["f1"]),
        "FPR (lần chạy x lô)": wilson_chu(c["fp"], c["fp"] + c["tn"])} for x, c in t["toan_cuc"].items()]))
        + "\n\nFPR theo LÔ (mỗi lô sạch đếm một lần, báo oan nếu bị ở ít nhất một lần chạy): chặn "
        f"{_chu_fpr(f['theo_lo_chan'])}; chặn hoặc cảnh báo {_chu_fpr(f['theo_lo_chan_hoac_canh_bao'])}."
        f"\n\nFPR theo (lần chạy x lô) gộp {f['so_lan_chay']} lần chạy. Phép kiểm là TẤT ĐỊNH: cùng lô, cùng luật cho cùng kết quả ở "
        "mọi lần chạy, nên các lần lặp không độc lập và khoảng tin cậy theo (lần chạy x lô) hẹp giả tạo; dùng số theo lô để kết "
        "luận. Cùng lý do, hai seed trên một viện và ba lần lặp lỗi code cũng không phải mẫu độc lập.")
    if len(t["bao_oan"]):
        o = t["bao_oan"]
        g = (o.groupby(["loai_bang", "error_type", "severity", "cot"])
             .agg(so_lan=("lo", "size"), so_lo=("lo", "nunique")).reset_index().sort_values("so_lan", ascending=False))
        doan.append("Vi phạm mới trên lô sạch:\n\n" + bang_md(g.rename(columns={
            "loai_bang": "bảng", "error_type": "loại", "severity": "mức", "cot": "cột", "so_lan": "số lần", "so_lo": "số lô"}))
            + "\n\n`SCHEMA_TYPE_CHANGED` ở đợt 1 xuất hiện từ lần chạy thứ hai: chạy lại thì đợt 1 bị so với schema của đợt 3 lần "
              "trước (cột kết quả dạng chữ lúc đọc ra số lúc ra chuỗi), lần tham chiếu đầu tiên chưa có gì để so. Vẫn tính là "
              "cảnh báo oan.")
    c = t["contam"]
    doan.append(f"## Dữ liệu lỗi lọt vào AI-ready\n\nContam = {c['tong']:,} dòng (lỗi dữ liệu {c['du_lieu']:,}), đếm mọi dòng của lô bị "
                f"tiêm có mặt ở bảng AI-ready do lần chạy đó ghi (truy qua provenance). {c['luot_khong_chan']} lượt không bị chặn, "
                f"trong đó {c['luot_khong_chan_nhung_0_dong']} lượt vẫn 0 dòng vì cả bảng AI-ready bị chặn bởi một lượt KHÁC cùng lần "
                f"chạy (may mắn của cách xếp lượt, không tính là bắt được). Lô sạch bị bỏ qua do bảng patient cùng đợt bị chặn "
                f"(kéo theo, không tính vào FPR): {f['lo_bi_keo_theo']}.")
    bat = luot[(luot["ket_qua"] != "LOT") & (luot["nhom_loi"] != "code")]
    doan.append(f"Bảng AI-ready bị ảnh hưởng chỉ ra đúng (lineage): {(bat['anh_huong_dung'] == 'True').sum()}/{len(bat)} lượt dữ "
                "liệu có vi phạm.")
    ca = t["khong_chan"]
    if ca:
        ghi_csv(f"{thu_muc}/E1_ca_khong_chan.csv", ca)
        bang = pd.DataFrame(ca)
        gop = bang.assign(ly_do=bang["nguyen_nhan"].str.split(":").str[0]).groupby(
            ["loai_loi", "ket_qua", "ly_do"], sort=False).size().reset_index(name="số lượt")
        doan.append("## Mọi ca LỌT / CẢNH BÁO\n\n" + bang_md(gop.rename(columns={
            "loai_loi": "loại lỗi", "ket_qua": "kết quả", "ly_do": "nguyên nhân"})) + "\n\n" + bang_md(
            bang.assign(cuong_do=bang["cuong_do"].map(lambda x: TEN_CUONG_DO.get(x, x))).rename(columns={
                "lan_chay": "lần chạy", "loai_loi": "loại lỗi", "cuong_do": "cường độ", "vien": "viện", "nhom_vien": "nhóm",
                "ket_qua": "kết quả", "cong_bat": "cổng", "so_dong_lo": "dòng của lô", "so_o_sua": "ô sửa",
                "so_dong_lot_ai": "dòng lọt", "nguyen_nhan": "nguyên nhân"})))
    doan += doan_pb + doan_e1b
    ghi_bao_cao(thu_muc, "E1", doan)
    return {**chinh, **{k: t[k] for k in ("theo_loai", "theo_nhom", "theo_cuong_do", "theo_nhom_vien", "code_theo_dieu_kien",
                                          "khong_ke_duoi", "toan_cuc", "contam")},
            "so_ca_khong_chan": len(ca)}
